//! Lifecycle obligations for expressing and checking [liveness] on top of
//! Rust's affine ownership.
//!
//! [`Obligation`] is the shared construct in `o-sfu` to state that pending work
//! must finish and report work abandoned before it is fulfilled. Using the same
//! wrapper across room, publication and transport workflows makes liveness
//! boundaries explicit to authors and reviewers.
//!
//! Linear type systems require each resource to be used exactly once. They forbid
//! implicit duplication (contraction) and discarding (weakening). Affine type
//! systems allow discarding, so a resource may be used at most once. Rust's move
//! semantics for non-`Copy` values are affine in this sense: moving transfers
//! ownership, but leaving scope without calling `commit` or `close` is legal.
//!
//! ```text
//!                     used 0 times      used once     used twice
//! affine (`!Copy`)    ok (drop/forget)    ok          compile error
//! obligation          runtime error       ok          compile error
//! linear (ideal)      compile error       ok          compile error
//! ```
//!
//! [`Obligation`] owns work that must finish before it is dropped. Calling
//! `fulfill(context).await` runs that work's [`Fulfill`] implementation. There
//! is no separate call to mark it fulfilled, no mutable access to replace the work
//! and no way to substitute an unrelated future.
//! Work types implement these traits beside their own code. This module only
//! manages the guard. Implementations decide what counts as finished and must
//! handle failures before returning. The compiler ties fulfillment to those
//! implementations but cannot verify that they do the work correctly.
//!
//! Root `clippy.toml` rejects direct work hook calls outside this module and
//! absorbed work described on [`Fulfill`].
//!
//! A synchronous commit can use [`TryFulfill`]. Rejection returns the still-armed
//! obligation. [`Transfer`] converts work to its next form without fulfilling it.
//! For example, rollback can turn a reservation into cleanup work, keeping the
//! same guard until cleanup and any required fallback finish, even if they fail.
//! Queuing cleanup is not enough.
//! Avoid nested [`Obligation`] fields in guarded work types. Use
//! [`Obligation::merge`] to extend destination work before disarming the
//! donor. No API exposes work without a receiving guard.
//!
//! Guarded types:
//! - [`TransportTeardown`](crate::TransportTeardown): session close and media removal.
//! - `RoomTransportPlan`: committed teardown actions (`PlannedTeardown`) merged into room batches.
//! - `RoomEffects` and `PublicationEffects`: post-lock room batches storing `RoomTransportWork`.
//! - `StagedPublish`: reserved publisher media pending RTP commit or transfer to `TransportTeardown`.
//! - `RoomLifecycleLease`: room directory admission pending `finish` through [`TryFulfill`].
//!
//! The guard reports unfinished work when it is dropped, including when
//! cancellation drops an execution future before its first poll or during an
//! await. It does not run cleanup. This is a runtime check: `#[must_use]` cannot
//! prove that work finishes, [`std::mem::forget`] can bypass the destructor,
//! process termination can skip it and stalled work produces no report while
//! the guard remains alive.
//!
//! See [Proving Liveness Properties of Concurrent Programs][liveness] (Owicki
//! and Lamport) for liveness and [Asynchronous clean-up] for the connection
//! between linear types, explicit cleanup and cancellation.
//!
//! [liveness]: https://lamport.azurewebsites.net/pubs/liveness.pdf
//! [Asynchronous clean-up]: https://without.boats/blog/asynchronous-clean-up/

#[cfg(any(test, debug_assertions, feature = "test-support"))]
use std::thread;
use std::{future::Future, iter};

use tracing::error;

/// Work that must be fulfilled, with a guard that reports an unfinished drop.
///
/// The work and its guard move together. [`fulfill`](Self::fulfill) runs the
/// work's asynchronous operation. [`try_fulfill`](Self::try_fulfill) attempts
/// a synchronous state change and returns the obligation if it is rejected.
/// [`transfer`](Self::transfer) converts the work, for example from a reservation
/// to cleanup, without disarming the guard. Callers cannot mark work
/// fulfilled separately or replace it through a mutable reference.
///
/// Types using this wrapper should keep it in a private field and implement the
/// operations their callers need. The traits are open to new implementations.
/// Batches that report no pending work can be dropped without fulfilling them.
///
/// # Panics
///
/// Dropping unfinished work emits an error event and panics in tests, under the
/// `test-support` feature or when debug assertions are enabled, unless the thread
/// is already unwinding. Other release builds log without panicking. Dropping the
/// guard never runs cleanup.
///
/// # Examples
///
/// A buffered writer can require a flush before it is dropped. Here a flush
/// attempt fulfills the obligation and returns any I/O error to the caller:
///
/// ```rust
/// use std::io;
/// use tokio::io::{AsyncWrite, AsyncWriteExt};
/// use o_sfu_transport::obligation::{Fulfill, Obligation, Work};
///
/// /// A writer with a pending flush.
/// struct Flush<W>(W);
///
/// impl<W> Work for Flush<W> {
///     fn label(&self) -> &'static str {
///         "flush buffered output"
///     }
/// }
///
/// impl<W: AsyncWrite + Unpin + Send> Fulfill<()> for Flush<W> {
///     type Output = io::Result<()>;
///
///     async fn fulfill(mut self, (): ()) -> Self::Output {
///         self.0.flush().await
///     }
/// }
///
/// async fn flush_output<W: AsyncWrite + Unpin + Send>(writer: W) -> io::Result<()> {
///     let pending = Obligation::new(Flush(writer));
///     pending.fulfill(()).await
/// }
/// ```
///
/// A work type can define a next step through `Transfer`. Conversion preserves
/// any existing diagnostic label. The returned work still needs to run:
///
/// ```rust
/// use o_sfu_transport::obligation::{Obligation, Transfer};
///
/// fn next_step<W: Transfer>(pending: Obligation<W>) -> Obligation<W::Target> {
///     pending.transfer()
/// }
/// ```
#[derive(Debug)]
#[must_use = "lifecycle work must fulfill or transfer its obligation"]
pub struct Obligation<W: Work> {
    work: W,
    guard: Guard,
}

impl<W: Work> Obligation<W> {
    /// Guards work without starting it.
    ///
    /// The diagnostic label is a static string and needs no allocation. Work that
    /// reports nothing pending starts with an unarmed guard.
    pub fn new(work: W) -> Self {
        let label = work.is_pending().then(|| work.label());
        Self {
            work,
            guard: Guard { label },
        }
    }

    /// Borrows the work without allowing it to be removed or replaced.
    pub const fn work(&self) -> &W {
        &self.work
    }

    /// Runs the work and disarms the guard after execution returns.
    ///
    /// [`Fulfill::fulfill`] must attempt any required fallback before returning,
    /// even if that fallback also fails. The guard moves into the future when it
    /// is created and stays armed while execution is pending. Dropping the future
    /// reports unfinished work, including before its first poll.
    pub async fn fulfill<C>(self, context: C) -> W::Output
    where
        W: Fulfill<C>,
    {
        let Self { work, guard } = self;
        #[expect(
            clippy::disallowed_methods,
            reason = "guard disarm follows fulfillment"
        )]
        let outcome = work.fulfill(context).await;
        guard.disarm();
        outcome
    }

    /// Attempts a synchronous state change and keeps rejected work guarded.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self)` when [`TryFulfill::try_fulfill`] rejects the change.
    /// The returned obligation is still armed with the same label. The caller
    /// can retry or transfer the work to cleanup.
    pub fn try_fulfill<C>(self, context: C) -> Result<W::Output, Self>
    where
        W: TryFulfill<C>,
    {
        let Self { work, guard } = self;
        #[expect(
            clippy::disallowed_methods,
            reason = "rejection returns work to this guard"
        )]
        let attempt = work.try_fulfill(context);
        match attempt {
            Ok(outcome) => {
                guard.disarm();
                Ok(outcome)
            }
            Err(work) => Err(Self { work, guard }),
        }
    }

    /// Converts work through [`Transfer`] and preserves an armed guard's label.
    ///
    /// A pending target arms an unarmed guard with its own label. Transferring
    /// work never fulfills an existing obligation.
    pub fn transfer(self) -> Obligation<W::Target>
    where
        W: Transfer,
    {
        let Self { work, mut guard } = self;
        #[expect(
            clippy::disallowed_methods,
            reason = "transferred work remains guarded"
        )]
        let work = work.transfer();
        if guard.label.is_none() && work.is_pending() {
            guard.label = Some(work.label());
        }
        Obligation { work, guard }
    }

    /// Adds work using the batch's `Extend` implementation.
    ///
    /// Adding work to an empty batch arms its guard. Extending an armed batch
    /// leaves it armed, even when the iterator is empty.
    pub fn extend<T>(&mut self, items: impl IntoIterator<Item = T>)
    where
        W: Extend<T>,
    {
        let was_pending = self.guard.label.is_some();
        // Arm first: the iterator may add work and then panic.
        self.guard.label = Some(self.guard.label.unwrap_or_else(|| self.work.label()));
        self.work.extend(items);
        if !was_pending && !self.work.is_pending() {
            self.guard.label = None;
        }
    }

    /// Combines donor work with this batch under one guard.
    ///
    /// `Extend<U>` must accept donor work before the donor disarms. An unarmed
    /// destination receiving armed donor work or newly pending work adopts
    /// [`Work::label`] from destination work. Armed destinations keep existing
    /// labels.
    pub fn merge<U: Work>(&mut self, other: Obligation<U>)
    where
        W: Extend<U>,
    {
        let Obligation { work, guard } = other;
        if self.guard.label.is_none() && guard.label.is_some() {
            self.guard.label = Some(self.work.label());
        }
        self.extend(iter::once(work));
        guard.disarm();
    }
}

impl<W: Work + Default> Default for Obligation<W> {
    fn default() -> Self {
        Self::new(W::default())
    }
}

/// Work whose fulfillment rules are defined by its type.
///
/// Implement this beside the work type. Its constructors, execution and `Extend`
/// implementations must preserve unfinished work. These implementations need
/// review: the wrapper cannot verify them. Keep the obligation private in the
/// type that controls its execution. Do not implement `Work` for arbitrary futures
/// or callbacks.
pub trait Work: Sized {
    /// The operation name to report if the work is dropped unfinished.
    fn label(&self) -> &'static str;

    /// Whether the work needs to run. Batch types can return `false` when empty.
    fn is_pending(&self) -> bool {
        true
    }
}

/// Asynchronous operation fulfilling work.
///
/// Fulfillment marks a terminal outcome, fallback included, not success.
///
/// Work calls `fulfill` directly only from inside a parent work's `fulfill`,
/// for absorbed work covered by the parent guard. Other callers use
/// [`Obligation::fulfill`]. Clippy's `disallowed_methods` in root `clippy.toml`
/// rejects other direct calls.
pub trait Fulfill<C>: Work {
    type Output;

    /// Must finish the work or handle its failure, including fallback, before returning.
    fn fulfill(self, context: C) -> impl Future<Output = Self::Output> + Send;
}

/// A synchronous state change that returns the work if it is rejected.
pub trait TryFulfill<C>: Work {
    type Output;

    /// Applies the state change and returns its output.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self)` if the state change is rejected before accepting the work.
    fn try_fulfill(self, context: C) -> Result<Self::Output, Self>;
}

/// Converts unfinished work to its next form, such as a reservation to cleanup.
pub trait Transfer: Work {
    type Target: Work;

    fn transfer(self) -> Self::Target;
}

/// Reports unfinished work on drop while its label is armed.
///
/// Keeping `Drop` here lets [`Obligation`] move its work into execution, transfer
/// or merging while the guard stays armed.
#[derive(Debug)]
struct Guard {
    label: Option<&'static str>,
}

impl Guard {
    /// Consumes the guard after work finishes or another guard takes it over.
    fn disarm(mut self) {
        self.label = None;
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let Some(label) = self.label else {
            return;
        };
        error!(obligation = label, "unfinished lifecycle obligation");
        // Dependent crates compile this file without cfg(test), so their tests
        // reach the assertion through test-support, in release builds too.
        #[cfg(any(test, debug_assertions, feature = "test-support"))]
        if !thread::panicking() {
            assert!(
                self.label.is_none(),
                "unfinished lifecycle obligation: {label}"
            );
        }
    }
}

#[cfg(test)]
#[path = "TESTS/obligation.rs"]
mod tests;
