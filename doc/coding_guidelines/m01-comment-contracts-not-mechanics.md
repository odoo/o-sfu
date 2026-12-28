# M1. Comment contracts, not mechanics

Use rustdoc to explain meaning and contracts that names, types and signatures
cannot convey. Choose `//!` for subsystems, `///` for items and `//` for local
reasoning beside the governed code. Name the relevant identifiers and explain
why an invariant rules out a plausible alternative, without narrating the code.

Failure behavior belongs in that contract. Rust public and boundary APIs need
`# Errors` for every caller-visible error condition and its concrete error type,
plus `# Panics` for every reachable panic. TypeScript public APIs use `@throws`
for exceptions and describe rejection conditions when returning a promise.
Omit empty sections and prose that merely repeats the return type.

> [!NOTE]
> Further reading: **[failure documentation in the Rust API Guidelines](https://rust-lang.github.io/api-guidelines/documentation.html#function-docs-include-error-panic-and-safety-considerations-c-failure)**, **[the rustdoc writing guide](https://doc.rust-lang.org/rustdoc/how-to-write-documentation.html)**, **[TypeDoc's `@throws` tag](https://typedoc.org/documents/Tags._throws.html)** and **[Google's code review guidance on comments](https://google.github.io/eng-practices/review/reviewer/looking-for.html#comments)**.
>
> Related lints: [pedantic::missing_errors_doc](https://rust-lang.github.io/rust-clippy/rust-1.96.0/index.html#missing_errors_doc),
> [pedantic::missing_panics_doc](https://rust-lang.github.io/rust-clippy/rust-1.96.0/index.html#missing_panics_doc)
> and [style::missing_safety_doc](https://rust-lang.github.io/rust-clippy/rust-1.96.0/index.html#missing_safety_doc).

**Example:** The comment in the worker dispatcher's `respond` explains why a
failed send needs no handling.

**Avoid**

```rust
fn respond<T>(response: oneshot::Sender<TransportResult<T>>, result: TransportResult<T>) {
    // Send the result and ignore the error.
    let _ = response.send(result);
}
```

**Prefer**

```rust
fn respond<T>(response: oneshot::Sender<TransportResult<T>>, result: TransportResult<T>) {
    // Handler completion is independent of result delivery. A dropped request
    // future only makes this send fail.
    let _ = response.send(result);
}
```

Add `# Safety` when callers must uphold unsafe preconditions and `# Examples`
when an example prevents likely misuse. Document ordering, cancellation,
protocol, compatibility, safety and performance constraints at the boundary
they govern, explaining performance choices only when their reason is not
obvious from the code.

**Rationale:** A useful comment preserves the reasoning a future change must
respect. Repeating the code creates another account that can become stale.
