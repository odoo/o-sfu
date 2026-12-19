use std::panic;

use super::{Obligation, Transfer, Work};

struct PendingWork(bool);

impl Work for PendingWork {
    fn label(&self) -> &'static str {
        "transferred work"
    }

    fn is_pending(&self) -> bool {
        self.0
    }
}

struct WorkTransition {
    pending: bool,
    next: PendingWork,
}

impl Work for WorkTransition {
    fn label(&self) -> &'static str {
        "original work"
    }

    fn is_pending(&self) -> bool {
        self.pending
    }
}

impl Transfer for WorkTransition {
    type Target = PendingWork;

    fn transfer(self) -> Self::Target {
        self.next
    }
}

#[test]
fn transfer_guards_pending_work_and_preserves_its_origin() {
    for (source_pending, target_pending, expected_label) in [
        (false, false, None),
        (false, true, Some("transferred work")),
        (true, false, Some("original work")),
        (true, true, Some("original work")),
    ] {
        let result = panic::catch_unwind(|| {
            let obligation = Obligation::new(WorkTransition {
                pending: source_pending,
                next: PendingWork(target_pending),
            });
            drop(obligation.transfer());
        });
        if let Some(label) = expected_label {
            let panic = result.expect_err("transferred work must remain guarded");
            assert!(panic.downcast_ref::<String>().is_some_and(|message| {
                message == &format!("unfinished lifecycle obligation: {label}")
            }));
        } else {
            assert!(result.is_ok(), "empty transfers must remain harmless");
        }
    }
}

#[derive(Default)]
struct BatchWork(usize);

impl Work for BatchWork {
    fn label(&self) -> &'static str {
        "receiving batch"
    }

    fn is_pending(&self) -> bool {
        self.0 > 0
    }
}

impl Extend<PendingWork> for BatchWork {
    fn extend<T: IntoIterator<Item = PendingWork>>(&mut self, items: T) {
        for item in items {
            if item.0 {
                self.0 += 1;
            }
        }
    }
}

impl Extend<WorkTransition> for BatchWork {
    fn extend<T: IntoIterator<Item = WorkTransition>>(&mut self, items: T) {
        self.extend(items.into_iter().map(|item| item.next));
    }
}

#[test]
fn merge_hands_off_work_to_receiving_guard() {
    for (receiver_pending, donor_armed, donor_adds_work) in [
        (false, false, false),
        (false, false, true),
        (false, true, false),
        (false, true, true),
        (true, false, false),
        (true, true, true),
    ] {
        let expected_count = usize::from(receiver_pending) + usize::from(donor_adds_work);
        let expect_guard = receiver_pending || donor_armed || donor_adds_work;
        let result = panic::catch_unwind(|| {
            let mut receiver = Obligation::new(BatchWork(usize::from(receiver_pending)));
            receiver.merge(Obligation::new(WorkTransition {
                pending: donor_armed,
                next: PendingWork(donor_adds_work),
            }));
            assert_eq!(receiver.work().0, expected_count);
            drop(receiver);
        });
        if expect_guard {
            let panic = result.expect_err("merged work must remain guarded");
            assert!(panic.downcast_ref::<String>().is_some_and(|message| {
                message == "unfinished lifecycle obligation: receiving batch"
            }));
        } else {
            assert!(result.is_ok(), "empty merges must remain harmless");
        }
    }

    let mut extended = Obligation::<BatchWork>::default();
    extended.extend([PendingWork(false)]);
    drop(extended);

    let extended_drop = panic::catch_unwind(|| {
        let mut extended = Obligation::<BatchWork>::default();
        extended.extend([PendingWork(true)]);
        drop(extended);
    })
    .expect_err("extending pending work must arm the batch");
    assert!(
        extended_drop
            .downcast_ref::<String>()
            .is_some_and(|message| message == "unfinished lifecycle obligation: receiving batch")
    );
}
