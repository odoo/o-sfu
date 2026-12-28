use std::{marker::PhantomData, num::NonZeroU64};

use super::SlotHandle;

impl<Tag> SlotHandle<Tag> {
    /// Creates fixture handles outside every store.
    pub(crate) const fn unissued() -> Self {
        Self {
            index: usize::MAX,
            generation: NonZeroU64::MIN,
            _tag: PhantomData,
        }
    }
}
