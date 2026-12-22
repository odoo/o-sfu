use std::process;

/// Non-Kani type-check stub for `kani::any`.
#[must_use]
pub(crate) fn any<T>() -> T {
    process::abort()
}

/// Non-Kani type-check stub for `kani::assume`.
pub(crate) const fn assume(_condition: bool) {}

/// Non-Kani type-check stub for `kani::cover`.
pub(crate) const fn cover(_condition: bool, _description: &'static str) {}
