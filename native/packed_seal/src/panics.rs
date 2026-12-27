//! Turns a panic into an error. The process that merges lives on with what it
//! has learned, and a raise there would take that away.

use std::panic::{AssertUnwindSafe, catch_unwind};

/// What `work` returned, or what its panic said.
pub fn unwound<T>(work: impl FnOnce() -> T) -> Result<T, String> {
    catch_unwind(AssertUnwindSafe(work)).map_err(|panic| {
        panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|said| said.to_string()))
            .unwrap_or_else(|| "no reason".to_string())
    })
}

/// `work`, with a panic as an error of its own kind.
pub fn guarded<T, E: From<String>>(work: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    unwound(work).unwrap_or_else(|said| Err(format!("the seal panicked: {said}").into()))
}
