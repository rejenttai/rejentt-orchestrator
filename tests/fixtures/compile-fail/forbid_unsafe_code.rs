//! Compile-fail fixture: validates crate-level `#![forbid(unsafe_code)]`.
//!
//! This file is intentionally NOT included in the crate build. It is used for
//! manual/trybuild verification: if it compiles, the forbid policy is broken.
//!
//! `#![forbid(unsafe_code)]` in the crate root cannot be overridden by a nested
//! `#![allow(unsafe_code)]`, so the `unsafe` block below must be rejected.

#![allow(unsafe_code)]

fn main() {
    unsafe {
        let _ = 1usize;
    }
}
