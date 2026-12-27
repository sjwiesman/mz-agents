//! The C ABI of the worker core. `include/mz_sdk_ffi.h` is the contract with the host.
//!
//! This crate holds all the unsafe code. The exported functions delegate to generic ones, so that the
//! tests can drive every path with a small stand-in for the session.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{mem, ptr, slice};

use mz_sdk_core::{Link, Session};

#[cfg(all(panic = "abort", not(target_arch = "wasm32")))]
compile_error!("the native library contains panics, so it needs panic = \"unwind\"");

const ABI_VERSION: u32 = 2;
const OK: i32 = 0;
const INVALID_ARGUMENT: i32 = 1;
const PANICKED: i32 = 2;

/// Bytes that the library owns until `mz_free`.
#[repr(C)]
pub struct MzBuffer {
    data: *mut u8,
    len: usize,
}

impl MzBuffer {
    const EMPTY: Self = Self {
        data: ptr::null_mut(),
        len: 0,
    };

    /// Gives up ownership of the bytes. Only `free` takes it back.
    fn new(bytes: Vec<u8>) -> Self {
        if bytes.is_empty() {
            return Self::EMPTY;
        }
        // A boxed slice has no spare capacity, so its pointer and length are enough to release it.
        let len = bytes.len();
        let data = Box::into_raw(bytes.into_boxed_slice()).cast();
        Self { data, len }
    }
}

/// What an opaque `MzSession *` points to.
pub struct Handle<S> {
    core: S,
    /// Set by a panic, which can leave `core` half changed. No later step may reach it.
    poisoned: bool,
}

pub type MzSession = Handle<Session>;
pub type MzLink = Handle<Link>;

// A host may move a session between threads, as a Java virtual thread does.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<MzSession>();
    assert_send::<MzLink>();
};

#[unsafe(no_mangle)]
pub extern "C" fn mz_abi_version() -> u32 {
    ABI_VERSION
}

/// Build an application without opening a session.
///
/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_build(data: *const u8, len: usize, out: *mut MzBuffer) -> i32 {
    unsafe { transform(data, len, out, mz_sdk_core::build) }
}

/// Expand loops, sagas and agents before building an artifact.
///
/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_expand(data: *const u8, len: usize, out: *mut MzBuffer) -> i32 {
    unsafe { transform(data, len, out, mz_sdk_core::expand) }
}

/// Advance a portable plan by one event.
///
/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_plan(data: *const u8, len: usize, out: *mut MzBuffer) -> i32 {
    unsafe { transform(data, len, out, mz_sdk_core::plan) }
}

/// Normalize policy output without opening a worker session.
///
/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_rules(data: *const u8, len: usize, out: *mut MzBuffer) -> i32 {
    unsafe { transform(data, len, out, mz_sdk_core::rules) }
}

/// Canonicalize, validate or identify one JSON value.
///
/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_value(data: *const u8, len: usize, out: *mut MzBuffer) -> i32 {
    unsafe { transform(data, len, out, mz_sdk_core::value) }
}

unsafe fn transform(
    data: *const u8,
    len: usize,
    out: *mut MzBuffer,
    run: fn(&[u8]) -> Vec<u8>,
) -> i32 {
    if out.is_null() {
        return INVALID_ARGUMENT;
    }
    unsafe { out.write(MzBuffer::EMPTY) };
    let Some(input) = (unsafe { borrow(data, len) }) else {
        return INVALID_ARGUMENT;
    };
    let Some(output) = contain(|| run(input)) else {
        return PANICKED;
    };
    unsafe { out.write(MzBuffer::new(output)) };
    OK
}

/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_open(
    data: *const u8,
    len: usize,
    session: *mut *mut MzSession,
    out: *mut MzBuffer,
) -> i32 {
    unsafe { open(data, len, session, out, Session::open) }
}

/// # Safety
/// The caller follows the rules for memory and threads in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_step(
    session: *mut MzSession,
    data: *const u8,
    len: usize,
    out: *mut MzBuffer,
) -> i32 {
    unsafe { step(session, data, len, out, Session::step) }
}

/// # Safety
/// The caller follows the rules for memory in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_link_open(link: *mut *mut MzLink) -> i32 {
    if link.is_null() {
        return INVALID_ARGUMENT;
    }
    unsafe { link.write(ptr::null_mut()) };
    let Some(core) = contain(Link::new) else {
        return PANICKED;
    };
    let handle = Box::new(Handle {
        core,
        poisoned: false,
    });
    unsafe { link.write(Box::into_raw(handle)) };
    OK
}

/// # Safety
/// The caller follows the rules for memory and threads in the header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_link_step(
    link: *mut MzLink,
    data: *const u8,
    len: usize,
    out: *mut MzBuffer,
) -> i32 {
    unsafe { step(link, data, len, out, Link::step) }
}

/// # Safety
/// `link` is null, or comes from `mz_link_open` and is neither closed nor in use.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_link_close(link: *mut MzLink) {
    unsafe { close(link) }
}

/// # Safety
/// `out` is null, or points to a buffer from this library that is empty or not yet released.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_free(out: *mut MzBuffer) {
    unsafe { free(out) }
}

/// # Safety
/// `session` is null, or comes from `mz_open` and is neither closed nor in use.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mz_close(session: *mut MzSession) {
    unsafe { close(session) }
}

unsafe fn open<S>(
    data: *const u8,
    len: usize,
    session: *mut *mut Handle<S>,
    out: *mut MzBuffer,
    run: impl FnOnce(&[u8]) -> (Option<S>, Vec<u8>),
) -> i32 {
    // Both results are defined on every path, including the failures below.
    if !session.is_null() {
        unsafe { session.write(ptr::null_mut()) };
    }
    if !out.is_null() {
        unsafe { out.write(MzBuffer::EMPTY) };
    }
    if session.is_null() || out.is_null() {
        return INVALID_ARGUMENT;
    }
    let Some(input) = (unsafe { borrow(data, len) }) else {
        return INVALID_ARGUMENT;
    };
    let Some((core, output)) = contain(|| run(input)) else {
        return PANICKED;
    };
    if let Some(core) = core {
        let handle = Box::new(Handle {
            core,
            poisoned: false,
        });
        unsafe { session.write(Box::into_raw(handle)) };
    }
    unsafe { out.write(MzBuffer::new(output)) };
    OK
}

unsafe fn step<S>(
    session: *mut Handle<S>,
    data: *const u8,
    len: usize,
    out: *mut MzBuffer,
    run: impl FnOnce(&mut S, &[u8]) -> Vec<u8>,
) -> i32 {
    if out.is_null() {
        return INVALID_ARGUMENT;
    }
    unsafe { out.write(MzBuffer::EMPTY) };
    if session.is_null() {
        return INVALID_ARGUMENT;
    }
    let Some(input) = (unsafe { borrow(data, len) }) else {
        return INVALID_ARGUMENT;
    };
    // This is the only reference to the session, because the host never overlaps calls on it.
    let handle = unsafe { &mut *session };
    if handle.poisoned {
        return PANICKED;
    }
    let Some(output) = contain(|| run(&mut handle.core, input)) else {
        handle.poisoned = true;
        return PANICKED;
    };
    unsafe { out.write(MzBuffer::new(output)) };
    OK
}

unsafe fn free(out: *mut MzBuffer) {
    if out.is_null() {
        return;
    }
    let MzBuffer { data, len } = unsafe { out.replace(MzBuffer::EMPTY) };
    if !data.is_null() {
        // `MzBuffer::new` made this pointer from a boxed slice of the same length.
        drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(data, len)) });
    }
}

unsafe fn close<S>(session: *mut Handle<S>) {
    if !session.is_null() {
        let handle = unsafe { Box::from_raw(session) };
        // There is no status to return. The memory of the handle is released even if a drop panics.
        contain(|| drop(handle));
    }
}

/// The input of one call, or None if no slice can describe it. The caller picks a lifetime that ends
/// with the call.
unsafe fn borrow<'a>(data: *const u8, len: usize) -> Option<&'a [u8]> {
    if len == 0 {
        // Even an empty slice needs a pointer that is not null, so never build one from `data`.
        return Some(&[]);
    }
    if data.is_null() || len > isize::MAX as usize {
        return None;
    }
    Some(unsafe { slice::from_raw_parts(data, len) })
}

/// Runs `f`, or returns None if it panics, since no unwinding may cross the ABI. The callers uphold the
/// assertion of unwind safety: they poison or discard whatever `f` could leave half changed.
fn contain<T>(f: impl FnOnce() -> T) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(value) => Some(value),
        Err(payload) => {
            // Dropping the payload of a panic can itself panic, so leak it.
            mem::forget(payload);
            None
        }
    }
}

/// Lets a WebAssembly host place its arguments in linear memory. A native host has its own allocator.
#[cfg(any(target_arch = "wasm32", test))]
mod memory {
    use std::alloc::{Layout, alloc_zeroed, dealloc};
    use std::ptr;

    /// An allocation of zero bytes is undefined, so the smallest one has a single byte.
    fn layout(len: usize) -> Option<Layout> {
        Layout::from_size_align(len.max(1), 8).ok()
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn mz_alloc(len: usize) -> *mut u8 {
        match layout(len) {
            // The size is never zero.
            Some(layout) => unsafe { alloc_zeroed(layout) },
            None => ptr::null_mut(),
        }
    }

    /// # Safety
    /// `data` is null, or comes from `mz_alloc` with the same length and is not yet released.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn mz_dealloc(data: *mut u8, len: usize) {
        if let (false, Some(layout)) = (data.is_null(), layout(len)) {
            unsafe { dealloc(data, layout) };
        }
    }
}

#[cfg(test)]
mod tests;
