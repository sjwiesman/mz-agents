//! Error and lifetime paths of the adapter. sdk-core/tests/test_parity.py drives real sessions through
//! the built library.

use std::cell::Cell;
use std::ptr::{null, null_mut};
use std::rc::Rc;

use super::memory::{mz_alloc, mz_dealloc};
use super::*;

mod replay;

/// Stands in for a session. It answers with the input that it got and counts its drops.
struct Probe {
    drops: Rc<Cell<u32>>,
    panic_on_drop: bool,
}

impl Probe {
    fn echo(&mut self, input: &[u8]) -> Vec<u8> {
        [b"got ", input].concat()
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
        assert!(!self.panic_on_drop, "drop");
    }
}

/// A buffer that no call has written, to show that a failure resets it.
fn unwritten() -> MzBuffer {
    MzBuffer {
        data: ptr::dangling_mut(),
        len: 99,
    }
}

fn bytes(buffer: &MzBuffer) -> &[u8] {
    assert!(!buffer.data.is_null());
    unsafe { slice::from_raw_parts(buffer.data, buffer.len) }
}

fn is_empty(buffer: &MzBuffer) -> bool {
    buffer.data.is_null() && buffer.len == 0
}

fn open_probe(panic_on_drop: bool) -> (*mut Handle<Probe>, Rc<Cell<u32>>) {
    let drops = Rc::new(Cell::new(0));
    let probe = Probe {
        drops: drops.clone(),
        panic_on_drop,
    };
    let (mut session, mut out) = (null_mut(), unwritten());
    let status = unsafe {
        open(b"app".as_ptr(), 3, &mut session, &mut out, |input| {
            (Some(probe), input.to_vec())
        })
    };
    assert_eq!((status, bytes(&out)), (OK, &b"app"[..]));
    assert!(!session.is_null());
    unsafe { free(&mut out) };
    (session, drops)
}

#[test]
fn outputs_outlive_the_input_later_steps_and_the_session() {
    let (session, drops) = open_probe(false);
    let (mut first, mut second) = (unwritten(), unwritten());
    let mut input = *b"one";
    unsafe {
        assert_eq!(
            step(session, input.as_ptr(), 3, &mut first, Probe::echo),
            OK
        );
        input.fill(0xff);
        assert_eq!(step(session, null(), 0, &mut second, Probe::echo), OK);
        assert_eq!(drops.get(), 0);
        close(session);
    }
    assert_eq!(drops.get(), 1);
    assert_eq!(
        (bytes(&first), bytes(&second)),
        (&b"got one"[..], &b"got "[..])
    );
    for out in [&mut first, &mut second] {
        unsafe { free(out) };
        assert!(is_empty(out));
        // A reset buffer owns nothing.
        unsafe { free(out) };
    }
}

#[test]
fn invalid_arguments_never_reach_the_session() {
    fn unreachable(_: &mut Probe, _: &[u8]) -> Vec<u8> {
        unreachable!()
    }
    let (session, _) = open_probe(false);
    let byte = b"x".as_ptr();
    let too_long = isize::MAX as usize + 1;
    for (handle, data, len) in [
        (null_mut(), byte, 1),
        (session, null(), 1),
        (session, byte, too_long),
    ] {
        let mut out = unwritten();
        let status = unsafe { step(handle, data, len, &mut out, unreachable) };
        assert_eq!(status, INVALID_ARGUMENT);
        assert!(is_empty(&out));
    }
    unsafe {
        assert_eq!(
            step(session, byte, 1, null_mut(), unreachable),
            INVALID_ARGUMENT
        );
        let mut out = unwritten();
        assert_eq!(step(session, byte, 1, &mut out, Probe::echo), OK);
        free(&mut out);
        close(session);
    }
}

#[test]
fn a_panic_poisons_only_its_session() {
    let (session, drops) = open_probe(false);
    let (other, _) = open_probe(false);
    let mut out = unwritten();
    unsafe {
        assert_eq!(
            step(session, null(), 0, &mut out, |_, _| panic!("step")),
            PANICKED
        );
        assert!(is_empty(&out));
        out = unwritten();
        assert_eq!(
            step(session, null(), 0, &mut out, |_, _| unreachable!()),
            PANICKED
        );
        assert!(is_empty(&out));
        assert_eq!(drops.get(), 0);
        close(session);
        assert_eq!(drops.get(), 1);

        assert_eq!(step(other, null(), 0, &mut out, Probe::echo), OK);
        free(&mut out);
        close(other);
    }
}

#[test]
fn a_panic_in_open_leaves_no_session() {
    let mut session: *mut Handle<Probe> = ptr::dangling_mut();
    let mut out = unwritten();
    let status = unsafe { open(null(), 0, &mut session, &mut out, |_| panic!("open")) };
    assert_eq!(status, PANICKED);
    assert!(session.is_null() && is_empty(&out));
}

#[test]
fn a_panic_in_close_is_contained() {
    let (session, drops) = open_probe(true);
    unsafe { close(session) };
    assert_eq!(drops.get(), 1);
}

#[test]
fn the_exported_open_reports_errors() {
    let (mut session, mut out) = (ptr::dangling_mut(), unwritten());
    let data = [0xff];
    unsafe {
        // The core answers a refused artifact with an output, so the call succeeds.
        assert_eq!(mz_open(data.as_ptr(), 1, &mut session, &mut out), OK);
        assert!(session.is_null() && !bytes(&out).is_empty());
        mz_free(&mut out);

        (session, out) = (ptr::dangling_mut(), unwritten());
        assert_eq!(mz_open(null(), 1, &mut session, &mut out), INVALID_ARGUMENT);
        assert!(session.is_null() && is_empty(&out));

        session = ptr::dangling_mut();
        assert_eq!(
            mz_open(data.as_ptr(), 1, &mut session, null_mut()),
            INVALID_ARGUMENT
        );
        assert!(session.is_null());

        out = unwritten();
        assert_eq!(
            mz_open(data.as_ptr(), 1, null_mut(), &mut out),
            INVALID_ARGUMENT
        );
        assert!(is_empty(&out));

        assert_eq!(
            mz_step(null_mut(), data.as_ptr(), 1, &mut out),
            INVALID_ARGUMENT
        );
        mz_free(null_mut());
        mz_close(null_mut());
    }
}

#[test]
fn allocations_are_zeroed_and_aligned() {
    for len in [0, 1, 12, 4096] {
        let data = mz_alloc(len);
        assert!(!data.is_null() && data.addr().is_multiple_of(8));
        unsafe {
            assert!(
                slice::from_raw_parts(data, len)
                    .iter()
                    .all(|byte| *byte == 0)
            );
            mz_dealloc(data, len);
        }
    }
    assert!(mz_alloc(usize::MAX).is_null());
    unsafe { mz_dealloc(null_mut(), 1) };
}

#[test]
fn the_header_has_the_same_constants() {
    let header = include_str!("../include/mz_sdk_ffi.h");
    assert_eq!(mz_abi_version(), ABI_VERSION);
    for (name, value) in [
        ("MZ_ABI_VERSION", i64::from(ABI_VERSION)),
        ("MZ_OK", i64::from(OK)),
        ("MZ_INVALID_ARGUMENT", i64::from(INVALID_ARGUMENT)),
        ("MZ_PANICKED", i64::from(PANICKED)),
    ] {
        let line = format!("#define {name} {value}");
        assert!(header.lines().any(|each| each == line), "{line}");
    }
}

#[test]
fn stateless_operations_distinguish_bad_pointers_from_bad_input() {
    for run in [mz_build, mz_expand, mz_rules, mz_plan, mz_value] {
        unsafe {
            let mut out = unwritten();
            assert_eq!(run(null(), 1, &mut out), INVALID_ARGUMENT);
            assert!(is_empty(&out));
            assert_eq!(run(null(), 0, null_mut()), INVALID_ARGUMENT);

            // Empty input is a valid buffer. The caller gets a structured error that it owns.
            assert_eq!(run(null(), 0, &mut out), OK);
            assert!(!bytes(&out).is_empty());
            mz_free(&mut out);
            assert!(is_empty(&out));
        }
    }
    let mut out = unwritten();
    let status = unsafe { transform(null(), 0, &mut out, |_| panic!("bad declaration")) };
    assert_eq!(status, PANICKED);
    assert!(is_empty(&out));
}

#[test]
fn a_link_answers_every_input_and_closes_once() {
    let mut link = null_mut();
    unsafe {
        assert_eq!(mz_link_open(null_mut()), INVALID_ARGUMENT);
        assert_eq!(mz_link_open(&mut link), OK);
        assert!(!link.is_null());
        let mut out = unwritten();
        assert_eq!(mz_link_step(link, null(), 1, &mut out), INVALID_ARGUMENT);
        assert!(is_empty(&out));
        assert_eq!(
            mz_link_step(null_mut(), null(), 0, &mut out),
            INVALID_ARGUMENT
        );
        // An empty input means nothing. The link is broken and says so from then on.
        for _ in 0..2 {
            assert_eq!(mz_link_step(link, null(), 0, &mut out), OK);
            assert!(!bytes(&out).is_empty());
            mz_free(&mut out);
        }
        mz_link_close(link);
        mz_link_close(null_mut());
    }
}
