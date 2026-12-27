//! Make the recorded calls of sdk-core/tests/test_resilience.py through the C ABI, for a sanitizer to watch.
//!
//! scripts/check_sdk_sanitizers.sh records the calls, builds this with a sanitizer and names the file in
//! `MZ_SDK_CORPUS`. Both tests need that script, so a plain `cargo test` ignores them.
//!
//! Each input is an allocation of its own that ends with the call. A read past its end, or through a
//! pointer that the library kept, is then an error that AddressSanitizer reports.

use std::{env, fs};

use super::*;

fn take<'a>(rest: &mut &'a [u8], len: usize) -> &'a [u8] {
    let (taken, left) = rest.split_at(len);
    *rest = left;
    taken
}

fn length(rest: &mut &[u8]) -> usize {
    u32::from_le_bytes(take(rest, 4).try_into().unwrap()) as usize
}

#[test]
#[ignore = "needs the recorded calls of scripts/check_sdk_sanitizers.sh"]
fn recorded_calls_give_the_same_outputs() {
    let corpus = fs::read(env::var_os("MZ_SDK_CORPUS").expect("MZ_SDK_CORPUS")).unwrap();
    let mut rest = &corpus[..];
    let mut session: *mut MzSession = null_mut();
    let mut link: *mut MzLink = null_mut();
    // The last output and its expected bytes. It has to outlive the next call and the session.
    let mut held: Option<(MzBuffer, &[u8])> = None;
    let (mut calls, mut steps, mut messages) = (0, 0, 0);
    while !rest.is_empty() {
        let name = take(&mut rest, 1)[0];
        let (input, output) = (length(&mut rest), length(&mut rest));
        let input = take(&mut rest, input).to_vec().into_boxed_slice();
        let expected = take(&mut rest, output);
        calls += 1;
        match name {
            b'c' => {
                unsafe { mz_close(session) };
                session = null_mut();
                continue;
            }
            b'l' => {
                assert!(link.is_null());
                assert_eq!(unsafe { mz_link_open(&mut link) }, OK);
                continue;
            }
            b'd' => {
                unsafe { mz_link_close(link) };
                link = null_mut();
                continue;
            }
            _ => {}
        }
        let (data, len, mut buffer) = (input.as_ptr(), input.len(), MzBuffer::EMPTY);
        let out = &mut buffer;
        let status = unsafe {
            match name {
                b'b' => mz_build(data, len, out),
                b'e' => mz_expand(data, len, out),
                b'p' => mz_plan(data, len, out),
                b'r' => mz_rules(data, len, out),
                b'o' => {
                    assert!(session.is_null());
                    mz_open(data, len, &mut session, out)
                }
                b's' => {
                    steps += 1;
                    mz_step(session, data, len, out)
                }
                b't' => {
                    messages += 1;
                    mz_link_step(link, data, len, out)
                }
                _ => panic!("call {calls} has the unknown name {name}"),
            }
        };
        drop(input);
        assert_eq!(status, OK, "call {calls}");
        assert!(
            bytes(&buffer) == expected,
            "call {calls} has another output"
        );
        if let Some((mut last, previous)) = held.replace((buffer, expected)) {
            assert!(
                bytes(&last) == previous,
                "call {calls} changed the last output"
            );
            unsafe { mz_free(&mut last) };
        }
    }
    if let Some((mut last, _)) = held {
        unsafe { mz_free(&mut last) };
    }
    let complete = session.is_null() && link.is_null() && steps > 0 && messages > 0;
    assert!(complete, "the corpus is incomplete");
    println!("replayed {calls} calls, {steps} of them steps of a session, {messages} of a link");
}

/// Forget to release outputs, which a host can do without breaking memory safety. The script expects
/// LeakSanitizer to report this, so that its silence about the test above means something.
#[test]
#[ignore = "leaks on purpose, to show that leak detection works"]
fn unreleased_outputs_leak() {
    for _ in 0..32 {
        let mut buffer = MzBuffer::EMPTY;
        assert_eq!(unsafe { mz_build(null_mut(), 0, &mut buffer) }, OK);
        assert!(!bytes(&buffer).is_empty());
    }
}
