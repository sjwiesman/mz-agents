//! The DDIR server as a WebAssembly module with one synchronous session.
//!
//! The host writes commands into the buffer that `space` returns, calls `send`, then reads
//! `reply_len` bytes at `reply`. The commands and replies are those of the server's stdin protocol.
//! A panic stops the instance, and its message goes to WASI's stderr.

#[path = "../../../../vendor/differential-dataflow/interactive/server/src/cmd.rs"]
#[allow(dead_code)]
mod cmd;

#[allow(dead_code, clippy::all)]
mod control_loop {
    include!(concat!(env!("OUT_DIR"), "/control_loop.rs"));
}

use std::cell::RefCell;

enum ControlEvent {
    Request(cmd::Request),
    #[allow(dead_code)]
    SessionEnded(cmd::ConnectionId),
}

#[derive(Default)]
struct Host {
    session: Option<control_loop::Session>,
    space: Vec<u8>,
    reply: Vec<u8>,
}

thread_local!(static HOST: RefCell<Host> = RefCell::default());

#[no_mangle]
pub extern "C" fn space(len: usize) -> *mut u8 {
    HOST.with_borrow_mut(|host| {
        host.space = vec![0; len];
        host.space.as_mut_ptr()
    })
}

#[no_mangle]
pub extern "C" fn send() {
    HOST.with_borrow_mut(|host| {
        let text = String::from_utf8(std::mem::take(&mut host.space)).expect("commands are UTF-8");
        host.reply = host.session.get_or_insert_with(control_loop::Session::new).send(&text);
    })
}

#[no_mangle]
pub extern "C" fn reply() -> *const u8 {
    HOST.with_borrow(|host| host.reply.as_ptr())
}

#[no_mangle]
pub extern "C" fn reply_len() -> usize {
    HOST.with_borrow(|host| host.reply.len())
}
