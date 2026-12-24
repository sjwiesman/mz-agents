// The few WASI calls that the engine makes: a clock, random hash seeds, and panic messages.
function wasi(log = console.error) {
  let memory;
  const view = () => new DataView(memory.buffer);
  const calls = {
    clock_time_get(id, precision, out) {
      view().setBigUint64(out, BigInt(Math.round((id ? performance.now() : Date.now()) * 1e6)), true);
      return 0;
    },
    random_get(at, len) {
      crypto.getRandomValues(new Uint8Array(memory.buffer, at, len));
      return 0;
    },
    environ_sizes_get(count, size) {
      view().setUint32(count, 0, true);
      view().setUint32(size, 0, true);
      return 0;
    },
    environ_get: () => 0,
    fd_write(fd, iovs, n, out) {
      let text = '', size = 0;
      for (let i = 0; i < n; i++) {
        const at = view().getUint32(iovs + 8 * i, true), len = view().getUint32(iovs + 8 * i + 4, true);
        text += new TextDecoder().decode(new Uint8Array(memory.buffer, at, len));
        size += len;
      }
      log(text);
      view().setUint32(out, size, true);
      return 0;
    },
    sched_yield: () => 0,
    proc_exit(code) { throw Error(`the engine stopped (${code})`); },
  };
  return { imports: { wasi_snapshot_preview1: calls }, attach(exports) { memory = exports.memory; exports._initialize?.(); } };
}

// Start one engine. The function it returns runs commands and gives back the bytes of the replies.
export function startEngine(module, log) {
  const host = wasi(log), calls = host.imports.wasi_snapshot_preview1;
  // The standard library also links file calls that never run. 8 is WASI's "bad file descriptor".
  for (const { name } of WebAssembly.Module.imports(module)) calls[name] ??= () => 8;
  const engine = new WebAssembly.Instance(module, host.imports).exports;
  host.attach(engine);
  return text => {
    const bytes = new TextEncoder().encode(text), at = engine.space(bytes.length);
    new Uint8Array(engine.memory.buffer, at, bytes.length).set(bytes);
    engine.send();
    return new Uint8Array(engine.memory.buffer, engine.reply(), engine.reply_len()).slice();
  };
}
