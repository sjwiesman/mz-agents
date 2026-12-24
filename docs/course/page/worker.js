// Python and the engine, off the page's thread, so that a program that never ends can be stopped.
import { startEngine } from './engine.js';
import { loadPyodide } from './pyodide.mjs';

const say = (type, more) => postMessage({ type, ...more });
let python, engine, spare;

// Fetch the page's own files and report the bytes as they arrive.
async function download(files) {
  const total = files.reduce((n, f) => n + f.size, 0);
  let got = 0;
  return Object.fromEntries(await Promise.all(files.map(async ({ name, size }) => {
    const response = await fetch(name);
    if (!response.ok) throw Error(`${name} did not load (${response.status})`);
    const bytes = new Uint8Array(size), reader = response.body.getReader();
    for (let at = 0, part; !(part = await reader.read()).done; at += part.value.length) {
      bytes.set(part.value, at);
      got += part.value.length;
      say('loading', { got, total });
    }
    return [name, bytes];
  })));
}

// A new engine with the program loaded. Making one takes about half a second, so one waits ready.
function fresh() {
  python.globals.set('send_js', startEngine(engine, text => console.error(text)));
  return python.runPython('ready(send_js)');
}

function take() {
  const engine = spare ?? fresh();
  spare = null;
  return engine;
}

async function start({ files }) {
  const base = new URL('.', location.href).href, got = await download(files);
  // Pyodide asks for its parts by URL. Answer from the bytes that are already here.
  const real = self.fetch;
  self.fetch = (url, options) => {
    const name = String(url.url ?? url).split('/').pop(), type = name.endsWith('.wasm') ? 'application/wasm' : 'application/octet-stream';
    return got[name] ? Promise.resolve(new Response(got[name], { headers: { 'Content-Type': type } })) : real(url, options);
  };
  python = await loadPyodide({ indexURL: base });
  self.fetch = real;
  const { text, binary } = JSON.parse(new TextDecoder().decode(got['python.json']));
  const site = python.runPython('import site; site.getsitepackages()[0]');
  const write = (path, data) => { python.FS.mkdirTree(`${site}/${path}`.replace(/\/[^/]*$/, '')); python.FS.writeFile(`${site}/${path}`, data); };
  for (const [path, data] of Object.entries(text)) write(path, data);
  for (const [path, data] of Object.entries(binary)) write(path, Uint8Array.from(atob(data), c => c.charCodeAt(0)));
  python.runPython(`
import json, stubs, host

def ready(send):
    return host.Engine(lambda text: send(text).to_bytes())

async def run(load, job):
    return json.dumps(await host.run(load, **json.loads(job)))
`);
  engine = await WebAssembly.compile(got['engine.wasm']);
  spare = fresh();
  say('ready');
}

async function work({ id, jobs }) {
  const results = [];
  for (const job of jobs) {
    try { results.push(JSON.parse(await python.globals.get('run')(take, JSON.stringify(job)))); }
    catch (e) { results.push({ error: String(e.message).trim().split('\n').pop(), where: 'program' }); }
  }
  say('done', { id, results });
  spare ??= fresh();
}

let last = Promise.resolve();
onmessage = ({ data }) => {
  last = last.then(() => data.type === 'start' ? start(data) : work(data)).catch(e => say('failed', { message: String(e.message ?? e) }));
};
