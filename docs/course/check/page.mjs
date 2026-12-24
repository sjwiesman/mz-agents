// Run lessons in the built page's Python and engine, under Node, and write each result next to its input.
//   node docs/course/check/page.mjs SITE lesson.json...
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const [site, ...lessons] = process.argv.slice(2);
const load = name => import(pathToFileURL(path.resolve(site, name)));
const [{ startEngine }, { loadPyodide }] = [await load('engine.js'), await load('pyodide.mjs')];
const python = await loadPyodide();
const { text, binary } = JSON.parse(fs.readFileSync(`${site}/python.json`));
const root = python.runPython('import site; site.getsitepackages()[0]');
const write = (name, data) => { python.FS.mkdirTree(path.dirname(`${root}/${name}`)); python.FS.writeFile(`${root}/${name}`, data); };
for (const [name, data] of Object.entries(text)) write(name, data);
for (const [name, data] of Object.entries(binary)) write(name, new Uint8Array(Buffer.from(data, 'base64')));
const engine = new WebAssembly.Module(fs.readFileSync(`${site}/engine.wasm`));
python.globals.set('start', () => startEngine(engine));
python.runPython(`
import json, stubs, host
def load():
    send = start()
    return host.Engine(lambda text: send(text).to_bytes())
async def run(job):
    return json.dumps(await host.run(load, **json.loads(job)))
`);
for (const file of lessons) {
  fs.writeFileSync(file.replace(/\.json$/, '.page.json'), await python.globals.get('run')(fs.readFileSync(file, 'utf8')));
}
process.exit(0);
