{
const $ = id => document.getElementById(id);
const esc = s => String(s).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
const plain = v => typeof v === 'string' ? v : JSON.stringify(v);

// --- What the reader has done: edits and answers per lesson, and the tasks that passed.
const KEY = 'workflows-course';
let saved = { version: 1, edits: {}, done: [] };
const restore = s => { if (s?.edits && Array.isArray(s.done)) saved = s; };
try { restore(JSON.parse(localStorage.getItem(KEY))); } catch {}
const save = () => { try { localStorage.setItem(KEY, JSON.stringify(saved)); } catch {} };

let lesson = LESSONS[0], result = null, time = 0, timer = 0, latest = 0, shown = null;
const edits = () => saved.edits[lesson.id] ??= {};
const replies = () => edits().replies ??= [];

// --- Python and the engine, in a worker. A run that takes too long is stopped and the worker replaced.
const LIMIT = 15000;
let worker, ready = false, serial = 0, waiting = new Map();
function startWorker() {
  ready = false;
  worker = new Worker('worker.js', { type: 'module' });
  worker.onmessage = ({ data }) => {
    if (data.type === 'loading') { $('bar').firstElementChild.style.width = `${100 * data.got / data.total}%`; if (!result) $('now').textContent = data.got < data.total ? `Getting Python and the engine: ${(data.got / 1e6).toFixed(1)} of ${(data.total / 1e6).toFixed(1)} MB` : 'Starting Python…'; }
    if (data.type === 'ready') { ready = true; $('bar').hidden = true; $('now').textContent = ''; for (const w of waiting.values()) send(w); }
    if (data.type === 'done') { const w = waiting.get(data.id); if (w) { clearTimeout(w.clock); waiting.delete(data.id); w.done(data.results); } }
    if (data.type === 'failed') broken(data.message);
  };
  worker.onerror = e => broken(e.message);
  worker.postMessage({ type: 'start', files: FILES });
}
const broken = why => { $('bar').hidden = true; $('now').textContent = `The engine could not start in this browser. ${why ?? ''}`; };
function send(w) {
  w.clock = setTimeout(() => {
    worker.terminate();
    waiting.delete(w.id);
    w.done(w.jobs.map(() => ({ error: 'Stopped after 15 seconds. Is there a loop that never ends?', where: 'program' })));
    startWorker();
  }, LIMIT * w.jobs.length);
  worker.postMessage({ type: 'work', id: w.id, jobs: w.jobs });
}
function ask(jobs) {
  return new Promise(done => {
    const w = { id: ++serial, jobs, done };
    waiting.set(w.id, w);
    if (ready) send(w);
  });
}
const job = (program, log, said = {}) => ({ program, log, end: lesson.end ?? 0, minutes: lesson.minutes ?? 1, replies: said });
const said = () => Object.fromEntries(replies());

// --- Editors: a textarea over a coloured copy of its text.
const PYTHON = /(#.*)|("""[^"]*"""|f?"(?:[^"\\]|\\.)*")|(@[\w.]+|\b(?:from|import|class|def|async|await|return|if|elif|else|for|in|and|or|not|is|None|True|False|yield|lambda|try|except|raise|while|with|as|pass)\b)/g;
const LOG = /((?:^|\s)#.*)|("(?:[^"\\]|\\.)*")|(^\s*\d+\s+(?:[+-]|settle)\s*\w+)/g;
function paint(id, bad) {
  const box = $(id), words = id === 'log' ? LOG : PYTHON;
  box.previousElementSibling.innerHTML = box.value.split('\n').map((line, i) => {
    let html = '', at = 0;
    for (const m of line.matchAll(words)) {
      html += esc(line.slice(at, m.index)) + (m[1] ? `<i>${esc(m[1])}</i>` : m[2] ? `<u>${esc(m[2])}</u>` : `<b>${esc(m[3])}</b>`);
      at = m.index + m[0].length;
    }
    html += esc(line.slice(at));
    return bad === i + 1 ? `<span class="err-line">${html || ' '}</span>` : html;
  }).join('\n') + '\n';
}
function complain(where, line, text) {
  for (const id of ['program', 'log']) {
    paint(id, id === where ? line : 0);
    $(`${id}-error`).textContent = id === where ? (line ? `Line ${line}: ` : '') + text : '';
  }
}

// --- Running, and showing one time.
async function run(jump) {
  const mine = ++latest, [r] = await ask([job($('program').value, $('log').value, said())]);
  if (mine !== latest) return;
  complain(r.error && r.where, r.line, r.error);
  if (r.error) { $('now').textContent = result ? 'The answers below are from before the mistake.' : ''; $('ask').hidden = true; return; }
  $('now').textContent = '';
  result = r;
  if (r.asked && jump) time = r.asked.time;
  draw();
}
function soon() { clearTimeout(timer); timer = setTimeout(run, 500); }

const changes = t => $('log').value.split('\n').filter(l => Number(l.match(/^\s*(\d+)/)?.[1] ?? -1) === t).map(l => l.trim().replace(/^\d+\s+/, ''));
const COLUMNS = {
  final_outputs: ['workflow', 'row_key', 'value'], pending_decisions: ['workflow', 'row_key', 'value'],
  pool_balances: ['pool', 'pool_key', 'pool_limit', 'used', 'available'], counter_values: ['counter', 'counter_key', 'n'],
  waiting_requests: ['workflow', 'row_key', 'action', 'reason', 'name', 'needs'], unknown_outcomes: ['action', 'action_key', 'reason'],
};
function table(name, columns, rows, before) {
  if (!rows.length && !before.length) return '';
  const id = r => columns.slice(0, 2).map(c => r[c]).join('\n'), old = new Map(before.map(r => [id(r), JSON.stringify(r)]));
  const body = rows.map(r => `<tr class="${old.get(id(r)) === JSON.stringify(r) ? '' : 'new'}${r.valid === false ? ' old' : ''}">${columns.map(c => `<td>${esc(r[c] === null ? '' : plain(r[c]))}</td>`).join('')}</tr>`).join('');
  return `<div class="block"><h3><code>mw.${name}</code></h3>${rows.length ? `<table><thead><tr>${columns.map(c => `<th>${c}</th>`).join('')}</tr></thead><tbody>${body}</tbody></table>` : '<p>No rows now.</p>'}</div>`;
}

function draw() {
  const { times } = result, last = result.end;
  time = Math.min(time, times.length - 1);
  $('times').innerHTML = Array.from({ length: last + 1 }, (_, t) => `<button data-t="${t}" aria-pressed="${t === time}"${t < times.length ? '' : ' disabled'} aria-label="Time ${t}">${t}<small>${changes(t).length ? '●'.repeat(Math.min(changes(t).length, 4)) : '&nbsp;'}</small></button>`).join('');
  $('change').textContent = changes(time).join('\n');
  const now = times[time], before = times[time - 1] ?? {};
  const status = rows => (rows ?? []).map(({ last_value, ...r }) => ({ ...r, value: last_value }));
  const outputs = status(now.decision_status), stale = outputs.some(r => !r.valid);
  $('views').innerHTML = table(stale ? 'decision_status' : 'workflow_outputs', ['workflow', 'row_key', 'value', ...stale ? ['valid'] : []], outputs, status(before.decision_status))
    + Object.entries(COLUMNS).map(([name, columns]) => table(name, columns, now[name], before[name] ?? [])).join('');
  drawRan();
  drawTalks();
  drawAsk();
}

// One line for each function, provider call or allocation at this time.
const WORDS = { ran: 'ran', reused: 'reused', asked: 'asked', sent: 'sent', undone: 'undone', 'looked up': 'looked up', held: 'held', refused: 'refused', released: 'released' };
function label(e) {
  if (e.what === 'asked') return `${e.name} for ${e.owner}`;
  if (e.args === '') return e.owner;
  let args = e.args;
  try { const list = JSON.parse(e.args); args = Array.isArray(list) ? list.map(plain).join(', ') : plain(list); } catch {}
  return `${e.name}(${args})${e.width ? ` step ${e.lo}` : ''}`;
}
function drawRan() {
  const lines = new Map(), here = result.trace.filter(e => e.time === time);
  const ran = new Set(here.filter(e => e.what === 'ran').map(label));
  for (const e of here) {
    // An agent's own steps are shown as turns. A result made at this time was not reused from before.
    if (['ran', 'reused'].includes(e.what) && (result.agents.includes(e.name) || e.what === 'reused' && ran.has(label(e)))) continue;
    if (e.width > 1) continue;
    const key = `${e.what}\n${label(e)}`, line = lines.get(key) ?? { ...e, text: label(e), n: 0 };
    lines.set(key, { ...line, n: line.n + 1, answer: e.answer });
  }
  const busy = new Set(here.map(e => e.owner));
  const quiet = (result.times[time].decision_status).filter(r => time && !busy.has(`${r.workflow}:${r.row_key}`));
  const why = e => e.outcome && e.what !== 'asked' && e.outcome !== 'result' ? ` ${e.outcome}: ${e.answer}` : e.what === 'refused' ? ` ${e.answer}` : '';
  const html = [...lines.values()].map(e => `<li class="${e.what}"><b>${WORDS[e.what]}</b><span><code>${esc(e.text)}</code>${e.n > 1 ? ` ${e.n} times` : ''}<small>${esc(why(e))}</small></span></li>`).join('')
    + quiet.map(r => `<li class="quiet"><span>left alone</span><code>${esc(`${r.workflow}:${r.row_key}`)}</code></li>`).join('');
  $('ran').innerHTML = html || '<li class="quiet"><span>nothing</span><span>No function ran and nothing was sent.</span></li>';
  $('ran-box').hidden = false;
}

// What each run of an agent has said so far. Turns from an earlier time are kept, not asked again.
function drawTalks() {
  const asked = result.trace.filter(e => e.what === 'asked' && e.time <= time).map(e => ({ ...e, request: JSON.parse(e.args)[0], reply: JSON.parse(e.answer) }));
  const open = result.asked?.time === time ? result.asked.request : null, runs = new Map();
  for (const e of asked) runs.set(e.owner, [...runs.get(e.owner) ?? [], e]);
  const live = new Set(result.times[time].decision_status.map(r => `${r.workflow}:${r.row_key}`));
  const talk = (prompt, turns, note) => `<div class="talk"><p><b>${esc(prompt)}</b></p>${turns.map(t => `<div class="turn${t.kept ? ' kept' : ''}">${[
      ...t.reply.calls.map((c, i) => `<div><code>${esc(`${c.tool}(${Object.entries(c.arguments).map(([k, v]) => `${k}=${plain(v)}`).join(', ')})`)}</code>${t.results?.[i] ? ` → <span class="${t.results[i].error ? 'no' : ''}">${esc(plain(t.results[i].content))}</span>` : ''}</div>`),
      ...t.reply.calls.length ? [] : [`<div>Finished: <code>${esc(plain(t.reply.output))}</code></div>`],
    ].join('')}<small>${t.kept ? `Kept from time ${t.at}. Not asked again.` : 'Asked at this time.'}</small></div>`).join('')}${note}</div>`;
  const html = [];
  const turnsOf = (list, history, end) => {
    const when = i => list.findLast(e => e.request.history.length === i)?.time ?? time;
    return [...history.map(h => ({ reply: h.reply, results: h.results })), ...end ? [{ reply: end }] : []].map((t, i) => ({ ...t, at: when(i), kept: when(i) < time }));
  };
  for (const [owner, list] of runs) {
    const last = list.at(-1);
    if (open && open.prompt === last.request.prompt) continue;
    if (live.has(owner)) html.push(talk(last.request.prompt, turnsOf(list, last.request.history, last.reply), ''));
  }
  if (open) {
    const list = asked.filter(e => e.request.prompt === open.prompt);
    html.push(talk(open.prompt, turnsOf(list, open.history), ''));
  }
  const n = asked.filter(e => e.time === time).length;
  $('talks').innerHTML = html.length ? `<div class="block"><h3>What the model was asked</h3><small>${n} ${n === 1 ? 'answer' : 'answers'} at this time, ${asked.length} so far.</small>${html.join('')}</div>` : '';
}

// The reader's turn as the model: one form for each tool, and one to finish.
function fields(schema) {
  return Object.entries(schema.properties ?? {}).map(([name, p]) => {
    const kinds = p.anyOf ?? [p], choices = kinds.flatMap(k => k.enum ?? (k.const !== undefined ? [k.const] : []));
    const none = kinds.some(k => k.type === 'null');
    const control = choices.length ? `<select name="${esc(name)}">${choices.map(c => `<option value="${esc(JSON.stringify(c))}">${esc(c)}</option>`).join('')}${none ? '<option value="null">none</option>' : ''}</select>`
      : `<input name="${esc(name)}" data-kind="${esc(kinds[0].type)}">`;
    return `<label>${esc(name)}${control}</label>`;
  }).join('');
}
function drawAsk() {
  const q = result.asked;
  $('ask').hidden = !q || q.time !== time;
  if ($('ask').hidden) { $('ask').innerHTML = ''; return; }
  $('ask').innerHTML = `<h3>You are the model. What next?</h3><p style="margin:6px 0 0">${esc(q.request.instructions)}</p>`
    + q.request.tools.map(t => `<form data-tool="${esc(t.name)}">${fields(t.parameters)}<button class="btn main">Call ${esc(t.name)}</button><small style="flex-basis:100%">${esc(t.description)}</small></form>`).join('')
    + `<form>${fields(q.request.output)}<button class="btn">Finish with this answer</button></form>`
    + (replies().length ? '<button class="plain" id="undo" type="button">Take back my last choice</button>' : '');
}
$('ask').addEventListener('submit', e => {
  e.preventDefault();
  const form = e.target, tool = form.dataset.tool;
  const values = Object.fromEntries([...form.elements].filter(x => x.name).map(x => [x.name, x.tagName === 'SELECT' ? JSON.parse(x.value) : ['integer', 'number'].includes(x.dataset.kind) ? Number(x.value) : x.value]));
  const { key, request } = result.asked;
  replies().push([key, tool ? { calls: [{ id: `call-${request.history.length}`, tool, arguments: values }] } : { output: values }]);
  save();
  for (const b of $('ask').querySelectorAll('button')) b.disabled = true;
  run(true);
});
$('side').addEventListener('click', e => { if (e.target.id === 'undo') { replies().pop(); save(); run(true); } });

// --- Checking: the reader's program and a solution must agree at every time, on two logs.
const VIEWS = { decision_status: 'workflow_outputs', final_outputs: 'final_outputs', pool_balances: 'pool_balances', counter_values: 'counter_values' };
const sends = (r, t) => r.trace.filter(e => e.time === t && ['sent', 'undone'].includes(e.what)).map(e => `${e.what === 'sent' ? 'send' : 'undo'} ${label(e)}`).sort();
function difference(mine, right) {
  for (const [t, want] of right.times.entries()) {
    const have = mine.times[t];
    for (const [view, name] of Object.entries(VIEWS)) {
      const text = r => view === 'decision_status' ? `${r.workflow}:${r.row_key} = ${JSON.stringify(r.last_value)}${r.valid ? '' : ' (out of date)'}` : Object.values(r).map(plain).join(' ');
      const a = have[view].map(text), b = want[view].map(text);
      const lacks = b.find(x => !a.includes(x)), extra = a.find(x => !b.includes(x));
      if (lacks) return `At time ${t}, mw.${name} should have ${lacks}.${extra ? ` Yours has ${extra}.` : ''}`;
      if (extra) return `At time ${t}, mw.${name} should not have ${extra}.`;
    }
    const a = sends(mine, t), b = sends(right, t);
    if (a.join() !== b.join()) return `At time ${t}, the program should ${b.join(' and ') || 'send nothing'}. Yours should not ${a.join(' and ') || 'stay silent'}.`;
  }
}
async function check() {
  const l = lesson, program = $('program').value, say = (good, html) => { if (l === lesson) { $('verdict').className = good ? 'good' : ''; $('verdict').innerHTML = html; } };
  const pass = text => { if (!saved.done.includes(l.id)) saved.done.push(l.id); save(); list(); say(true, text); };
  say(false, 'Checking…');
  if (l.play) {
    // The run on screen is the one to judge, unless the reader changed the rows.
    const [r] = result && program === l.program && $('log').value === l.log ? [result] : await ask([job(program, l.log, said())]);
    const wrong = r.error ?? (r.asked ? 'The model still has a question to answer. Choose what to do above.' : l.goal(r));
    return wrong ? say(false, esc(wrong)) : pass(l.done);
  }
  const logs = [l.log, l.extra];
  const r = await ask(logs.flatMap(log => [job(program, log), job(l.solution, log)]));
  for (const [i, log] of logs.entries()) {
    const mine = r[2 * i];
    if (mine.error) return say(false, esc(`${mine.line ? `Line ${mine.line}: ` : ''}${mine.error}`));
    const wrong = difference(mine, r[2 * i + 1]);
    if (wrong) return say(false, `${i ? 'It works on the changes above, but not on these. ' : ''}${esc(wrong)}${i ? `<pre>${esc(log)}</pre>` : ''}`);
  }
  pass('That is right. We also tried it on other changes.');
}

// --- Moving between lessons.
function list() {
  const parts = [...new Set(LESSONS.map(l => l.part))], of = p => LESSONS.filter(l => l.part === p);
  $('list').innerHTML = parts.map(p => `<h3>${p}</h3>${of(p).map(l => `<a href="#${l.id}"${l === lesson ? ' aria-current="page"' : ''} class="${saved.done.includes(l.id) ? 'done' : ''}">${l.title}</a>`).join('')}`).join('');
  $('pick').innerHTML = parts.map(p => `<optgroup label="${p}">${of(p).map(l => `<option value="${l.id}"${l === lesson ? ' selected' : ''}>${l.title}${saved.done.includes(l.id) ? ' ✓' : ''}</option>`).join('')}</optgroup>`).join('');
}
function open(id, move) {
  lesson = LESSONS.find(l => l.id === id) ?? LESSONS[0];
  clearTimeout(timer);
  result = null; shown = null; latest++; time = lesson.at;
  const e = edits(), i = LESSONS.indexOf(lesson);
  $('title').textContent = lesson.title; $('text').innerHTML = lesson.text; $('sql').textContent = lesson.sql;
  $('program').value = e.program ?? lesson.program; $('log').value = e.log ?? lesson.log;
  $('goal').innerHTML = lesson.task; $('hint-text').innerHTML = lesson.hint; $('hint-text').hidden = true;
  $('verdict').innerHTML = ''; $('answer').hidden = !lesson.solution; $('answer').textContent = 'Show an answer';
  $('bench').classList.toggle('play', !!lesson.play);
  for (const [a, l, back] of [['back', LESSONS[i - 1], true], ['next', LESSONS[i + 1], false]]) { $(a).hidden = !l; if (l) { $(a).href = '#' + l.id; $(a).textContent = back ? `← ${l.title}` : `${l.title} →`; } }
  for (const id of ['times', 'change', 'talks', 'views']) $(id).innerHTML = '';
  $('ran-box').hidden = $('ask').hidden = true;
  list(); complain();
  if (ready) $('now').textContent = '';
  if (move) { document.querySelector('main').scrollIntoView(); $('title').focus({ preventScroll: true }); }
  run(lesson.play);
}
for (const id of ['program', 'log']) {
  $(id).addEventListener('input', () => { edits()[id] = $(id).value; shown = null; $('answer').textContent = 'Show an answer'; save(); complain(); soon(); });
}
$('program').addEventListener('keydown', e => { // Enter keeps the indent. Tab still moves on, for the keyboard.
  if (e.key !== 'Enter' || e.isComposing) return;
  e.preventDefault();
  const box = e.target, line = box.value.slice(0, box.selectionStart).split('\n').at(-1);
  box.setRangeText('\n' + line.match(/^\s*/)[0] + (/:\s*$/.test(line) ? '    ' : ''), box.selectionStart, box.selectionEnd, 'end');
  box.dispatchEvent(new Event('input', { bubbles: true }));
});
$('times').addEventListener('click', e => { const b = e.target.closest('button'); if (b) { time = Number(b.dataset.t); draw(); $('times').querySelector(`[data-t="${time}"]`).focus({ preventScroll: true }); } });
$('answer').onclick = () => {
  const text = shown ?? lesson.solution;
  shown = shown === null ? $('program').value : null;
  $('program').value = text; $('answer').textContent = shown === null ? 'Show an answer' : 'Back to my program'; $('verdict').innerHTML = '';
  complain(); run(); $('program').scrollIntoView({ block: 'center' });
};
$('hint').onclick = () => { $('hint-text').hidden = !$('hint-text').hidden; };
$('check').onclick = check;
$('reset').onclick = () => { delete saved.edits[lesson.id]; save(); open(lesson.id); };
$('pick').onchange = () => { location.hash = $('pick').value; };
addEventListener('hashchange', () => open(location.hash.slice(1), true));

function begin(state) {
  restore(state);
  startWorker();
  open(location.hash.slice(1));
}
const hot = window.claude?.hot;
hot?.snapshot?.(() => saved);
if (hot?.ready) hot.ready(begin); else begin(hot?.data);
}
