const $ = (selector) => document.querySelector(selector);
const state = { position: new Map(), trade: new Map(), tick: new Map(), portfolio: new Map() };
// Source fields can contain markup, including in names and order IDs.
const html = (value) =>
  String(value).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;");
const labels = {
  requested: "Queued",
  booked: "Booked",
  insufficient: "Over limit",
  rejected: "Rejected",
  expired: "Expired",
  pending: "Pending",
};
const colors = {
  requested: "muted",
  booked: "up",
  insufficient: "down",
  rejected: "down",
  expired: "muted",
  pending: "amber",
};
const icons = {
  AAPL: '<path d="M17 2c0 3-2 5-5 5 0-2 2-5 5-5M20 9c-4 2-3 7 1 8-1 3-3 6-5 6-1 0-2-1-4-1s-3 1-4 1c-3 0-6-7-6-10 0-5 4-7 7-6l3 1c2 0 5-3 8 1"/>',
  TSLA: '<path d="M1 4Q12 0 23 4l-1 2Q12 2 2 6Zm2 3q5-2 8-1l1 2 1-2q3-1 8 1l-3 3-1-2-3-1-2 16-2-16-3 1-1 2Z"/>',
  MSFT: ["#f35022", "#80bb03", "#04a4ef", "#ffb903"]
    .map(
      (c, i) =>
        `<rect x="${2 + (i % 2) * 10.5}" y="${2 + Math.floor(i / 2) * 10.5}" width="9.5" height="9.5" fill="${c}"/>`,
    )
    .join(""),
  NVDA: '<path d="M1 12Q12 1 23 12 12 23 1 12Z" fill="none" stroke="currentColor" stroke-width="2.4"/><circle cx="12" cy="12" r="4"/>',
  AMZN: '<text x="6" y="16" fill="white" font-size="20" font-weight="bold">a</text><path d="M2 17Q12 22 20 17L18 16l5-1-2 6-1-2Q11 25 2 17"/>',
  META: '<path d="M12 12C7 2 2 6 2 15S9 17 12 12 22 1 22 15 15 17 12 12Z" stroke="white" stroke-width="3" fill="none"/>',
};
const badge = (s) =>
  Object.hasOwn(icons, s)
    ? `<span class="badge ${s}"><svg viewBox="0 0 24 24" aria-hidden="true">${icons[s]}</svg></span>`
    : `<span class="badge" aria-hidden="true">${html(s.slice(0, 1))}</span>`;
const number = (n) => n.toLocaleString("en-US");
const money = (n) =>
  (n < 0 ? "−" : "") +
  "$" +
  (Math.abs(n) / 100).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const signed = (n) => (n > 0 ? "+" : "") + money(n);
const tone = (n) => (n > 0 ? "up" : n < 0 ? "down" : "");
const utc = (ms) => new Date(ms).toISOString().slice(11, 19);
const sideOf = (q) => (q > 0 ? "Buy" : "Sell");
let selected,
  side = "buy",
  minutes = 15,
  chartType = "line",
  offset = 0;
let live = false,
  submitting = false,
  timer,
  receiptId;
const voting = new Set();
const position = () => state.position.get(selected);
const qty = () => $("#qty").valueAsNumber;
const now = () => Date.now() + offset;

function notice(text) {
  $("#notice").textContent = text;
  $("#notice").hidden = false;
  clearTimeout(timer);
  timer = setTimeout(() => ($("#notice").hidden = true), 4000);
}

function choose(symbol) {
  selected = symbol;
  $("#symbols").hidden = true;
  $("#choose").setAttribute("aria-expanded", "false");
  $("#tooltip").hidden = true;
  render();
}
$("#choose").onclick = () => {
  $("#symbols").hidden = !$("#symbols").hidden;
  $("#choose").setAttribute("aria-expanded", String(!$("#symbols").hidden));
};
document.addEventListener("click", (e) => {
  if (!e.target.closest(".instrument")) {
    $("#symbols").hidden = true;
    $("#choose").setAttribute("aria-expanded", "false");
  }
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && !$("#symbols").hidden) choose(selected);
});
function toggle(selector, action) {
  $(selector).onclick = (e) => {
    const button = e.target.closest("button");
    if (!button) return;
    for (const el of $(selector).children) el.classList.toggle("active", el === button);
    action(button.dataset);
  };
}
toggle("#side", (d) => {
  side = d.side;
  ticket();
});
toggle("#period", (d) => {
  minutes = Number(d.min);
  draw();
});
toggle("#chartType", (d) => {
  chartType = d.type;
  draw();
});
toggle("#tabs", (d) => {
  $("#positions").hidden = d.tab !== "positions";
  $("#trades").hidden = d.tab !== "trades";
});
$("#sizes").onclick = (e) => {
  if (e.target.tagName === "BUTTON") {
    $("#qty").value = e.target.textContent.replace(",", "");
    ticket();
  }
};
$(".stepper").onclick = (e) => {
  if (!e.target.dataset.step) return;
  $("#qty").value = Math.min(1000000, Math.max(1, (qty() || 0) + Number(e.target.dataset.step)));
  ticket();
};
$("#qty").oninput = ticket;
$("#example").onclick = () => {
  const p = position();
  if (!p) return;
  const dir = p.buy >= p.sell ? "buy" : "sell";
  $("#qty").value = Math.ceil((1.1 * p.threshold) / p.price);
  $(`[data-side="${dir}"]`).click();
  $("#submit").focus();
  $(".ticket").scrollIntoView({ block: "nearest" });
};

function ticket() {
  const p = position();
  const valid = $("#qty").validity.valid;
  const button = $("#submit");
  button.disabled = !p || !valid || !live || submitting;
  if (!p) return;
  const value = valid ? qty() * p.price : 0;
  $("#ticker").textContent = selected;
  $("#price").textContent = money(p.price);
  $("#slots").textContent = p.slots ?? "—";
  $("#limit").textContent = money(p.limit);
  const held = (side === "buy" ? p.limit - p.value : p.limit + p.value) - p[side];
  $("#reserved").hidden = held <= 0;
  $("#reserved span").textContent = money(held);
  $("#direction").textContent = side;
  $("#room").textContent = money(p[side]);
  $("#notional").textContent = valid ? money(value) : "—";
  button.className = side;
  button.textContent = submitting
    ? "Submitting…"
    : `${sideOf(side === "buy" ? 1 : -1)} ${valid ? number(qty()) + " " : ""}${selected}`;
  const over = p.slots === 0 || value > p[side],
    review = value > p.threshold;
  $("#hint").className = !valid || over ? "down" : review ? "amber" : "";
  $("#hint").textContent = !valid
    ? "Enter 1 to 1,000,000 whole shares"
    : over
      ? (p.slots === 0 ? "No order slots left for this symbol" : "Exceeds available capacity at this price")
      : review
        ? `Approval required · ${p.window / 1000}s to review`
        : `Auto-book up to ${money(p.threshold).slice(0, -3)} within limit`;
}

async function post(path, body) {
  const response = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!response.ok) throw new Error(response.status === 409 ? "Review already closed" : "Submission failed");
}
$("form").onsubmit = async (e) => {
  e.preventDefault();
  if (submitting || !live) return;
  const id = crypto.randomUUID().replaceAll("-", "");
  submitting = true;
  ticket();
  try {
    await post("/api/orders", { id, symbol: selected, quantity: qty() * (side === "buy" ? 1 : -1) });
    if (!state.trade.has(id)) notice("Order submitted");
  } catch (err) {
    notice(err.message);
  } finally {
    submitting = false;
    ticket();
  }
};
$("#pending").onclick = async (e) => {
  const { id, vote } = e.target.dataset;
  if (!id || voting.has(id) || !live) return;
  voting.add(id);
  clock();
  try {
    await post("/api/approvals/" + id, { approved: vote === "approve" });
  } catch (err) {
    voting.delete(id);
    notice(err.message);
    clock();
  }
};

function reviews(trades) {
  const pending = trades.filter((t) => t.status === "pending").sort((a, b) => a.deadline - b.deadline);
  $("#empty").hidden = pending.length > 0;
  $("#count").textContent = pending.length;
  $("#pending").innerHTML = pending
    .map(
      (t) => `<div class="review">
    <div class="row"><b class="${tone(t.qty)}">${sideOf(t.qty)} ${number(Math.abs(t.qty))} ${html(t.symbol)}</b>
    <time data-deadline="${t.deadline}"></time></div>
    <div class="row muted">At ${money(t.price)}<span>${money(Math.abs(t.qty) * t.price)}</span></div>
    <div class="actions"><button data-id="${html(t.approval)}" data-vote="reject" class="reject">Reject</button>
    <button data-id="${html(t.approval)}" data-vote="approve" class="approve">Approve</button></div></div>`,
    )
    .join("");
  clock();
}
function clock() {
  $("#clock").textContent = utc(now()) + " UTC";
  for (const el of document.querySelectorAll("[data-deadline]")) {
    const seconds = Math.max(0, Math.ceil((Number(el.dataset.deadline) - now()) / 1000));
    el.textContent = Math.floor(seconds / 60) + ":" + String(seconds % 60).padStart(2, "0") + " left";
    for (const button of el.closest(".review").querySelectorAll("button"))
      button.disabled = !live || !seconds || voting.has(button.dataset.id);
  }
}
setInterval(clock, 250);

function render() {
  const rows = [...state.position.values()].sort((a, b) => a.symbol.localeCompare(b.symbol));
  if (!position()) selected = rows[0]?.symbol;
  const p = position();
  if (!p) {
    ticket();
    return;
  }
  const portfolio = state.portfolio.get("total");
  for (const key of ["gross", "net", "pnl", "realized"]) {
    const el = $("#" + key),
      val = portfolio[key];
    const profit = key === "pnl" || key === "realized";
    el.textContent = profit ? signed(val) : money(val);
    el.className = profit ? tone(val) : "";
  }
  $("#choose").textContent = selected;
  $("#company").textContent = p.name;
  $("#badge").innerHTML = badge(selected);
  $("#last").textContent = money(p.price);
  const delta = p.price - p.reference;
  $("#change").textContent =
    `${delta >= 0 ? "▲" : "▼"} ${money(Math.abs(delta))} (${((100 * delta) / p.reference).toFixed(2)}%)`;
  $("#change").className = tone(delta);
  const menu = rows
    .map(
      (r) =>
        `<button data-symbol="${html(r.symbol)}">${badge(r.symbol)}${html(r.symbol)}<span class="muted">${html(r.name)}</span></button>`,
    )
    .join("");
  if ($("#symbols").innerHTML !== menu) $("#symbols").innerHTML = menu;
  $("#positions tbody").innerHTML = rows
    .map((r) => {
      const percent = Math.round((100 * Math.abs(r.value)) / r.limit);
      return `<tr data-symbol="${html(r.symbol)}" class="${r.symbol === selected ? "selected" : ""}">
      <td><button>${badge(r.symbol)}${html(r.symbol)}</button></td><td>${number(r.shares)}</td>
      <td>${money(r.price)}</td><td>${money(r.value)}</td>
      <td class="${tone(r.pnl)}">${signed(r.pnl)}</td>
      <td><span class="bar"><i style="width:${Math.min(100, percent)}%"></i></span><span>${percent}%</span></td></tr>`;
    })
    .join("");
  ticket();
  draw();
}

function ledger() {
  const trades = [...state.trade.values()].sort((a, b) => b.requested - a.requested || b.id.localeCompare(a.id));
  $("#trades tbody").innerHTML = trades
    .map(
      (t) => `<tr data-id="${html(t.id)}">
    <td><button>${utc(t.requested)}</button></td><td>${html(t.symbol)}</td>
    <td class="${tone(t.qty)}">${sideOf(t.qty)}</td><td>${number(Math.abs(t.qty))}</td>
    <td>${t.price ? money(t.price) : "—"}</td><td>${t.price ? money(t.price * Math.abs(t.qty)) : "—"}</td>
    <td><span class="status ${colors[t.status]}">${labels[t.status]}</span></td></tr>`,
    )
    .join("");
  reviews(trades);
  if (receiptId) receipt(receiptId);
}
for (const selector of ["#symbols", "#positions"])
  $(selector).onclick = (e) => {
    const row = e.target.closest("[data-symbol]");
    if (row) choose(row.dataset.symbol);
  };
const dialog = $("dialog");
dialog.querySelector("button").onclick = () => dialog.close();
dialog.onclose = () => {
  receiptId = null;
};
$(".help").onclick = () => {
  const p = position();
  if (!p) return;
  $("dialog h2").textContent = "Trading simulation";
  $("#details").innerHTML =
    `<p>Play both trader and reviewer. All prices and fills are simulated. No orders leave this demo.</p>
    <p>${html(p.symbol)} has a <b>${money(p.limit)} limit</b> in either direction. Larger orders above ${money(p.threshold)} reserve room while you have ${p.window / 1000} seconds to decide.</p>
    <p>Each symbol has three order slots. A pending order holds one. Booking uses it for one minute. Rejection or expiry frees it immediately.</p>
    <p>The admission price stays fixed. Pending orders hold their original value. Booked shares use the latest mark for capacity. The table shows booked exposure only. Profit uses FIFO cost basis.</p>
    <p>Select any trade in history for its receipt.</p>`;
  dialog.showModal();
};
$("#trades").onclick = (e) => {
  const row = e.target.closest("[data-id]");
  if (row) receipt(row.dataset.id);
};
function receipt(id) {
  const t = state.trade.get(id);
  if (!t) return;
  receiptId = id;
  $("dialog h2").textContent = `${sideOf(t.qty)} ${number(Math.abs(t.qty))} ${t.symbol}`;
  const info = [
    ["Status", labels[t.status]],
    ["Order ID", id.slice(0, 12)],
    ["Requested", utc(t.requested) + " UTC"],
  ];
  if (t.price)
    info.push(
      ["Decision price", money(t.price)],
      ["Order value", money(t.price * Math.abs(t.qty))],
      ["Symbol limit", money(t.limit)],
      ["Review above", money(t.threshold)],
      ["Decision", utc(t.admitted) + " UTC"],
    );
  if (t.deadline) info.push(["Deadline", utc(t.deadline) + " UTC"]);
  if (t.reviewer) info.push(["Reviewer", t.reviewer]);
  if (t.completed) info.push(["Completed", utc(t.completed) + " UTC"]);
  $("#details").innerHTML = info.map(([k, v]) => `<div class="row">${k}<b>${html(v)}</b></div>`).join("");
  if (!dialog.open) dialog.showModal();
}
// Prices in the chart are indicative. The ticket uses the resolver's published mark.
let cursor;
function draw() {
  const chart = $("#chart"),
    tip = $("#tooltip");
  const ticks = [...state.tick.values()].filter((r) => r[0] === selected).sort((a, b) => a[1] - b[1]);
  if (!ticks.length) return;
  const end = ticks.at(-1)[1],
    start = end - minutes * 60000;
  const series = ticks.filter((r) => r[1] >= start);
  const w = chart.clientWidth,
    h = chart.clientHeight,
    right = w - 63,
    bottom = h - 32;
  const prices = series.map((r) => r[2]);
  const max = Math.max(...prices),
    min = Math.min(...prices);
  const pad = Math.max((max - min) * 0.1, 1);
  const x = (t) => 2 + ((right - 6) * (t - start)) / (end - start);
  const y = (p) => 9 + ((bottom - 9) * (max + pad - p)) / (max - min + 2 * pad);
  const line = (x1, y1, x2, y2, color, attr = "") =>
    `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${color}" ${attr}/>`;
  const label = (x, y, t, anchor = "middle", color = "#8992a9") =>
    `<text x="${x}" y="${y}" text-anchor="${anchor}" fill="${color}">${t}</text>`;
  const last = prices.at(-1),
    level = y(last);
  const svg = [
    `<defs><linearGradient id="fill" x1="0" x2="0" y1="0" y2="1">
    <stop stop-color="#a08bff" stop-opacity=".33"/><stop offset="1" stop-color="#977aff" stop-opacity=".01"/>
  </linearGradient></defs>`,
  ];
  for (let i = 0; i <= 4; i++) {
    const p = max + pad - (i * (max - min + 2 * pad)) / 4;
    svg.push(line(0, y(p), right, y(p), "#2b3040", 'stroke-dasharray="3 4"'));
    if (Math.abs(y(p) - level) > 18) svg.push(label(w - 4, y(p) + 4, (p / 100).toFixed(2), "end"));
  }
  const count = w > 580 ? (minutes === 5 ? 5 : 6) : 3;
  for (let i = 0; i <= count; i++) {
    const t = start + ((end - start) * i) / count;
    svg.push(label(x(t), h - 3, utc(t).slice(0, minutes === 1 ? 8 : 5), i === 0 ? "start" : "middle"));
  }
  if (chartType === "line") {
    const path = series.map(([, t, p], i) => `${i ? "L" : "M"}${x(t).toFixed(1)} ${y(p).toFixed(1)}`).join(" ");
    svg.push(`<path d="${path} L${x(end)} ${bottom} L${x(series[0][1])} ${bottom}Z" fill="url(#fill)"/>
      <path d="${path}" stroke="#b29aff" fill="none" stroke-width="2.2" stroke-linejoin="round"/>`);
  } else {
    const interval = minutes === 1 ? 10000 : minutes === 5 ? 15000 : 30000;
    const width = Math.max(3, (((right - 6) * interval) / (end - start)) * 0.65);
    const groups = Map.groupBy(series, (r) => Math.floor((r[1] - start) / interval));
    for (const group of groups.values()) {
      const values = group.map((r) => r[2]),
        open = values[0],
        close = values.at(-1);
      const center = x((group[0][1] + group.at(-1)[1]) / 2),
        color = close >= open ? "#4bdab0" : "#ff7b8a";
      svg.push(
        line(center, y(Math.max(...values)), center, y(Math.min(...values)), color),
        line(center, y(open), center, y(close) + (close === open ? 1 : 0), color, `stroke-width="${width}"`),
      );
    }
  }
  svg.push(
    line(0, level, right, level, "#b09aff88", 'stroke-dasharray="4 5"'),
    `<circle cx="${x(end)}" cy="${level}" r="7" fill="#b19dff40"/><circle cx="${x(end)}" cy="${level}" r="3.6" fill="#beaaff"/>
    <rect x="${right + 6}" y="${level - 11}" rx="5" width="57" height="22" fill="#b9a8ff"/>`,
    label(right + 34, level + 4, (last / 100).toFixed(2), "middle", "#17122c"),
  );
  tip.hidden = cursor == null || cursor > right;
  if (!tip.hidden) {
    const [, t, p] = series.reduce((a, b) => (Math.abs(x(a[1]) - cursor) < Math.abs(x(b[1]) - cursor) ? a : b));
    svg.push(
      line(x(t), 0, x(t), bottom, "#a1a6bf", 'stroke-dasharray="3 3"'),
      `<circle cx="${x(t)}" cy="${y(p)}" r="4" fill="#eae2ff"/>`,
    );
    tip.textContent = utc(t) + " · " + money(p);
    tip.style.left = Math.max(0, Math.min(w - tip.offsetWidth, x(t) - tip.offsetWidth / 2)) + "px";
  }
  $("#chart svg").innerHTML = svg.join("");
}
new ResizeObserver(draw).observe($("#chart"));
$("#chart").onpointermove = (e) => {
  cursor = e.clientX - $("#chart").getBoundingClientRect().left;
  draw();
};
$("#chart").onpointerleave = () => {
  cursor = null;
  draw();
};

function connect() {
  const ws = new WebSocket("ws://" + location.host + "/live");
  let first = true;
  ws.onmessage = (event) => {
    const batch = JSON.parse(event.data);
    offset = batch.now - Date.now();
    if (first) {
      Object.values(state).forEach((map) => map.clear());
      voting.clear();
      live = true;
      $("#connection").className = "live";
      $("#connection").textContent = "Live simulation";
    }
    const changed = new Set();
    for (const [kind, key, data] of batch.changes) {
      changed.add(kind);
      if (data === null) state[kind].delete(key);
      else state[kind].set(key, data);
      if (!first && kind === "trade" && data && data.status !== "requested") {
        if (data.status !== "pending") voting.delete(data.approval);
        notice(`${sideOf(data.qty)} ${number(Math.abs(data.qty))} ${data.symbol} · ${labels[data.status]}`);
      }
    }
    if (first || changed.has("trade")) ledger();
    if (first || changed.has("position") || changed.has("portfolio")) render();
    else if (changed.has("tick")) draw();
    first = false;
  };
  ws.onclose = () => {
    live = false;
    $("#connection").className = "";
    $("#connection").textContent = "Reconnecting";
    ticket();
    clock();
    setTimeout(connect, 1500);
  };
}
connect();
