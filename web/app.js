// raftkv visualizer. Talks to either the Go demo server (/api/*) or the
// same cluster compiled to WebAssembly (window.raftkvWasm).
"use strict";

// ---------------------------------------------------------------------------
// API adapters

const httpApi = {
  mode: "server",
  async view(tail) { return (await fetch(`api/view?tail=${tail}`)).json(); },
  async events(since) { return (await fetch(`api/events?since=${since}`)).json(); },
  async crash(id) { return post(`api/nodes/${id}/crash`); },
  async restart(id) { return post(`api/nodes/${id}/restart`); },
  async partition(groups) { return post("api/partition", { groups }); },
  async heal() { return post("api/heal"); },
  async dropRate(p) { return post("api/droprate", { p }); },
  async op(req) { return post("api/op", req); },
  async reset(n, speed) { return post("api/reset", { n, speed }); },
};

async function post(url, body) {
  const r = await fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
  return r.json();
}

function makeWasmApi(w) {
  const j = (s) => JSON.parse(s);
  return {
    mode: "wasm",
    async view(tail) { return j(w.view(tail)); },
    async events(since) { return j(w.events(since)); },
    async crash(id) { return j(w.crash(id)); },
    async restart(id) { return j(w.restart(id)); },
    async partition(groups) { return j(w.partition(JSON.stringify(groups))); },
    async heal() { return j(w.heal()); },
    async dropRate(p) { return j(w.dropRate(p)); },
    async op(req) { return j(await w.op(JSON.stringify(req))); },
    async reset(n, speed) { return j(await w.reset(n, speed)); },
  };
}

async function pickApi() {
  if (!window.RAFTKV_STATIC) try {
    const r = await fetch("api/view?tail=1", { cache: "no-store" });
    if (r.ok && (r.headers.get("content-type") || "").includes("json")) return httpApi;
  } catch (_) { /* static hosting */ }
  await loadScript("wasm_exec.js");
  const go = new Go(); // eslint-disable-line no-undef
  const ready = new Promise((res) => window.addEventListener("raftkv-ready", res, { once: true }));
  const result = await WebAssembly.instantiateStreaming(fetch("raftkv.wasm"), go.importObject);
  go.run(result.instance);
  await ready;
  return makeWasmApi(window.raftkvWasm);
}

function loadScript(src) {
  return new Promise((res, rej) => {
    const s = document.createElement("script");
    s.src = src; s.onload = res; s.onerror = () => rej(new Error("failed to load " + src));
    document.head.appendChild(s);
  });
}

// ---------------------------------------------------------------------------
// State

const $ = (id) => document.getElementById(id);
const SVGNS = "http://www.w3.org/2000/svg";
const W = 600, H = 560, CX = W / 2, CY = H / 2 - 6, R = 205, NODE_R = 40;

let api;
let view = null;          // last cluster view
let viewAt = 0;           // performance.now() when view arrived
let selected = null;      // selected node id
let lastSeq = 0;          // last RPC event seen
let prevView = null;      // for the narrator
const messages = [];      // in-flight message animations
const nodeEls = {};       // id -> { g, ring, body, label, sub, role }
let layout = {};          // id -> {x, y}

const COLORS = {
  leader: cssVar("--leader"), candidate: cssVar("--candidate"), "pre-candidate": cssVar("--precandidate"),
  follower: cssVar("--follower"), down: cssVar("--down"), vote: cssVar("--vote"), prevote: cssVar("--prevote"),
  append: cssVar("--append"), heartbeat: cssVar("--heartbeat"), snapshot: cssVar("--snapshot"),
  ok: cssVar("--ok"), bad: cssVar("--bad"),
};
function cssVar(n) { return getComputedStyle(document.documentElement).getPropertyValue(n).trim(); }

function termColor(term) {
  if (!term) return "#3b4152";
  const hue = (term * 67 + 190) % 360;
  return `hsl(${hue} 70% 62%)`;
}

// ---------------------------------------------------------------------------
// SVG construction

function el(tag, attrs, parent) {
  const e = document.createElementNS(SVGNS, tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  if (parent) parent.appendChild(e);
  return e;
}

let linkLayer, msgLayer, nodeLayer, centerBig, centerText;

function buildStage(ids) {
  const svg = $("svg");
  svg.innerHTML = "";
  linkLayer = el("g", {}, svg);
  msgLayer = el("g", {}, svg);
  nodeLayer = el("g", {}, svg);
  centerBig = el("text", { x: CX, y: CY + 4, class: "center-big" }, svg);
  centerText = el("text", { x: CX, y: CY + 26, class: "center-text" }, svg);
  layout = {};
  ids.forEach((id, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / ids.length;
    layout[id] = { x: CX + R * Math.cos(a), y: CY + R * Math.sin(a) };
  });
  // links
  for (let i = 0; i < ids.length; i++) for (let j = i + 1; j < ids.length; j++) {
    const a = layout[ids[i]], b = layout[ids[j]];
    el("line", { x1: a.x, y1: a.y, x2: b.x, y2: b.y, class: "link", "data-a": ids[i], "data-b": ids[j] }, linkLayer);
  }
  for (const id of ids) {
    const { x, y } = layout[id];
    const g = el("g", { class: "node-hit", transform: `translate(${x},${y})` }, nodeLayer);
    g.addEventListener("click", () => select(id));
    const halo = el("circle", { r: NODE_R + 14, fill: "transparent", stroke: "transparent", "stroke-width": 2 }, g);
    const track = el("circle", { r: NODE_R + 7, fill: "none", stroke: "#1b2030", "stroke-width": 4 }, g);
    const ring = el("circle", {
      r: NODE_R + 7, fill: "none", stroke: COLORS.follower, "stroke-width": 4, "stroke-linecap": "round",
      transform: "rotate(-90)", "stroke-dasharray": `0 999`,
    }, g);
    const body = el("circle", { r: NODE_R, fill: "#151a24", stroke: COLORS.follower, "stroke-width": 2.5 }, g);
    const label = el("text", { y: -6, class: "node-label" }, g); label.textContent = id;
    const sub = el("text", { y: 14, class: "node-sub" }, g);
    const role = el("text", { y: NODE_R + 30, class: "node-role" }, g);
    const crown = el("path", { d: "M-13,-52 l6,8 l7,-11 l7,11 l6,-8 l-3,14 h-20 z", fill: COLORS.leader, opacity: 0 }, g);
    nodeEls[id] = { g, halo, track, ring, body, label, sub, role, crown };
  }
}

// ---------------------------------------------------------------------------
// Rendering

function renderNodes() {
  if (!view) return;
  const elapsed = performance.now() - viewAt;
  const maxTimeout = view.timings.electionMaxMs;
  const circ = 2 * Math.PI * (NODE_R + 7);
  for (const n of view.nodes) {
    const e = nodeEls[n.id];
    if (!e) continue;
    const role = n.up ? n.role : "down";
    const color = COLORS[role];
    e.body.setAttribute("stroke", color);
    e.body.setAttribute("fill", n.up ? "#151a24" : "#0f1218");
    e.body.setAttribute("stroke-width", role === "leader" ? 4 : 2.5);
    e.label.setAttribute("fill", n.up ? "#e6e9ef" : "#5b6377");
    e.sub.textContent = n.up ? `term ${n.term}` : "crashed";
    e.role.textContent = n.up ? `${role}${n.group ? " · net " + n.group : ""}` : `down · term ${n.term} on disk`;
    e.role.setAttribute("fill", color);
    e.crown.setAttribute("opacity", role === "leader" ? 1 : 0);
    e.halo.setAttribute("stroke", selected === n.id ? "#3d5c8f" : "transparent");

    // Election timeout ring: how much time is left before this follower
    // gives up on the leader and starts an election.
    let frac = 0;
    if (n.up && role !== "leader" && maxTimeout > 0) {
      const left = Math.max(0, n.electionDeadlineMs - elapsed);
      frac = Math.min(1, left / maxTimeout);
    }
    if (n.up && role === "leader") frac = 1;
    e.ring.setAttribute("stroke", COLORS[role] || COLORS.follower);
    e.ring.setAttribute("stroke-dasharray", `${(frac * circ).toFixed(1)} ${circ}`);
    e.ring.setAttribute("opacity", role === "leader" ? 0.25 : 0.9);
  }
  // Links: cut if either end is down or nodes are in different partitions.
  const byId = Object.fromEntries(view.nodes.map((n) => [n.id, n]));
  for (const line of linkLayer.children) {
    const a = byId[line.dataset.a], b = byId[line.dataset.b];
    const cut = !a || !b || !a.up || !b.up || a.group !== b.group;
    line.setAttribute("class", cut ? "link cut" : "link");
  }
  const leader = view.leaderId ? byId[view.leaderId] : null;
  centerBig.textContent = leader ? `term ${leader.term}` : "no leader";
  centerText.textContent = leader ? `leader ${leader.id} · commit ${leader.commitIndex}` : "election in progress…";
  $("leaderInfo").textContent = leader ? `leader ${leader.id} · term ${leader.term}` : "no leader";
}

function animateMessages(now) {
  for (let i = messages.length - 1; i >= 0; i--) {
    const m = messages[i];
    const t = (now - m.start) / m.dur;
    if (t >= 1) {
      m.dot.remove();
      messages.splice(i, 1);
      if (m.then) m.then();
      continue;
    }
    if (t < 0) { m.dot.setAttribute("opacity", 0); continue; }
    const tt = m.dropped ? Math.min(t, 0.5) : t;
    const x = m.a.x + (m.b.x - m.a.x) * tt, y = m.a.y + (m.b.y - m.a.y) * tt;
    m.dot.setAttribute("cx", x); m.dot.setAttribute("cy", y);
    m.dot.setAttribute("opacity", m.dropped && t > 0.5 ? (1 - t) * 2 : 1);
  }
}

function launch(from, to, color, dur, r, opts = {}) {
  const a = shrink(layout[from], layout[to]), b = shrink(layout[to], layout[from]);
  if (!a || !b) return;
  const dot = el("circle", { r, fill: color, cx: a.x, cy: a.y, opacity: 0 }, msgLayer);
  messages.push({ a, b, dot, start: performance.now() + (opts.delay || 0), dur, dropped: !!opts.dropped, then: opts.then });
}

function shrink(p, toward) {
  if (!p || !toward) return null;
  const dx = toward.x - p.x, dy = toward.y - p.y, d = Math.hypot(dx, dy) || 1;
  return { x: p.x + (dx / d) * (NODE_R + 8), y: p.y + (dy / d) * (NODE_R + 8) };
}

function onEvents(evs) {
  if (!Array.isArray(evs)) return;
  // Avoid flooding the screen if the tab was in the background.
  const fresh = evs.slice(-60);
  for (const e of evs) lastSeq = Math.max(lastSeq, e.seq);
  for (const e of fresh) {
    const dur = Math.max(180, e.latencyMs || 200);
    const color = e.dropped ? COLORS.bad : COLORS[e.kind] || COLORS.heartbeat;
    const r = e.kind === "heartbeat" ? 3.5 : e.kind === "append" ? 5.5 + Math.min(4, e.entries) : e.kind === "snapshot" ? 9 : 5;
    if (e.kind === "snapshot" && !e.dropped)
      say(`<b>${e.from}</b> sent its snapshot to <b>${e.to}</b>: the entries ${e.to} is missing were already compacted out of the leader's log.`, true);
    launch(e.from, e.to, color, dur, r, {
      dropped: e.dropped,
      then: e.dropped ? null : () => launch(e.to, e.from, e.ok ? COLORS.ok : COLORS.bad, dur, 2.8),
    });
  }
}

// --- Node card --------------------------------------------------------------

function select(id) {
  selected = id;
  renderCard();
  renderNodes();
}

function renderCard() {
  const n = view && view.nodes.find((x) => x.id === selected);
  $("nodeTitle").textContent = selected || "-";
  $("crashBtn").disabled = !n || !n.up;
  $("restartBtn").disabled = !n || n.up;
  if (!n) { $("nodeBody").innerHTML = '<p class="empty">Click a node in the diagram.</p>'; return; }
  const role = n.up ? n.role : "down";
  const match = n.matchIndex
    ? Object.entries(n.matchIndex).sort().map(([k, v]) => `${k}:${v}`).join("  ")
    : "-";
  const data = n.data ? Object.entries(n.data).sort(([a], [b]) => a.localeCompare(b)) : [];
  $("nodeBody").innerHTML = `
    <dl class="kv-grid">
      <dt>role</dt><dd><span class="pill ${role}">${role}</span></dd>
      <dt>term</dt><dd>${n.term}</dd>
      <dt>voted for</dt><dd>${n.votedFor || "-"}</dd>
      <dt>knows leader</dt><dd>${n.leaderId || "-"}</dd>
      <dt>log</dt><dd>last index ${n.lastLogIndex} (term ${n.lastLogTerm})</dd>
      <dt>snapshot</dt><dd>${n.snapshotIndex ? `entries ≤ ${n.snapshotIndex} · ${n.snapshotBytes} bytes` : "none yet"}</dd>
      <dt>commit / applied</dt><dd>${n.commitIndex} / ${n.lastApplied}</dd>
      ${role === "leader" ? `<dt>matchIndex</dt><dd>${match}</dd>` : ""}
      ${n.up && role !== "leader" ? `<dt>election in</dt><dd>${Math.max(0, n.electionDeadlineMs)} ms</dd>` : ""}
    </dl>
    ${n.up
      ? (data.length
        ? `<table class="data-table">${data.map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join("")}</table>`
        : '<p class="empty" style="margin-top:10px">State machine is empty.</p>')
      : '<p class="empty" style="margin-top:10px">Crashed: the in-memory KV map is gone. Term, vote, log and snapshot survive on "disk"; on restart the snapshot is loaded and the log after it replayed.</p>'}
  `;
}

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

// --- Log matrix --------------------------------------------------------------

function renderLogs() {
  if (!view) return;
  let lo = Infinity, hi = 0;
  for (const n of view.nodes) {
    for (const e of n.logTail) { lo = Math.min(lo, e.index); hi = Math.max(hi, e.index); }
    if (n.snapshotIndex) { lo = Math.min(lo, n.snapshotIndex); hi = Math.max(hi, n.snapshotIndex); }
  }
  const table = $("logTable");
  if (hi === 0) { table.innerHTML = '<tr><td class="empty">empty logs</td></tr>'; return; }
  // Always show a full window, so compacted entries appear as striped cells.
  lo = Math.max(1, hi - 23);
  let html = '<tr><th class="rowhead"></th>';
  for (let i = lo; i <= hi; i++) html += `<th>${i}</th>`;
  html += "</tr>";
  for (const n of view.nodes) {
    const byIdx = Object.fromEntries(n.logTail.map((e) => [e.index, e]));
    html += `<tr class="${n.up ? "" : "down"}"><th class="rowhead">${n.id}${n.up && n.role === "leader" ? " ★" : ""}</th>`;
    for (let i = lo; i <= hi; i++) {
      const e = byIdx[i];
      if (!e && i <= n.snapshotIndex) {
        html += `<td class="log-cell snap" title="compacted: entries ≤ ${n.snapshotIndex} live in the snapshot">${i === n.snapshotIndex ? "S" : ""}</td>`;
        continue;
      }
      if (!e) { html += '<td class="log-cell blank"></td>'; continue; }
      const committed = i <= n.commitIndex;
      const c = termColor(e.term);
      const noop = !e.command;
      const title = noop ? `no-op (term ${e.term})` : `${describe(e.command)} (term ${e.term})`;
      html += `<td class="log-cell ${committed ? "" : "uncommitted"} ${noop ? "noop" : ""}" style="background:${c};border-color:${c};${committed ? "" : `color:${c}`}" title="${esc(title)}">${e.term}</td>`;
    }
    html += "</tr>";
  }
  table.innerHTML = html;
}

function describe(b64) {
  try {
    const c = JSON.parse(atob(b64));
    if (c.op === "put") return `put ${c.key}=${c.value}`;
    if (c.op === "cas") return `cas ${c.key}: ${c.expected ?? "∅"} → ${c.value}`;
    return `${c.op} ${c.key}`;
  } catch (_) { return "command"; }
}

// --- Narrator ----------------------------------------------------------------

function narrate(prev, cur) {
  if (!prev || !cur) return;
  const p = Object.fromEntries(prev.nodes.map((n) => [n.id, n]));
  for (const n of cur.nodes) {
    const o = p[n.id];
    if (!o) continue;
    if (o.up && !n.up) say(`<b>${n.id}</b> crashed. Its log, term, vote and snapshot are persisted; its in-memory KV map is lost.`);
    if (!o.up && n.up) say(`<b>${n.id}</b> restarted from disk at term ${n.term} and will catch up from the leader.`);
    if (n.up && n.role === "pre-candidate" && o.role !== "pre-candidate")
      say(`<b>${n.id}</b> timed out waiting for a heartbeat. Before raising its term it asks the others whether it could win (PreVote).`, true);
    if (n.up && n.role === "candidate" && (o.role !== "candidate" || o.term !== n.term))
      say(`<b>${n.id}</b> won the pre-vote and started a real election for term ${n.term}.`);
    if (n.up && n.role === "leader" && (o.role !== "leader" || o.term !== n.term))
      say(`<b>${n.id}</b> won a majority of votes and is now leader for term ${n.term}. It appends a no-op to commit earlier entries.`);
    if (n.up && o.up && o.role === "leader" && n.role === "follower")
      say(n.term > o.term
        ? `<b>${n.id}</b> saw a higher term (${n.term}) and stepped down to follower.`
        : `<b>${n.id}</b> has not heard from a majority for a whole election timeout, so it stepped down on its own (CheckQuorum). It stops serving reads and writes instead of acting as a stale leader.`);
    if (!saidSnapshot && n.up && o.up && o.snapshotIndex === 0 && n.snapshotIndex > 0 && (saidSnapshot = true))
      say(`<b>${n.id}</b> took its first snapshot: log entries up to ${n.snapshotIndex} are replaced by a copy of the KV map, so the log stays short.`, true);
  }
  const g1 = JSON.stringify(prev.nodes.map((n) => n.group)), g2 = JSON.stringify(cur.nodes.map((n) => n.group));
  if (g1 !== g2) say(cur.nodes.some((n) => n.group) ? "The network is now partitioned. Only the side with a majority can elect a leader and commit." : "The network healed. Nodes on the minority side will adopt the majority's log.");
}

let lastSay = "";
let saidSnapshot = false;
function say(html, quiet) {
  if (quiet && html === lastSay) return;
  lastSay = html;
  const li = document.createElement("li");
  li.innerHTML = `<time>${new Date().toLocaleTimeString([], { hour12: false })}</time><span>${html}</span>`;
  const feed = $("feed");
  feed.prepend(li);
  while (feed.children.length > 60) feed.lastChild.remove();
}

// ---------------------------------------------------------------------------
// Loops

async function pollView() {
  try {
    const v = await api.view(24);
    narrate(view, v);
    prevView = view;
    view = v;
    viewAt = performance.now();
    const ids = v.nodes.map((n) => n.id);
    if (Object.keys(layout).join() !== ids.join()) {
      buildStage(ids);
      fillTargets(ids);
      if (!ids.includes(selected)) selected = ids[0];
    }
    renderNodes();
    renderCard();
    renderLogs();
  } catch (e) { console.error(e); }
  setTimeout(pollView, 250);
}

async function pollEvents() {
  try { onEvents(await api.events(lastSeq)); } catch (e) { console.error(e); }
  setTimeout(pollEvents, 120);
}

function frame(now) {
  renderNodes();
  animateMessages(now);
  requestAnimationFrame(frame);
}

function fillTargets(ids) {
  const sel = $("target");
  const cur = sel.value;
  sel.innerHTML = '<option value="">smart client (follow leader)</option>' + ids.map((id) => `<option value="${id}">only ${id} (no redirect)</option>`).join("");
  if (ids.includes(cur)) sel.value = cur;
}

// ---------------------------------------------------------------------------
// Controls

function leaderId() { return view && view.leaderId; }
function upIds() { return view ? view.nodes.filter((n) => n.up).map((n) => n.id) : []; }

function wire() {
  $("crashBtn").onclick = () => selected && api.crash(selected);
  $("restartBtn").onclick = () => selected && api.restart(selected);
  $("crashLeader").onclick = () => { const l = leaderId(); if (l) api.crash(l); else say("There is no leader to crash right now."); };
  $("isolateLeader").onclick = () => {
    const l = leaderId(); if (!l) return say("There is no leader to isolate right now.");
    api.partition([[l], view.nodes.map((n) => n.id).filter((x) => x !== l)]);
  };
  $("splitBrain").onclick = () => {
    const ids = view.nodes.map((n) => n.id);
    const l = leaderId();
    // Put the current leader on the minority side so a new leader is elected
    // on the majority side and the old one keeps accepting doomed writes.
    const minority = [];
    if (l) minority.push(l);
    for (const id of ids) if (minority.length < Math.floor((ids.length - 1) / 2) && !minority.includes(id)) minority.push(id);
    api.partition([minority, ids.filter((x) => !minority.includes(x))]);
  };
  $("heal").onclick = () => api.heal();
  $("restartAll").onclick = () => { for (const n of view.nodes) if (!n.up) api.restart(n.id); };
  $("drop").oninput = (e) => {
    const p = Number(e.target.value) / 100;
    $("dropVal").textContent = `${e.target.value}%`;
    api.dropRate(p);
  };
  $("reset").onclick = async () => {
    await api.reset(Number($("size").value), $("speed").value);
    $("drop").value = 0; $("dropVal").textContent = "0%";
    lastSeq = 0; view = null; layout = {};
    messages.splice(0).forEach((m) => m.dot.remove());
    $("history").innerHTML = "";
    saidSnapshot = false;
    say("Cluster reset. Every node starts as a follower in term 0.");
  };
  $("op").onchange = () => {
    const op = $("op").value;
    $("value").disabled = op === "get" || op === "delete";
    $("expected").hidden = op !== "cas";
  };
  $("opForm").onsubmit = async (ev) => {
    ev.preventDefault();
    const op = $("op").value, key = $("key").value.trim(), value = $("value").value;
    if (!key) return;
    const req = { op, key, node: $("target").value };
    if (op === "put" || op === "cas") req.value = value;
    if (op === "cas" && $("expected").value !== "") req.expected = $("expected").value;
    const li = document.createElement("li");
    const label = op === "get" || op === "delete" ? `${op.toUpperCase()} ${key}` :
      op === "cas" ? `CAS ${key}: ${req.expected ?? "∅"} → ${value}` : `PUT ${key} = ${value}`;
    li.innerHTML = `<span class="cmd">${esc(label)}</span><span class="res pending">waiting for commit…</span><span class="meta"></span>`;
    $("history").prepend(li);
    const r = await api.op(req);
    const res = li.querySelector(".res"), meta = li.querySelector(".meta");
    if (r.error) {
      res.className = "res err"; res.textContent = "error";
      meta.textContent = `${r.error} · via ${(r.hops || []).join(" → ") || "-"}`;
      return;
    }
    res.className = "res ok";
    if (op === "get") res.textContent = r.found ? JSON.stringify(r.value) : "(not found)";
    else if (op === "cas") res.textContent = r.ok ? "swapped" : "condition failed";
    else if (op === "delete") res.textContent = r.ok ? "deleted" : "(not found)";
    else res.textContent = "ok";
    const how = op === "get" ? `read index ${r.index}` : `committed at index ${r.index}`;
    meta.textContent = `${how} · via ${r.hops.join(" → ")} · ${r.tookMs} ms`;
  };
  document.addEventListener("keydown", (e) => {
    if (e.target.tagName === "INPUT" || e.target.tagName === "SELECT") return;
    const n = Number(e.key);
    if (view && n >= 1 && n <= view.nodes.length) select(view.nodes[n - 1].id);
    if (e.key === "x" && selected) api.crash(selected);
    if (e.key === "r" && selected) api.restart(selected);
  });
}

(async function main() {
  try {
    api = await pickApi();
  } catch (e) {
    $("loading").textContent = "failed to start: " + e.message;
    return;
  }
  $("mode").textContent = api.mode === "wasm" ? "running in your browser · wasm" : "go server";
  $("runtimeNote").textContent = api.mode === "wasm"
    ? "The Go Raft implementation runs right here in your browser (WebAssembly) on a simulated network."
    : "Served by the Go demo server; nodes talk over a simulated in-process network.";
  $("loading").classList.add("hidden");
  wire();
  say("Cluster booted. All nodes start as followers; the first one whose election timer runs out becomes a candidate.");
  pollView();
  pollEvents();
  requestAnimationFrame(frame);
})();
