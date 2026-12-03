// CogNets federation console - talks only to the console backend (cognets_sim/ui.py).
"use strict";

const REG_PREFIX = "urn:ngsi-ld:ContextSourceRegistration:cognets:csr:";   // federation.py
const SUB_PREFIX = "urn:ngsi-ld:Subscription:cognets:copy:";
const BLOCK_PREFIX = "urn:ngsi-ld:Subscription:cognets:block:";            // agent.py: the blocks' own subscriptions

const S = {
  snap: null,
  sel: null,                  // {kind: "device" | "broker" | "edge", id}; an edge id is its key in S.byKey
  back: null,                 // the device or broker an edge was opened from
  model: [],                  // every subscription and registration, grouped as the map draws them
  byKey: new Map(),
  payloads: new Map(),        // object id -> {busy, at, res, err}: live payloads of the selected edge
  explain: true,              // notes next to the fields of a payload
  objKind: "all",             // the Subscriptions & registrations tab: all | sub | reg
  objFilter: "",
  pendingQuery: null,         // {broker, type}: run once the broker's inspector is built
  layers: { swarm: true, device: true, reads: true },
  sent: new Map(),            // copy subscription id -> timesSent at the previous snapshot
  edges: new Map(),           // edge key -> {path, hit, model}
  particles: [],
  raf: null,
  reduced: matchMedia("(prefers-reduced-motion: reduce)").matches,
  nodesFor: null,             // layout key the map was built for
  cols: [],                   // devices drawn as columns, in device-number order
  addCol: false,              // an "Add device" column after them
  addFull: false,             // ... greyed out: MAX_DEVICES devices exist
  L: null,                    // layout: column spacing, box widths, compact labels
  scenarios: null,            // catalogue from the backend
  inspectorKey: null,
  query: null,
  job: { id: 0, since: 0, label: "", running: false, exit: null, result: null },
  eventsSeq: -1,
};

// ------------------------------------------------------------------------------------- helpers

const $ = (sel, root = document) => root.querySelector(sel);
const NS = "http://www.w3.org/2000/svg";
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

function svg(tag, attrs = {}, parent = null) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}
function setAttrs(e, attrs) {
  for (const [k, v] of Object.entries(attrs)) if (e.getAttribute(k) !== String(v)) e.setAttribute(k, v);
}
function setText(e, text) { if (e.textContent !== text) e.textContent = text; }
function patch(node, html) { if (node && node._html !== html) { node.innerHTML = html; node._html = html; } }

const devOf = (broker) => (broker === "laptop-broker" ? null : broker.slice(0, broker.lastIndexOf("-")));
const devNum = (broker) => { const m = /^dev(\d+)-/.exec(broker || ""); return m ? Number(m[1]) : 0; };
const kindOf = (broker) => (broker === "laptop-broker" ? "laptop" : broker.slice(broker.lastIndexOf("-") + 1));
const slot = (dev) => S.cols.indexOf(dev);
const device = (id) => S.snap.devices.find((d) => d.id === id);
const plural = (n, one, many = one + "s") => `${n} ${n === 1 ? one : many}`;
const list = (xs) => (xs && xs.length ? xs.join(", ") : "none");

function clock(epochS) {
  return new Date(epochS * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
}
function ago(iso) {
  if (!iso) return "never";
  const s = Math.max(0, (Date.now() - Date.parse(iso)) / 1000);
  return s < 1 ? "just now" : s < 90 ? `${s.toFixed(0)} s ago` : `${Math.round(s / 60)} min ago`;
}
function uptime(s) {
  if (s == null) return "not answering";
  if (s >= 86400) return `${Math.floor(s / 86400)} d`;
  if (s >= 3600) return `${Math.floor(s / 3600)} h`;
  if (s >= 60) return `${Math.floor(s / 60)} min`;
  return `${s} s`;
}
function classOf(type) {
  const t = S.snap.types;
  return t.swarm.includes(type) ? "swarm" : t.device.includes(type) ? "device" : "local";
}

async function api(method, path, body) {
  const r = await fetch(path, {
    method,
    headers: body ? { "Content-Type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.error || `HTTP ${r.status}`);
  return data;
}

function toast(text, err = false) {
  const t = document.createElement("div");
  t.className = "toast" + (err ? " err" : "");
  t.textContent = text;
  $("#toasts").appendChild(t);
  setTimeout(() => t.remove(), err ? 7000 : 4000);
}

// ------------------------------------------------------------------------------------- geometry

const G = { x0: 265, x1: 1100, lapX: 682.5, lapY: 58, lapW: 236, lapH: 54, ddmY: 290, ndsY: 470, bw: 150, bh: 58 };

// Columns: every device that exists or is a member; absent ones (never created, removed) are not drawn.
function layout() {
  const snap = S.snap;
  S.cols = snap.devices.filter((d) => d.power !== "absent" || d.member || d.busy).map((d) => d.id);
  S.addCol = snap.docker.ok;
  S.addFull = snap.present >= snap.maxDevices;
  const n = S.cols.length + (S.addCol ? 1 : 0);
  const spacing = n <= 1 ? G.x1 - G.x0 : (G.x1 - G.x0) / (n - 1);
  const bw = Math.max(64, Math.min(150, spacing - 30));
  S.L = { n, spacing, bw, bandW: Math.max(76, Math.min(184, spacing - 10)), k: bw / 150, compact: bw < 120,
          thin: S.cols.length > 6 };
  G.bw = bw;
  return `${S.cols.join(",")}|${S.addCol}|${S.addFull}|${S.L.compact}`;
}

function colX(i) {
  return S.L.n <= 1 ? (G.x0 + G.x1) / 2 : G.x0 + i * S.L.spacing;
}

function edgePath(e) {
  const n = S.cols.length, k = S.L.k, half = G.bw / 2 - 4;
  const sl = (b) => slot(devOf(b));
  const top = G.ddmY - G.bh / 2, ddmBottom = G.ddmY + G.bh / 2, ndsTop = G.ndsY - G.bh / 2;
  const wide = (span, base, step, cap) => Math.min(base + step * span, base + (cap * span) / Math.max(1, n - 1));
  if (e.kind === "reg" && e.cls === "laptop") {
    const i = sl(e.to), x = colX(i), spread = Math.min(30, (G.lapW - 30) / Math.max(1, n));
    const sx = G.lapX + (i - (n - 1) / 2) * spread, sy = G.lapY + G.lapH / 2;
    return `M${sx},${sy} C${sx},${sy + 95} ${x},${top - 95} ${x},${top}`;
  }
  if (e.kind === "reg" && e.cls === "mesh") {
    let a = sl(e.from), b = sl(e.to);
    if (a > b) [a, b] = [b, a];
    const span = b - a, off = Math.min(half, k * (14 + 12 * span)), h = wide(span, 30, 24, 120);
    const sx = colX(a) + off, ex = colX(b) - off;
    return `M${sx},${top} Q${(sx + ex) / 2},${top - 2 * h} ${ex},${top}`;
  }
  if (e.kind === "reg") {                                   // local: NDS -> own DDM
    const x = colX(sl(e.from)) - k * 46;
    return `M${x},${ndsTop} L${x},${ddmBottom}`;
  }
  if (e.cls === "swarm") {                                  // Leader DDM -> DDM of a member
    const a = sl(e.from), b = sl(e.to), span = Math.abs(b - a), dir = Math.sign(b - a) || 1;
    const off = Math.min(half, k * (34 + 8 * span)), h = wide(span, 22, 18, 90);
    const sx = colX(a) + dir * off, ex = colX(b) - dir * off;
    return `M${sx},${ddmBottom} Q${(sx + ex) / 2},${ddmBottom + 2 * h} ${ex},${ddmBottom}`;
  }
  const i = sl(e.from), holder = devOf(e.to);               // device copy: NDS -> Leader / Replica DDM
  const rank = holder === S.snap.swarm.leader ? 0 : holder === S.snap.swarm.replica ? 1 : 2;
  const sx = colX(i) + k * (2 + 24 * rank), ex = colX(slot(holder)) + k * (-32 + 64 * (n > 1 ? i / (n - 1) : 0.5));
  return `M${sx},${ndsTop} C${sx},${ndsTop - 75} ${ex},${ddmBottom + 75} ${ex},${ddmBottom}`;
}

// ------------------------------------------------------------------------------------- edge model

function parseId(id) {
  if (id.startsWith(REG_PREFIX)) {
    const [src, dst] = id.slice(REG_PREFIX.length).split(":");
    const purpose = src === "laptop-broker" ? "laptop" : src.endsWith("-nds") ? "local" : "mesh";
    return { kind: "reg", cls: purpose, src, dst };
  }
  if (id.startsWith(SUB_PREFIX)) {
    const [kind, src, dst] = id.slice(SUB_PREFIX.length).split(":");
    return { kind: "copy", cls: kind, src, dst };
  }
  return null;
}

function meshKey(a, b) {
  const [x, y] = devNum(a) < devNum(b) ? [a, b] : [b, a];
  return { key: `mesh:${x}|${y}`, from: x, to: y };
}

// The key of the map edge an object belongs to: the two registrations between a pair of DDMs share one.
function edgeKeyOf(id) {
  const p = parseId(id);
  return p && p.cls === "mesh" ? meshKey(p.src, p.dst).key : id;
}

// Every managed subscription and registration the brokers report, plus the planned ones not created yet,
// grouped by map edge. Objects whose ends are not drawn (a device being removed) are included too.
function buildModel(snap) {
  const out = [], mesh = new Map();
  for (const b of Object.values(snap.brokers)) {
    for (const g of b.regs) {
      const obj = { ...g, holder: b.name, stale: b.stale };
      if (g.purpose === "mesh") {
        const m = meshKey(g.src, g.dst);
        if (!mesh.has(m.key)) { mesh.set(m.key, { key: m.key, kind: "reg", cls: "mesh", from: m.from, to: m.to, objs: [] }); out.push(mesh.get(m.key)); }
        mesh.get(m.key).objs.push(obj);
      } else {
        out.push({ key: g.id, kind: "reg", cls: g.purpose, from: g.src, to: g.dst, objs: [obj] });
      }
    }
    for (const s of b.subs) {
      out.push({ key: s.id, kind: "copy", cls: s.kind, from: s.src, to: s.dst, objs: [{ ...s, holder: b.name, stale: b.stale }] });
    }
  }
  // In the plan but not on a broker that answers: the reconciler has not created it yet.
  if (snap.plan) {
    for (const [bname, ids] of Object.entries(snap.plan.ids)) {
      const b = snap.brokers[bname];
      if (!b || !b.reachable) continue;
      const have = new Set([...b.regs, ...b.subs].filter((o) => !o.retiring).map((o) => o.id));
      for (const id of ids) {
        const p = !have.has(id) && parseId(id);
        if (!p) continue;
        const ends = p.cls === "mesh" ? meshKey(p.src, p.dst) : { from: p.src, to: p.dst };
        out.push({ key: "ghost:" + id, kind: p.kind, cls: p.cls, from: ends.from, to: ends.to, ghost: true,
                   objs: [{ id, src: p.src, dst: p.dst, holder: bname, planned: true, types: [] }] });
      }
    }
  }
  for (const e of mesh.values()) e.objs.sort((a, b) => devNum(a.src) - devNum(b.src));
  return out;
}

// A selected edge that changes key keeps its selection: planned -> created, or created -> planned again.
function resolveEdgeSel() {
  if (!S.sel || S.sel.kind !== "edge" || S.byKey.has(S.sel.id)) return;
  const bare = S.sel.id.replace(/^ghost:/, "");
  const alt = [bare, edgeKeyOf(bare), "ghost:" + bare].find((k) => S.byKey.has(k));
  if (alt) S.sel.id = alt;
}

function edgeState(e) {
  if (e.ghost) return "ghost";
  const objs = e.objs;
  if (objs.every((o) => o.retiring)) return "retiring";
  if (objs.some((o) => o.stale)) return "stale";
  if (e.kind === "copy" && objs[0].status === "failed") return "failed";
  return "";
}

const layerOf = (e) => (e.kind === "copy" ? e.cls : "reads");

function markerFor(e, state) {
  const colour = state === "failed" || state === "ghost" ? "fault"
    : state === "retiring" || state === "stale" ? "muted"
    : e.kind === "copy" ? e.cls : e.cls === "laptop" ? "neutral" : e.cls === "local" ? "swarm" : "device";
  const m = `url(#m-${colour})`;
  if (e.cls === "mesh") {
    const readers = new Set(e.objs.filter((o) => !o.retiring || e.objs.every((x) => x.retiring)).map((o) => o.src));
    return { end: readers.has(e.from) ? m : "none", start: readers.has(e.to) ? m : "none" };
  }
  return { end: m, start: "none" };
}

function selectedBrokers() {
  if (!S.sel) return null;
  if (S.sel.kind === "broker") return new Set([S.sel.id]);
  if (S.sel.kind === "edge") { const e = S.byKey.get(S.sel.id); return new Set(e ? [e.from, e.to] : []); }
  return new Set([`${S.sel.id}-nds`, `${S.sel.id}-ddm`]);
}

// ------------------------------------------------------------------------------------- map: nodes

function buildNodes(key) {
  S.nodesFor = key;
  const { bandW, compact } = S.L;
  const lanes = $("#lanes"), bands = $("#bands"), nodes = $("#nodes");
  lanes.replaceChildren(); bands.replaceChildren(); nodes.replaceChildren();
  for (const [y, title, sub] of [
    [G.lapY, "Laptop", "terminal device, reads only"],
    [G.ddmY, "DDM", "copies held for the swarm"],
    [G.ndsY, "NDS", "the device's own records"],
  ]) {
    svg("text", { x: 22, y: y - 3, class: "lane-title" }, lanes).textContent = title;
    svg("text", { x: 22, y: y + 15, class: "lane-sub" }, lanes).textContent = sub;
  }
  const bandTop = G.ddmY - G.bh / 2 - 34, bandH = G.ndsY - G.ddmY + G.bh + (compact ? 98 : 80);
  const below = G.ndsY + G.bh / 2;
  S.cols.forEach((id, i) => {
    const x = colX(i);
    const g = svg("g", { "data-dev": id }, bands);
    const band = svg("rect", { class: "band", x: x - bandW / 2, y: bandTop, width: bandW, height: bandH, rx: 14, tabindex: 0, role: "button" }, g);
    band.addEventListener("click", () => select("device", id));
    band.addEventListener("keydown", (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); select("device", id); } });
    svg("text", { class: "dev-busy", x, y: G.ddmY - G.bh / 2 - 13, "text-anchor": "middle" }, g);
    const chip = svg("g", { class: "chip" }, g);
    if (compact) {   // name above the chip, both centred
      svg("text", { class: "dev-name", x, y: below + 30, "text-anchor": "middle" }, g).textContent = id;
      svg("rect", { rx: 9, height: 19, y: below + 39 }, chip);
      svg("text", { y: below + 53, "text-anchor": "middle", x }, chip);
    } else {
      svg("text", { class: "dev-name", x: x - bandW / 2 + 12, y: below + 34 }, g).textContent = id;
      svg("rect", { rx: 9, height: 19, y: below + 19 }, chip);
      svg("text", { y: below + 33, "text-anchor": "end", x: x + bandW / 2 - 18 }, chip);
    }
    for (const kind of ["ddm", "nds"]) brokerBox(nodes, `${id}-${kind}`, x, kind === "ddm" ? G.ddmY : G.ndsY, G.bw, kind.toUpperCase());
  });
  if (S.addCol) {
    const x = colX(S.cols.length);
    const full = S.addFull, mid = (G.ddmY + G.ndsY) / 2;
    const g = svg("g", full ? { class: "add-col full", "aria-disabled": "true" }
                            : { class: "add-col", tabindex: 0, role: "button", "aria-label": "Add a device" }, bands);
    svg("title", {}, g);
    svg("rect", { x: x - bandW / 2, y: bandTop, width: bandW, height: bandH, rx: 14 }, g);
    if (!full) svg("text", { class: "add-plus", x, y: mid - 2, "text-anchor": "middle" }, g).textContent = "+";
    svg("text", { class: "add-label", x, y: full ? mid : mid + 26, "text-anchor": "middle" }, g).textContent = full ? "Limit reached" : "Add device";
    if (full) {
      svg("text", { class: "add-label sub", x, y: mid + 20, "text-anchor": "middle" }, g).textContent = `${S.snap.maxDevices} devices`;
    } else {
      g.addEventListener("click", addDevice);
      g.addEventListener("keydown", (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); addDevice(); } });
    }
  }
  brokerBox(nodes, "laptop-broker", G.lapX, G.lapY, G.lapW, "laptop-broker");
}

function brokerBox(parent, name, x, y, w, label) {
  const pad = w < 120 ? 8 : 12;
  const g = svg("g", { class: "box", "data-broker": name, tabindex: 0, role: "button", "aria-label": `Broker ${name}` }, parent);
  svg("rect", { class: "frame", x: x - w / 2, y: y - G.bh / 2, width: w, height: G.bh, rx: 8 }, g);
  svg("text", { class: "b-name", x: x - w / 2 + pad, y: y - 5 }, g).textContent = label;
  svg("text", { class: "b-count", x: x + w / 2 - pad, y: y - 5, "text-anchor": "end" }, g);
  if (name !== "laptop-broker") {
    svg("rect", { class: "track", x: x - w / 2 + pad, y: y + 7, width: w - 2 * pad, height: 7, rx: 3.5 }, g);
    for (const c of ["swarm", "device", "local"]) svg("rect", { class: `seg-${c}`, x: x - w / 2 + pad, y: y + 7, width: 0, height: 7 }, g);
  } else {
    svg("text", { class: "b-count b-sub", x: x - w / 2 + 12, y: y + 14 }, g);
  }
  const crash = svg("g", { class: "crash", visibility: "hidden" }, g);
  svg("circle", { cx: x + w / 2 - 2, cy: y - G.bh / 2 + 2, r: 10 }, crash);
  svg("text", { x: x + w / 2 - 2, y: y - G.bh / 2 + 6, "text-anchor": "middle" }, crash);
  g.addEventListener("click", (ev) => { ev.stopPropagation(); select("broker", name); });
  g.addEventListener("keydown", (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); select("broker", name); } });
}

function chipFor(d) {
  const role = d.agent && d.agent.role;
  if (d.busy) return ["plain", d.busy.verb.toLowerCase()];
  if (d.power === "absent") return ["plain", "no containers"];
  if (d.power === "off") return ["plain", "switched off"];
  if (d.power === "cut") return ["fault", "cut off"];
  if (d.power === "partial") return ["fault", "partly running"];
  if (!d.agent) return ["plain", "starting"];
  return {
    leader: ["leader", "Leader"], "leader?": ["fault", "Leader, no majority"], replica: ["", "Replica"],
    participant: ["plain", "member"], joining: ["plain", "joining"], unfounded: ["plain", "not in a swarm"],
    left: ["plain", "left the swarm"],
  }[role] || ["plain", role];
}

function renderNodes() {
  const snap = S.snap;
  const sel = selectedBrokers();
  const totals = Object.values(snap.brokers).map((b) => b.counts.swarm + b.counts.device + b.counts.local);
  const scale = Math.max(1, ...totals);
  S.cols.forEach((id, i) => {
    const d = device(id);
    const g = $(`#bands g[data-dev="${d.id}"]`);
    const band = g.querySelector(".band");
    const power = d.power === "on" && !d.busy ? "" : d.power === "cut" ? "cut" : d.power === "absent" ? "absent" : d.power === "on" ? "" : "off";
    setAttrs(band, { class: ["band", power, S.sel && S.sel.kind === "device" && S.sel.id === d.id ? "sel" : ""].filter(Boolean).join(" ") });
    const [cls, text] = chipFor(d);
    setAttrs(band, { "aria-label": `Device ${d.id}, ${text}` });
    setText(g.querySelector(".dev-busy"), d.busy ? `${d.busy.step || d.busy.verb}…` : "");
    const chip = g.querySelector(".chip");
    setAttrs(chip, { class: `chip ${cls}` });
    const t = chip.querySelector("text");
    setText(t, text);
    const w = (t.getComputedTextLength ? t.getComputedTextLength() : text.length * 7) + 16;
    setAttrs(chip.querySelector("rect"), { x: S.L.compact ? colX(i) - w / 2 : colX(i) + S.L.bandW / 2 - 10 - w, width: w });
  });
  for (const b of Object.values(snap.brokers)) {
    const g = $(`#nodes g[data-broker="${b.name}"]`);
    if (!g) continue;
    const total = b.counts.swarm + b.counts.device + b.counts.local;
    const down = !b.reachable;
    setAttrs(g, { class: ["box", down ? "down" : "", sel && sel.has(b.name) ? "sel" : ""].filter(Boolean).join(" ") });
    if (b.name === "laptop-broker") {
      const n = b.regs.filter((r) => !r.retiring).length;
      setText(g.querySelector(".b-count:not(.b-sub)"), down ? "not answering" : "holds nothing");
      setText(g.querySelector(".b-sub"), down ? "" : `reads ${plural(n, "DDM")} through registrations`);
    } else {
      const absent = b.container == null && snap.docker.ok;
      const compact = S.L.compact;
      setText(g.querySelector(".b-count"), absent ? "" : down ? (compact ? "–" : "not answering") : compact ? String(total) : plural(total, "record"));
      const pad = G.bw < 120 ? 8 : 12, x0 = colX(slot(b.device)) - G.bw / 2 + pad, width = G.bw - 2 * pad;
      let x = x0;
      for (const c of ["swarm", "device", "local"]) {
        const w = down ? 0 : (b.counts[c] / scale) * width;
        setAttrs(g.querySelector(`.seg-${c}`), { x: x.toFixed(1), width: w.toFixed(1) });
        x += w;
      }
    }
    const restarts = (b.container && b.container.restarts) || 0;
    const crash = g.querySelector(".crash");
    setAttrs(crash, { visibility: restarts ? "visible" : "hidden" });
    setText(crash.querySelector("text"), String(restarts));
    setAttrs(g, { "aria-label": `Broker ${b.name}, ${down ? "not answering" : plural(total, "record")}${restarts ? `, restarted ${restarts} times after a crash` : ""}` });
  }
}

// ------------------------------------------------------------------------------------- map: edges

function renderEdges() {
  const root = $("#edges");
  if (!root._groups) {
    root._groups = { reg: svg("g", {}, root), copy: svg("g", {}, root), hit: svg("g", {}, root) };
  }
  const groups = root._groups;
  const selEdge = S.sel && S.sel.kind === "edge" ? S.sel.id : null;
  const sel = selEdge ? null : selectedBrokers();
  const known = (b) => b === "laptop-broker" || slot(devOf(b)) >= 0;
  const model = S.model.filter((e) => known(e.from) && known(e.to));
  const seen = new Set();
  for (const e of model) {
    seen.add(e.key);
    let r = S.edges.get(e.key);
    if (!r) {
      r = { path: svg("path", {}, e.kind === "copy" ? groups.copy : groups.reg), hit: svg("path", { class: "hit" }, groups.hit) };
      r.hit.addEventListener("mousemove", (ev) => showTip(ev, r.model));
      r.hit.addEventListener("mouseleave", hideTip);
      r.hit.addEventListener("click", (ev) => { ev.stopPropagation(); hideTip(); selectEdge(r.model.key); });
      S.edges.set(e.key, r);
    }
    r.model = e;
    const d = edgePath(e);
    const state = edgeState(e);
    const touches = selEdge ? e.key === selEdge : sel && (sel.has(e.from) || sel.has(e.to));
    const hidden = !S.layers[layerOf(e)] || (S.L.thin && e.cls === "mesh" && !touches);
    const focus = selEdge ? (touches ? "hl sel" : "dim") : sel ? (touches ? "hl" : "dim") : "";
    const mk = markerFor(e, state);
    setAttrs(r.path, { d, class: ["edge", e.kind, e.cls, state, focus, hidden ? "hidden" : ""].filter(Boolean).join(" "),
                       "marker-end": mk.end, "marker-start": mk.start });
    setAttrs(r.hit, { d, class: hidden ? "hit hidden" : "hit" });
    if (selEdge && touches && r.path.nextSibling) r.path.parentNode.appendChild(r.path);   // drawn on top
  }
  for (const [k, r] of S.edges) {
    if (!seen.has(k)) { r.path.remove(); r.hit.remove(); S.edges.delete(k); }
  }
  const note = $("#legend-note");
  note.hidden = !S.L.thin;
  note.textContent = `With ${S.cols.length} devices the ${S.cols.length * (S.cols.length - 1)} read paths between DDMs are drawn only for the selected device.`;
}

function describeEdge(e) {
  const parts = [];
  const T = S.snap.types;
  if (e.ghost) {
    const o = e.objs[0];
    parts.push(`<b>Planned, not created yet</b>`, `${esc(o.src)} → ${esc(o.dst)}, held by ${esc(o.holder)}`,
               `<span class="muted">The Leader's reconciler creates it on its next pass.</span>`);
    return parts.join("<br>");
  }
  if (e.kind === "copy") {
    const o = e.objs[0];
    parts.push(`<b>Copy of ${e.cls} records</b>: ${esc(o.src)} → ${esc(o.dst)}`);
    parts.push(esc(o.types.join(", ")));
    if (o.q) parts.push(`Only records issued by ${esc(o.q.replace(/^issuedBy==%22(.*)%22$/, "$1"))} (echo suppression)`);
    parts.push(`Notifications sent ${o.sent}, failed ${o.failed}, last ${ago(o.last)}`);
    if (o.status === "failed") parts.push(`<b>Failing</b> since ${ago(o.lastFailure)}: the target does not answer`);
  } else {
    const what = e.cls === "laptop" ? "swarm and device records" : e.cls === "local" ? "swarm records" : "device records";
    parts.push(`<b>Read path</b> (registration for ${what})`);
    for (const o of e.objs) parts.push(`${esc(o.src)} reads ${esc(o.dst)}${o.retiring ? " (retiring)" : ""}`);
    if (e.cls === "local") parts.push(`<span class="muted">The NDS holds no swarm records: it reads them from its own DDM.</span>`);
    if (e.cls === "mesh") parts.push(`<span class="muted">Read-only, local data only: no cascading, no forwarded writes.</span>`);
    void T;
  }
  const o = e.objs[0];
  if (e.objs.every((x) => x.retiring)) {
    parts.push(`<b>Retiring</b>: neutralised ${o.retiredFor ?? "?"} s ago, deleted after ${S.snap.timing.retireGraceS} s (finding F-N)`);
  }
  if (e.objs.some((x) => x.stale)) parts.push(`<span class="muted">Last known state: ${esc(o.holder)} does not answer.</span>`);
  parts.push(`<span class="muted">Click to open it as the broker returns it.</span>`);
  return parts.join("<br>");
}

function showTip(ev, e) {
  const tip = $("#tip"), area = $(".map-area").getBoundingClientRect();
  tip.innerHTML = describeEdge(e);
  tip.hidden = false;
  const x = ev.clientX - area.left + 14, y = ev.clientY - area.top + 14;
  tip.style.left = `${Math.min(x, area.width - tip.offsetWidth - 8)}px`;
  tip.style.top = `${Math.min(y, area.height - tip.offsetHeight - 8)}px`;
}
function hideTip() { $("#tip").hidden = true; }

// A click on a line opens the subscription or registration behind it. Devices stay selectable through
// their name and chip under the NDS, where no line runs.
function selectEdge(key) {
  if (!S.byKey.has(key)) key = edgeKeyOf(key);   // a mesh registration's id -> the edge it shares with its reverse
  if (S.sel && S.sel.kind === "edge" && S.sel.id === key) { S.sel = S.back = null; return render(); }
  if (!S.sel || S.sel.kind !== "edge") S.back = S.sel;   // from one edge to another: keep the way back
  S.sel = { kind: "edge", id: key };
  render();
}

// ------------------------------------------------------------------------------------- particles

function launch(path, cls, { reverse = false, delay = 0, dur = 900, done = null } = {}) {
  if (S.reduced) {
    path.classList.add("flash");
    setTimeout(() => { path.classList.remove("flash"); if (done) done(); }, 350);
    return;
  }
  if (S.particles.length > 260) return;
  S.particles.push({ path, len: path.getTotalLength(), cls, reverse, t0: performance.now() + delay, dur, el: null, done });
  if (!S.raf) S.raf = requestAnimationFrame(tick);
}

function tick(now) {
  const layer = $("#particles"), finished = [];
  S.particles = S.particles.filter((p) => {
    const t = (now - p.t0) / p.dur;
    if (t < 0) return true;
    if (t >= 1 || !p.path.isConnected || p.path.classList.contains("hidden")) {
      if (p.el) p.el.remove();
      if (p.done && p.path.isConnected) finished.push(p.done);
      return false;
    }
    if (!p.el) p.el = svg("circle", { r: p.cls === "p-read" ? 5 : 4, class: p.cls }, layer);
    const k = t < 0.5 ? 2 * t * t : 1 - Math.pow(-2 * t + 2, 2) / 2;
    const pt = p.path.getPointAtLength(p.len * (p.reverse ? 1 - k : k));
    p.el.setAttribute("cx", pt.x.toFixed(1));
    p.el.setAttribute("cy", pt.y.toFixed(1));
    return true;
  });
  finished.forEach((f) => f());
  S.raf = S.particles.length ? requestAnimationFrame(tick) : null;
}

function animateCopies(first) {
  for (const b of Object.values(S.snap.brokers)) {
    if (!b.reachable) continue;
    for (const s of b.subs) {
      const prev = S.sent.get(s.id);
      S.sent.set(s.id, s.sent);
      if (first || prev === undefined || !s.active) continue;
      const r = S.edges.get(s.id);
      const delta = s.sent - prev;
      if (!r || delta <= 0 || r.path.classList.contains("hidden")) continue;
      for (let k = 0; k < Math.min(delta, 3); k++) launch(r.path, `p-${s.kind}`, { delay: k * 240, dur: 650 + r.path.getTotalLength() * 0.9 });
    }
  }
}

function animateReads(result) {
  for (const src of result.sources) {
    const p = parseId(src.id);
    const key = p.cls === "mesh" ? meshKey(p.src, p.dst).key : src.id;
    const r = S.edges.get(key);
    if (!r || r.path.classList.contains("hidden")) continue;
    const out = r.model.from !== result.broker;
    launch(r.path, "p-read", { reverse: out, dur: 520, done: () => launch(r.path, "p-read", { reverse: !out, dur: 520 }) });
  }
}

// ------------------------------------------------------------------------------------- header

function renderHeader() {
  const snap = S.snap, sw = snap.swarm;
  $("#image").textContent = snap.image;
  let regs = 0, subs = 0, retiring = 0, unknownR = 0, unknownS = 0;
  for (const b of Object.values(snap.brokers)) {
    const r = b.regs.filter((o) => !o.retiring).length, s = b.subs.filter((o) => !o.retiring).length;
    if (!b.reachable) { unknownR += r; unknownS += s; continue; }   // last known state of a broker that does not answer
    regs += r;
    subs += s;
    retiring += [...b.regs, ...b.subs].filter((o) => o.retiring).length;
  }
  const crashes = Object.entries(snap.containers || {}).filter(([svc]) => svc !== "findings-broker")
    .reduce((n, [, c]) => n + (c.restarts || 0), 0);
  const stat = (dt, dd, extra = "", cls = "", objs = "") => `<div class="${cls}${objs ? " link" : ""}"${objs
    ? ` data-objs="${objs}" role="button" tabindex="0" title="List them in the Subscriptions &amp; registrations tab"` : ""}><dt>${dt}</dt><dd>${dd}${extra ? `<small>${extra}</small>` : ""}</dd></div>`;
  const plan = snap.plan;
  const html = sw.era === 0
    ? stat("Swarm", "not founded yet") + stat("Registrations", regs, "", "", "reg") + stat("Copy subscriptions", subs, "", "", "sub")
    : stat("Era", sw.era)
      + stat("Leader", esc(sw.leader || "none"), sw.acting ? "" : "not acting", sw.acting ? "" : "bad")
      + stat("Replica", esc(sw.replica || "none"))
      + stat("Members", sw.members.length, sw.members.length <= 5 ? esc(sw.members.join(" ")) : "")
      + stat("Game round", sw.round ?? "–")
      + stat("Registrations", regs, (plan ? `of ${plan.registrations}` : "") + (unknownR ? `, ${unknownR} not answering` : ""),
             plan && regs + unknownR !== plan.registrations ? "bad" : "", "reg")
      + stat("Copy subscriptions", subs, (plan ? `of ${plan.subscriptions}` : "") + (unknownS ? `, ${unknownS} not answering` : "")
             + (retiring ? `, ${retiring} retiring` : ""), plan && subs + unknownS !== plan.subscriptions ? "bad" : "", "sub");
  patch($("#stats"), html + stat("Crashes", crashes || "none", "", crashes ? "bad" : ""));

  const running = (d) => d.power === "on" && d.agent;
  const found = $("#btn-found");
  found.hidden = sw.era !== 0;
  found.disabled = !snap.devices.some(running);
  $("#btn-deploy").hidden = sw.era === 0;
  $("#btn-deploy").disabled = !sw.acting;
  const taken = new Set(snap.devices.filter((d) => d.power !== "absent" || d.busy).map((d) => d.id));
  let next = 1;
  while (taken.has(`dev${next}`)) next++;
  const addTitle = $("#bands .add-col title");
  if (addTitle) {
    setText(addTitle, S.addFull ? `${snap.maxDevices} devices exist: the limit, set by MAX_DEVICES. Remove one to add another.`
      : `Creates dev${next} (the lowest free number) and switches it on: its NDR joins the swarm through the Leader.`);
  }
  $("#btn-scenario").disabled = S.job.running || !snap.docker.ok;
  for (const id of ["btn-verify", "btn-probe", "btn-findings"]) $("#" + id).disabled = S.job.running;
  $("#btn-stop").hidden = !S.job.running;
  const notice = $("#notice");
  notice.hidden = snap.docker.ok;
  if (!snap.docker.ok) notice.textContent = snap.docker.error;
}

// ------------------------------------------------------------------------------------- inspector

function select(kind, id) {
  S.sel = S.sel && S.sel.kind === kind && S.sel.id === id ? null : { kind, id };
  S.back = null;
  render();
}

function renderInspector() {
  const root = $("#inspector");
  const edge = S.sel && S.sel.kind === "edge" ? S.byKey.get(S.sel.id) || null : null;
  const key = !S.sel ? "overview"
    : S.sel.kind === "edge" ? `edge:${S.sel.id}:${edge ? edge.objs.map((o) => o.id).join(",") : "-"}` : `${S.sel.kind}:${S.sel.id}`;
  if (key !== S.inspectorKey) {
    S.inspectorKey = key;
    S.query = null;
    if (S.sel && S.sel.kind === "edge") S.payloads.clear();
    root.innerHTML = !S.sel ? `<div id="i-live"></div>`
      : S.sel.kind === "device" ? `<div id="i-head"></div><div class="buttons" id="i-actions"></div><div id="i-live"></div>`
      : S.sel.kind === "edge" ? `<div id="e-head"></div>${(edge ? edge.objs : []).map(() =>
          `<section class="eobj"><div class="e-facts"></div><div class="e-payload"></div></section>`).join("")}<div id="e-foot"></div>`
      : `<div id="i-live"></div>${queryForm(S.sel.id)}<div id="i-objs"></div>`;
    root.scrollTop = 0;
  }
  if (!S.sel) return patch($("#i-live"), overviewHtml());
  if (S.sel.kind === "device") {
    const d = device(S.sel.id);
    patch($("#i-head"), deviceHead(d));
    patch($("#i-actions"), deviceActions(d));
    patch($("#i-live"), deviceLive(d));
  } else if (S.sel.kind === "edge") {
    patch($("#e-head"), edgeHead(edge));
    if (!edge) return;
    root.querySelectorAll(".eobj").forEach((sec, i) => {
      const o = edge.objs[i];
      patch(sec.querySelector(".e-facts"), objFacts(edge, o));
      const pl = sec.querySelector(".e-payload");
      if (!selecting(pl)) patch(pl, o.planned ? "" : objPayload(o));
    });
    patch($("#e-foot"), edgeFoot(edge));
    refreshPayloads(edge);
  } else {
    const b = S.snap.brokers[S.sel.id];
    patch($("#i-live"), brokerLive(b));
    patch($("#i-objs"), brokerObjects(b));
    if (S.pendingQuery && S.pendingQuery.broker === S.sel.id) {
      const form = $("#qform");
      form.querySelector("[name=type]").value = S.pendingQuery.type;
      S.pendingQuery = null;
      runQuery(form);
    }
  }
}

// ------------------------------------------------------------------------------------- inspector: one subscription or registration

const recordsOf = (e) => (e.kind === "copy" ? e.cls : e.cls === "laptop" ? "both" : e.cls === "local" ? "swarm" : "device");
const originOf = (q) => (q || "").replace(/^issuedBy==%22(.*)%22$/, "$1");

function recordsTag(cls) {
  return cls === "both" ? `<span class="tag swarm">swarm</span><span class="tag device">device</span>`
    : `<span class="tag ${cls}">${cls} records</span>`;
}

// The line the map draws for an object: solid for a copy, dashed for a registration, in the records' colour.
function swatch(e) {
  const colour = e.kind === "copy" ? e.cls : e.cls === "laptop" ? "laptop" : e.cls === "local" ? "swarm" : "device";
  return `<svg class="swatch" width="24" height="8" aria-hidden="true"><line x1="1" y1="4" x2="23" y2="4" class="sw-line ${e.kind} ${colour}"/></svg>`;
}

function edgeHead(e) {
  const back = S.back ? `<button type="button" class="link back" data-back="1">← ${esc(S.back.id)}</button>` : "";
  if (!e) {
    return `${back}<h2>Gone</h2><p class="lede">This object no longer exists: the reconciler deleted it, or the broker that held it is gone.</p>`;
  }
  const o = e.objs[0], sw = S.snap.swarm, isSub = e.kind === "copy";
  const title = (e.ghost ? "Planned " : "") + (isSub ? "copy subscription" : e.objs.length > 1 ? "two registrations" : "registration");
  const role = isSub ? `push · ${e.cls} records` : `pull · read-only · ${recordsOf(e) === "both" ? "swarm and device" : recordsOf(e)} records`;
  let lede;
  if (isSub && e.cls === "swarm") {
    lede = `It lives on ${esc(o.src)}, the Leader's DDM, where swarm records are written. Each time one of them changes, ${esc(o.src)} sends it to ${esc(o.dst)}, which stores it: ${esc(devOf(o.dst))}'s blocks read the swarm state locally, and keep it if the Leader is lost.`;
  } else if (isSub) {
    const holder = devOf(o.dst);
    const why = holder === sw.leader ? `${esc(holder)} is the Leader, which works on every member's device records`
      : holder === sw.replica ? `${esc(holder)} is the Replica, which keeps a second copy, ready for a takeover`
      : `${esc(holder)} is neither Leader nor Replica now, so the reconciler retires this copy`;
    lede = `It lives on ${esc(o.src)}, where ${esc(devOf(o.src))} writes its own records. Each time one of them changes, ${esc(o.src)} sends it to ${esc(o.dst)}, which stores it: ${why}.`;
  } else if (e.cls === "mesh") {
    lede = `Read paths between two DDMs${e.objs.length > 1 ? ", one in each direction" : ""}. When a DDM is queried for device records, it also asks the other one, at that moment, and merges the answer into its own. Nothing is copied or stored, and updates are never forwarded.`;
  } else if (e.cls === "local") {
    lede = `It lives on ${esc(o.src)}. An NDS holds no swarm records: when it is queried for them, it asks its own DDM, ${esc(o.dst)}, at that moment and returns the answer. Nothing is copied or stored.`;
  } else {
    lede = `It lives on the laptop broker, which holds nothing. When the laptop broker is queried, it asks ${esc(o.dst)}, and the DDM of every other member, at that moment and merges the answers. Nothing is copied or stored.`;
  }
  if (e.ghost) lede = `In the plan for the current membership, but not on ${esc(o.holder)} yet: the Leader's reconciler creates it on its next pass. ` + lede;
  return `${back}<div class="head"><h2>${swatch(e)} ${title[0].toUpperCase() + title.slice(1)}</h2></div>
    <p class="role-line">${esc(role)}</p><p class="lede">${lede}</p>`;
}

function objFacts(e, o) {
  const isSub = e.kind === "copy", kv = (k, v) => `<dt>${k}</dt><dd>${v}</dd>`;
  const tryType = e.cls === "local" ? "SwarmContext" : "Device";
  let h = e.objs.length > 1 ? `<h3>${esc(o.src)} reads ${esc(o.dst)}</h3>` : "";
  h += `<dl class="kv">`
    + kv("Lives on", esc(o.holder))
    + kv(isSub ? "Sends to" : "Reads from", esc(o.dst))
    + kv("Records", recordsTag(recordsOf(e)) + (o.types.length ? `<br><span class="muted small">${esc(o.types.join(", "))}</span>` : ""))
    + (o.q ? kv("Filter", `issued by ${esc(originOf(o.q))}`) : "")
    + kv("Data moves", isSub ? "each time a matching record changes" : `each time ${esc(o.src)} is queried for these types`)
    + kv("Stored", isSub ? `on ${esc(o.dst)}, as a copy` : "nowhere: merged into that answer")
    + (isSub && !o.planned ? kv("Counters", `<span data-sent="${esc(o.id)}"></span>`) : "")
    + (o.retiring ? kv("State", `<span class="warn">retiring: switched off ${o.retiredFor ?? "?"} s ago, deleted after ${S.snap.timing.retireGraceS} s (F-N)</span>`) : "")
    + (o.stale ? kv("State", `<span class="warn">last known: ${esc(o.holder)} does not answer</span>`) : "")
    + `</dl>`;
  if (!isSub && !o.planned && !o.retiring) {
    h += `<div class="buttons"><button type="button" data-try="${esc(o.src)}|${tryType}" title="A federated query on ${esc(o.src)}: the map animates every read path it uses">Query ${esc(o.src)} for ${tryType}</button></div>`;
  }
  return h;
}

function requestLine(res) {
  return `<div class="req"><code>${esc(res.request.method)} ${esc(res.request.url)}</code>${res.curl
    ? `<button type="button" data-copy="${esc(res.curl)}" title="${esc(res.curl)}">Copy as curl</button>`
    : `<span class="muted small">${esc(res.broker)} has no host port: reachable inside the demo network only.</span>`}</div>`;
}

function explainToggle() {
  return `<label class="check small"><input type="checkbox" data-explain${S.explain ? " checked" : ""}> Explain the fields</label>`;
}

function objPayload(o) {
  const p = S.payloads.get(o.id);
  let h = `<div class="pl-head"><h3>As ${esc(o.holder)} returns it</h3>${explainToggle()}</div>`;
  if (!p || (!p.res && !p.err)) return h + `<p class="muted">Fetching…</p>`;
  if (p.err) return h + `<p class="warn">${esc(p.err)}</p>`;
  const r = p.res;
  h += requestLine(r);
  if (r.status === 404) return h + `<p class="warn">Not found on ${esc(o.holder)}: it has just been deleted.</p>`;
  if (r.error) h += `<p class="warn">${esc(r.error)}${o.stale ? ". The facts above are the last known state." : ""}</p>`;
  if (r.body && typeof r.body === "object") h += annotatedJson(r.body, notesFor(r.body));
  else if (r.body) h += `<pre class="raw">${esc(r.body)}</pre>`;
  return h + `<p class="muted small">Fetched ${clock(p.at / 1000)} in ${r.ms ?? "?"} ms; refreshed every 3 s while selected.</p>`;
}

function edgeFoot(e) {
  if (e.kind === "copy") {
    return `<p class="compare"><b>Compared with a registration:</b> a registration moves nothing until someone queries, and keeps nothing. This subscription pushes every change as it happens, and the copy stays on ${esc(e.objs[0].dst)} even if ${esc(devOf(e.objs[0].src))} goes away.</p>`;
  }
  return `<p class="compare"><b>Compared with a copy subscription:</b> a copy subscription pushes every change and the target keeps it. A registration moves data only when someone queries, and only for that query: if the source is down, its part of the answer is missing (and the query waits up to 5 s for it, F-B).</p>`;
}

// Is the reader selecting text inside this element? Then it is not re-rendered under their cursor.
function selecting(el) {
  const s = getSelection();
  return !!(s && !s.isCollapsed && el && el.contains(s.anchorNode));
}

function refreshPayloads(e, force = false) {
  if (e.ghost) return;
  for (const o of e.objs) {
    let p = S.payloads.get(o.id);
    if (!p) S.payloads.set(o.id, (p = {}));
    if (p.busy || (!force && p.at && Date.now() - p.at < 3000)) continue;
    p.busy = true;
    api("GET", `/api/object?${new URLSearchParams({ broker: o.holder, id: o.id })}`)
      .then((res) => { p.res = res; p.err = null; })
      .catch((err) => { p.err = err.message; })
      .finally(() => { p.busy = false; p.at = Date.now(); if (S.sel && S.sel.kind === "edge") renderInspector(); });
  }
}

// What each field of a payload does, as notes shown under it. Paths are dotted; array items share their array's path.
function notesFor(obj) {
  const id = obj.id || "", N = [];
  const add = (paths, text) => N.push({ paths: [].concat(paths), text });
  const grace = S.snap.timing.retireGraceS;
  const retired = (obj.description || "").startsWith("RETIRED");
  const retiredNote = () => add("description", `Retirement mark: the time it was switched off. The reconciler deletes it ${grace} s later, once any request still using it has timed out (finding F-N).`);
  const p = parseId(id);
  if (p && p.kind === "copy") {
    const src = esc(p.src), dst = esc(p.dst);
    if (retired) retiredNote();
    add("entities", `What is copied: every record of these types that ${src} holds. There is no attribute list, so whole records travel, attributes added later included.`);
    add("q", `Only records issued by ${esc(originOf(obj.q))}. A copy that reached this DDM from an earlier Leader is not sent on, so copies cannot bounce between DDMs (echo suppression). The quotes must be written <code>%22</code> (F-I).`);
    if (obj.isActive === false) add("isActive", `Switched off: phase 1 of its retirement. Nothing is sent through it any more.`);
    add("notification.endpoint.uri", `<b>The push.</b> Each time a matching record changes on ${src}, ${src} POSTs it to this address. <code>/ngsi-ld/ex/v1/notify</code> is an Orion-LD extension that stores what it receives, so ${dst} keeps a copy of its own.`);
    add(["notification.timesSent", "notification.lastNotification", "notification.lastSuccess"],
        `Notifications sent so far. They go out when records change, whether anyone reads the copy or not.`);
    if (obj.notification && obj.notification.status === "failed") {
      add(["notification.status", "notification.lastFailure", "notification.timesFailed"],
          `The last notification did not reach ${dst}: its copy misses that change until the record changes again.`);
    }
  } else if (p && p.kind === "reg") {
    const src = esc(p.src), dst = esc(p.dst);
    const placeholder = JSON.stringify(obj.information || []).includes("RetiredRegistration");
    if (retired) retiredNote();
    add("information", placeholder
      ? `Neutralised: its types were replaced by a placeholder type nothing asks for, so no query uses it any more. Phase 1 of its retirement (finding F-N).`
      : `What is forwarded: queries on ${src} for these types.`);
    add("endpoint", `<b>The pull.</b> When ${src} is queried for these types, it sends the same query to this address, at that moment, and merges the answer into its own. Nothing is stored on ${src}.`);
    add("mode", `<i>inclusive</i>: ${dst}'s answer is added to what ${src} holds itself, not substituted for it.`);
    add("operations", `<b>Read-only.</b> Only retrieve operations (get an entity, query) are forwarded. An update sent to ${src} for a record that only ${dst} holds is not passed on: it fails with 404 (<code>swarmctl verify</code> checks this).`);
    add("hostAlias", `${dst}'s broker id (<code>-brokerId</code>). Forwarded requests carry a <code>Via</code> header with the ids of the brokers they passed, which is how Orion-LD detects loops.`);
    add("management.localOnly", `${dst} answers from its own data only and does not forward the query along its own registrations: one hop, no cascading.`);
    add(["management.timeout", "management.cooldown"], `Meant to give up on a source that does not answer. Orion-LD 1.12.0 accepts them but does not apply them: a source that hangs holds every federated read for 5 s (finding F-B).`);
  } else if (id.startsWith(BLOCK_PREFIX)) {
    const [dev, block] = id.slice(BLOCK_PREFIX.length).split(":");
    add("id", `<b>Not part of the federation.</b> The ${esc((block || "").toUpperCase())} of ${esc(dev)}, one of the device's blocks, subscribes to its own broker to be told about new records.`);
    add("notification.endpoint.uri", `The endpoint is the device's agent (the mock blocks), not a broker: nothing is stored, the block reacts to the notification.`);
  } else {
    add("id", `Not created by this demo's federation code or blocks.`);
  }
  return N;
}

// Pretty-printed JSON whose noted fields are tinted, each note right under its field (or under the last of its fields).
// Short objects and arrays stay on one line unless a note points inside them, so the payload fits the inspector.
const INLINE_WIDTH = 46;

function annotatedJson(value, notes) {
  const lines = [], span = new Map();
  const noted = notes.flatMap((n) => n.paths);
  const tok = (v) => `<span class="j-${v === null ? "z" : typeof v === "number" ? "n" : typeof v === "boolean" ? "b" : "s"}">${esc(JSON.stringify(v))}</span>`;
  const keyHtml = (k) => `<span class="j-k">${esc(JSON.stringify(k))}</span>`;
  const flat = (v) => (v === null || typeof v !== "object" ? JSON.stringify(v)
    : Array.isArray(v) ? `[${v.map(flat).join(", ")}]` : `{ ${Object.entries(v).map(([k, x]) => `${JSON.stringify(k)}: ${flat(x)}`).join(", ")} }`);
  const inline = (v) => (v === null || typeof v !== "object" ? tok(v)
    : Array.isArray(v) ? `[${v.map(inline).join(", ")}]` : `{ ${Object.entries(v).map(([k, x]) => `${keyHtml(k)}: ${inline(x)}`).join(", ")} }`);
  const walk = (v, path, depth, label, comma) => {
    const pad = "  ".repeat(depth), first = lines.length;
    const lead = pad + (label === null ? "" : `${keyHtml(label)}: `);
    const isObj = v !== null && typeof v === "object";
    const entries = !isObj ? [] : Array.isArray(v) ? v.map((x) => [null, x]) : Object.entries(v);
    const width = pad.length + (label === null ? 0 : JSON.stringify(label).length + 2) + flat(v).length + comma.length;
    if (entries.length && depth > 0 && width <= INLINE_WIDTH && !noted.some((p) => p.startsWith(path + "."))) {
      lines.push(lead + inline(v) + comma);
    } else if (entries.length) {
      const [open, close] = Array.isArray(v) ? ["[", "]"] : ["{", "}"];
      lines.push(lead + open);
      entries.forEach(([k, x], i) => walk(x, k === null ? path : path ? `${path}.${k}` : k, depth + 1, k, i < entries.length - 1 ? "," : ""));
      lines.push(pad + close + comma);
    } else {
      lines.push(lead + (isObj ? (Array.isArray(v) ? "[]" : "{}") : tok(v)) + comma);
    }
    if (label !== null) span.set(path, [first, lines.length - 1]);
  };
  walk(value, "", 0, null, "");
  const hl = lines.map(() => false), after = new Map();
  for (const n of notes) {
    const ranges = n.paths.map((p) => span.get(p)).filter(Boolean);
    if (!ranges.length) continue;
    for (const [a, b] of ranges) for (let i = a; i <= b; i++) hl[i] = true;
    const at = Math.max(...ranges.map((r) => r[1]));
    after.set(at, [...(after.get(at) || []), n.text]);
  }
  return `<pre class="ajson">${lines.map((l, i) => `<span class="jl${hl[i] ? " hl" : ""}">${l}</span>`
    + (after.get(i) || []).map((t) => `<span class="jnote">${t}</span>`).join("")).join("")}</pre>`;
}

function overviewHtml() {
  return `
  <h2>Reading the map</h2>
  <p class="lede">Each column is a Full device with its two Orion-LD brokers. The NDS holds the device's own records; the DDM holds the copies the swarm needs locally.</p>
  <ul class="rows">
    <li><span><b>Solid lines are copies.</b> A subscription on the source broker notifies the target, which stores the records. A dot is one notification, as it happens.</span></li>
    <li><span><b>Dashed lines are read paths.</b> Context source registrations: a query on a broker is forwarded along them and the answers are merged.</span></li>
    <li><span><b>Amber</b> is swarm records, written by the Leader. <b>Blue</b> is device records, written by each device about itself. The bar in each broker shows what it holds.</span></li>
    <li><span><b>Click a line</b> to open the subscription or registration behind it, as the broker returns it, with its fields explained. The <i>Subscriptions &amp; registrations</i> tab below lists them all.</span></li>
  </ul>
  <h3>Things to try</h3>
  <ul class="rows">
    <li><span>Click a dashed line, then a solid one: <i>endpoint</i> and <i>operations</i> make a registration a read path, <i>notification.endpoint</i> makes a subscription a copy.</span></li>
    <li><span>Select the laptop broker and query <i>Device</i>: the answer is assembled from the DDM of every member.</span></li>
    <li><span>Cut off a member: the Leader evicts it after ${S.snap.timing.evictAfterS} s and the reconciler retires every path to it.</span></li>
    <li><span>Cut off the Leader, or select it and press <i>Step down</i>: the members elect a new Leader and every copy is re-pointed.</span></li>
    <li><span>Add devices (up to ${S.snap.maxDevices}) or remove any of them: registrations follow n + n(n−1) + n, copy subscriptions (n−1) + 2n.</span></li>
    <li><span><i>Run scenario</i> plays a failure or a change end to end, measures it and checks that the federation holds.</span></li>
  </ul>
  <p class="muted">Select a device or a broker for details and controls. Esc clears the selection.</p>`;
}

function deviceHead(d) {
  const [, chip] = chipFor(d);
  return `<div class="head"><h2>${esc(d.id)}</h2><span class="role">${esc(chip)}</span></div>`;
}

function deviceActions(d) {
  const dockerOk = S.snap.docker.ok, sw = S.snap.swarm, busy = !!d.busy;
  const off = !dockerOk || busy ? "disabled" : "";
  const btn = (action, label, cls = "") => `<button type="button" class="${cls}" data-act="${action}" data-dev="${esc(d.id)}" ${off}>${label}</button>`;
  const out = [];
  if (d.power === "on") out.push(btn("off", "Switch off"), btn("cut", "Cut off", "danger"));
  else if (d.power === "cut") out.push(btn("restore", "Restore", "primary"), btn("off", "Switch off"));
  else if (d.power === "partial") out.push(btn("on", "Switch on", "primary"), btn("off", "Switch off"));
  else if (d.power !== "unknown") out.push(btn("on", d.power === "absent" ? "Create and switch on" : "Switch on", "primary"));
  if (sw.era === 0 && d.power === "on" && d.agent) {
    out.push(`<button type="button" data-found="${esc(d.id)}" ${S.job.running ? "disabled" : ""}>Found the swarm here</button>`);
  }
  if (sw.acting && d.member && d.id !== sw.leader && d.power === "on") {
    out.push(`<button type="button" data-elect="${esc(d.id)}" ${S.job.running ? "disabled" : ""}>Make leader</button>`);
  }
  if (sw.acting && d.id === sw.leader && d.power === "on") {
    out.push(`<button type="button" data-resign="1" title="The Leader gives up the lock without naming a successor; the members elect a new one" ${S.job.running ? "disabled" : ""}>Step down</button>`);
  }
  if (d.power !== "absent" && d.power !== "unknown") {
    out.push(`<button type="button" class="danger" data-remove="${esc(d.id)}" ${off} title="Leaves the swarm on purpose, then its containers and data are deleted">Remove</button>`);
  }
  if (!dockerOk) out.push(`<p class="muted">${esc(S.snap.docker.error)}</p>`);
  return out.join("");
}

function deviceLive(d) {
  const a = d.agent, sw = S.snap.swarm;
  const powerText = {
    on: "Switched on.", off: "Switched off: its containers are stopped.", absent: "No containers: switching it on creates them.",
    cut: "Cut off: its containers are frozen. Peers can still connect but get no answer, as with a network failure.",
    partial: "Partly running: some of its containers are stopped.", unknown: "Container state unknown (no Docker access).",
  }[d.power];
  let h = `<p class="lede">${powerText}${d.member ? " Member of the swarm." : ""}</p>`;
  if (a) {
    h += `<h3>Lock, as ${esc(d.id)} sees it</h3><dl class="kv">
      <dt>Era</dt><dd>${a.era}</dd>
      <dt>Leader</dt><dd>${esc(a.leader || "none")}</dd>
      <dt>Replica</dt><dd>${esc(a.replica || "none")}</dd>
      <dt>Members</dt><dd>${esc(list(a.members))}</dd>
      ${a.role !== "leader" && a.heardLeaderAgoS != null ? `<dt>Leader last heard</dt><dd>${a.heardLeaderAgoS} s ago</dd>` : ""}
      <dt>Game round</dt><dd>${a.round ?? "–"}</dd>
      ${a.lastShare != null ? `<dt>Share last round</dt><dd>${a.lastShare.toFixed(2)}</dd>` : ""}
      ${a.lastResultLatencyMs != null ? `<dt>GameResult arrived</dt><dd>${a.lastResultLatencyMs} ms after it was written</dd>` : ""}
    </dl>`;
    if (a.membership) {
      h += `<h3>Members, as the DRM of the Leader sees them</h3><ul class="rows">` +
        Object.entries(a.membership).map(([m, v]) => `<li><span class="what">${esc(m)}</span><span class="${v.status === "active" ? "" : "warn"}">${esc(v.status)}</span>
          <span class="detail">${m === d.id ? "the Leader itself" : `last life-sign copy ${v.kpiAgeS ?? "?"} s old`}, joined ${esc((v.joinedAt || "").slice(11, 19))} UTC</span></li>`).join("") + `</ul>`;
    }
    if (a.lastReconcile) {
      const r = a.lastReconcile;
      const backfilled = Object.values(r.backfilled || {}).reduce((x, y) => x + y, 0);
      // Brokers of empty or switched-off slots never answer; only the others are worth a warning.
      const silent = (r.unreachable || []).filter((b) => { const x = device(devOf(b)); return !x || !["absent", "off"].includes(x.power); });
      h += `<h3>Last pass of this device's CSR over the federation</h3><p>${esc(r.at.slice(11, 19))} UTC, ${r.seconds} s: created ${r.created}, revived ${r.revived ?? 0}, retired ${r.retired ?? 0}, deleted ${r.deleted}, backfilled ${backfilled} records.${silent.length ? ` <span class="warn">Not answering: ${esc(silent.join(", "))}.</span>` : ""}</p>`;
    }
  } else if (d.power === "on") {
    h += `<p class="muted">The agent does not answer yet.</p>`;
  }
  if (d.parts) {
    h += `<h3>Containers</h3><ul class="rows">` + ["mongo", "nds", "ddm", "csr", "agent"].map((p) => {
      const c = d.parts[p];
      if (!c) return `<li><span class="what">${p}</span><span class="muted">not created</span></li>`;
      const b = S.snap.brokers[`${d.id}-${p}`];
      const csr = p === "csr" && a && a.csr && c.state === "running"
        ? (a.csr.reachable === false ? ", not answering its agent" : a.csr.active ? ", active: reconciles the federation" : a.csr.reachable ? ", passive: its device does not lead" : "") : "";
      const extra = (b && b.reachable ? `, up ${uptime(b.uptime)}` : "") + csr;
      return `<li><span class="what">${p}</span><span>${esc(c.state)}${c.health ? `, ${esc(c.health)}` : ""}${extra}</span>
        ${c.restarts ? `<span class="detail warn">Restarted ${c.restarts} times by Docker after a crash (see finding F-N in the README).</span>` : ""}</li>`;
    }).join("") + `</ul>`;
  }
  if (a && a.events && a.events.length) {
    h += `<h3>Recent events of its agent <span class="muted">(UTC)</span></h3><ul class="rows">` +
      a.events.slice().reverse().map((e) => `<li><span>${esc(e)}</span></li>`).join("") + `</ul>`;
  }
  return h;
}

function brokerRole(b) {
  const sw = S.snap.swarm;
  if (b.kind === "laptop") return ["Laptop broker", "A terminal device outside the swarm. It holds no records: every query is forwarded through its registrations to the DDM of each member, and the answers are merged."];
  const member = sw.members.includes(b.device);
  if (b.kind === "nds") return [`NDS of ${b.device}`, `The device's own records: Device, DeviceKPI, NodeBid, WorkloadStatus. ${member ? "Copy subscriptions send them to the DDMs of the Leader and the Replica. Swarm records are read from its own DDM through a registration." : "Not a member: nothing is copied from here."}`];
  if (!member) return [`DDM of ${b.device}`, "Not a member of the swarm: no copies arrive here and no other broker reads it."];
  if (b.device === sw.leader) return [`DDM of ${b.device}, the Leader`, "Swarm records are written here and copied to every member's DDM. Every member's device records arrive here as copies."];
  if (b.device === sw.replica) return [`DDM of ${b.device}, the Replica`, "Holds copies of the swarm records and a second copy of every member's device records, ready for a takeover."];
  return [`DDM of ${b.device}`, "Holds copies of the swarm records. Device records of other members are read through registrations to the other DDMs."];
}

function brokerLive(b) {
  const [title, text] = brokerRole(b);
  const total = b.counts.swarm + b.counts.device + b.counts.local;
  let h = `<div class="head"><h2>${esc(b.name)}</h2><span class="role">${esc(title)}</span></div><p class="lede">${esc(text)}</p>`;
  if (!b.reachable) {
    h += `<p class="warn">${b.container == null && S.snap.docker.ok ? "No container: the device has not been created." : "Not answering."}${b.stale ? " Registrations and subscriptions below are the last known state." : ""}</p>`;
  } else if (b.kind !== "laptop") {
    const pct = (n) => (total ? (100 * n) / total : 0).toFixed(1);
    h += `<h3>Holds ${plural(total, "record")} <span class="muted">(local data)</span></h3>
      <div class="holds" aria-hidden="true"><span style="width:${pct(b.counts.swarm)}%;background:var(--swarm)"></span><span style="width:${pct(b.counts.device)}%;background:var(--device)"></span><span style="width:${pct(b.counts.local)}%;background:var(--ink-3)"></span></div>
      <ul class="types">${Object.entries(b.byType).sort().map(([t, n]) => `<li><b>${n}</b> ${esc(t)}</li>`).join("") || "<li>nothing</li>"}</ul>`;
  }
  const restarts = (b.container && b.container.restarts) || 0;
  if (b.reachable) {
    h += `<p class="muted">Up ${uptime(b.uptime)}.${restarts ? ` <span class="warn">Restarted ${restarts} times by Docker after a crash (finding F-N).</span>` : ""}</p>`;
  }
  return h;
}

function queryForm(broker) {
  const t = S.snap.types;
  const opt = (x) => `<option${broker === "laptop-broker" && x === "Device" ? " selected" : ""}>${esc(x)}</option>`;
  return `<h3>Query this broker</h3>
  <form class="query" id="qform">
    <div class="seg span" role="radiogroup" aria-label="What to ask for">
      <label><input type="radio" name="what" value="entities" checked><span>Entities</span></label>
      <label><input type="radio" name="what" value="subscriptions"><span>Subscriptions</span></label>
      <label><input type="radio" name="what" value="registrations"><span>Registrations</span></label>
    </div>
    <select name="type" aria-label="Entity type" class="ent-only">
      <option value="">All types, one request each</option>
      <optgroup label="Swarm records">${t.swarm.map(opt).join("")}</optgroup>
      <optgroup label="Device records">${t.device.map(opt).join("")}</optgroup>
      <optgroup label="Local records">${t.local.map(opt).join("")}</optgroup>
    </select>
    <input type="text" name="eid" placeholder="Entity id (optional)" aria-label="Entity id" spellcheck="false" class="ent-only">
    <label class="check ent-only"><input type="checkbox" name="local"> Local data only (local=true): nothing is forwarded</label>
    <p class="obj-only span muted small" hidden>Everything the broker holds, not only what the federation created, exactly as it returns it.</p>
    <button type="submit" class="primary go">Run query</button>
  </form>
  <div id="qres"></div>`;
}

const goLabel = (what) => (what === "entities" ? "Run query" : `List ${what}`);

function syncQueryForm(form) {
  const what = form.querySelector("[name=what]:checked").value;
  form.querySelectorAll(".ent-only").forEach((el) => { el.hidden = what !== "entities"; });
  form.querySelector(".obj-only").hidden = what === "entities";
  form.querySelector(".go").textContent = goLabel(what);
  $("#qres").innerHTML = "";
}

// What a subscription or registration is, from its id: the federation's (with its map edge), a block's, or other.
function objKindOf(id) {
  const p = parseId(id);
  if (p && p.kind === "copy") return { label: `copy ${recordsTag(p.cls)}`, edge: id, group: "federation" };
  if (p && p.kind === "reg") return { label: `read path <span class="tag ${p.cls === "local" ? "swarm" : p.cls === "mesh" ? "device" : "local"}">${esc(p.cls)}</span>`, edge: edgeKeyOf(id), group: "federation" };
  if (id.startsWith(BLOCK_PREFIX)) {
    const [dev, block] = id.slice(BLOCK_PREFIX.length).split(":");
    return { label: `block: ${esc((block || "").toUpperCase())} of ${esc(dev)}`, edge: null, group: "blocks" };
  }
  return { label: `<span class="muted">other</span>`, edge: null, group: "other" };
}

function shortObjId(id) {
  return id.replace(/^urn:ngsi-ld:(Subscription|ContextSourceRegistration):(cognets:)?/, "");
}

function pointsAt(obj) {
  const url = obj.endpoint || (obj.notification && obj.notification.endpoint && obj.notification.endpoint.uri) || "";
  try { const u = new URL(url); return u.hostname + (u.pathname.length > 1 ? ` ${u.pathname}` : ""); } catch { return url; }
}

function renderObjList(res, what) {
  const items = Array.isArray(res.body) ? res.body : [];
  const word = what === "subscriptions" ? "subscription" : "registration";
  const kinds = items.map((x) => objKindOf(x.id || ""));
  const count = (g) => kinds.filter((k) => k.group === g).length;
  const parts = [[count("federation"), "created by the federation"], [count("blocks"), "of the device's own blocks"], [count("other"), "other"]]
    .filter(([n]) => n).map(([n, t]) => `${n} ${t}`);
  let h = `<p class="qsum"><b>${plural(items.length, word)}</b>${res.ms != null ? ` in ${res.ms} ms` : ""}${parts.length ? `: ${parts.join(", ")}` : ""}.</p>`;
  h += requestLine(res);
  if (res.error) h += `<p class="warn">${esc(res.error)}</p>`;
  if (items.length) {
    h += explainToggle();
    h += `<table class="qtable"><thead><tr><th>Id</th><th>What</th><th>Points at</th></tr></thead><tbody>`;
    items.forEach((it, i) => {
      const k = kinds[i];
      h += `<tr class="ent" tabindex="0"><td class="mono">${esc(shortObjId(it.id || ""))}</td><td>${k.label}</td><td>${esc(pointsAt(it))}</td></tr>
        <tr class="json" hidden><td colspan="3">${k.edge ? `<button type="button" class="link" data-edge="${esc(k.edge)}">Open it on the map →</button>` : ""}${annotatedJson(it, notesFor(it))}</td></tr>`;
    });
    h += `</tbody></table>`;
  } else if (!res.error) {
    h += `<p class="muted">None.</p>`;
  }
  $("#qres").innerHTML = h;
}

function renderQuery(res) {
  const here = new Set(res.here);
  const n = res.entities.length;
  const fetched = res.entities.filter((e) => !here.has(e.id)).length;
  let h = `<p class="qsum"><b>${plural(n, "entity", "entities")}</b> in ${res.ms} ms, ${res.local ? "local data only" : "federated"}.`;
  if (!res.local) {
    const srcs = [...new Set(res.sources.map((s) => s.dst))];
    h += ` ${here.size ? `${res.entities.length - fetched} held here, ` : ""}${fetched} fetched through ${plural(srcs.length, "registration")}${srcs.length ? ` (${esc(srcs.join(", "))})` : ""}.`;
  }
  h += `</p>`;
  if (res.error) h += `<p class="warn">${esc(res.error)}</p>`;
  if (res.unreachable.length) h += `<p class="warn">${esc(res.unreachable.join(", "))} did not answer when checking where each record is held.</p>`;
  if (res.ms > 2000) h += `<p class="warn">Slow answer: a registered source does not answer and Orion-LD 1.12.0 waits for it (finding F-B).</p>`;
  if (n) {
    h += `<table class="qtable"><thead><tr><th>Entity</th><th>Type</th><th>Held by</th></tr></thead><tbody>`;
    res.entities.forEach((e, i) => {
      const short = e.id.replace(`urn:ngsi-ld:${e.type}:`, "");
      const held = here.has(e.id) ? "here" : (res.holders[e.id] || []).join(", ") || "unknown";
      h += `<tr class="ent" data-row="${i}" tabindex="0"><td class="mono">${esc(short)}</td><td><span class="tag ${classOf(e.type)}">${esc(e.type)}</span></td>
        <td class="${here.has(e.id) ? "held-here" : ""}">${esc(held)}</td></tr>
        <tr class="json" hidden><td colspan="3"><pre>${esc(JSON.stringify(e, null, 2))}</pre></td></tr>`;
    });
    h += `</tbody></table>`;
  }
  $("#qres").innerHTML = h;
}

async function runQuery(form) {
  const broker = S.sel.id;
  const fd = new FormData(form);
  const what = fd.get("what") || "entities";
  const btn = form.querySelector(".go");
  btn.disabled = true;
  btn.textContent = "Querying…";
  try {
    if (what !== "entities") {
      const res = await api("GET", `/api/objects?${new URLSearchParams({ broker, what })}`);
      if (S.sel && S.sel.id === broker && form.isConnected) renderObjList(res, what);
      return;
    }
    const params = new URLSearchParams({ broker, type: fd.get("type") || "", local: fd.get("local") ? "1" : "0", id: (fd.get("eid") || "").trim() });
    const res = await api("GET", `/api/query?${params}`);
    if (!S.sel || S.sel.id !== broker) return;
    S.query = res;
    renderQuery(res);
    if (!res.local) animateReads(res);
  } catch (e) {
    toast(`Query failed: ${e.message}`, true);
  } finally {
    btn.disabled = false;
    btn.textContent = goLabel(what);
  }
}

function brokerObjects(b) {
  const all = Object.values(S.snap.brokers);
  const regRow = (g, other) => `<li><span class="what">${other}</span><button type="button" data-edge="${esc(edgeKeyOf(g.id))}" title="The registration as the broker returns it, its fields explained">Open</button>
    <span class="detail" title="${esc(g.types.join(", "))}">${g.retiring ? `<span class="tag muted">retiring, ${g.retiredFor ?? "?"} s</span>` : `For ${esc(typeSummary(g.types))}`}</span></li>`;
  const subRow = (s, other) => `<li><span class="what">${other} <span class="tag ${s.kind}">${s.kind} records</span></span><button type="button" data-edge="${esc(s.id)}" title="The subscription as the broker returns it, its fields explained">Open</button>
    <span class="detail">${s.retiring ? `<span class="tag muted">retiring, ${s.retiredFor ?? "?"} s</span> ` : ""}${s.q ? `Only records issued by ${esc(s.q.replace(/^issuedBy==%22(.*)%22$/, "$1"))}. ` : ""}<span data-sent="${esc(s.id)}"></span></span></li>`;
  const readBy = all.flatMap((x) => x.regs.filter((g) => g.dst === b.name && !g.retiring).map((g) => g.src));
  const incoming = all.flatMap((x) => x.subs.filter((s) => s.dst === b.name).map((s) => [s, x.name]));
  let h = `<h3>Read paths from here <span class="muted">${plural(b.regs.length, "registration")}</span></h3>`;
  h += b.regs.length ? `<ul class="rows">${b.regs.map((g) => regRow(g, `reads ${esc(g.dst)}`)).join("")}</ul>` : `<p class="muted">None: queries here are answered from local data only.</p>`;
  h += `<h3>Read by</h3><p>${readBy.length ? esc(readBy.join(", ")) : `<span class="muted">nobody</span>`}</p>`;
  h += `<h3>Copies sent from here <span class="muted">${plural(b.subs.length, "subscription")}</span></h3>`;
  h += b.subs.length ? `<ul class="rows">${b.subs.map((s) => subRow(s, `to ${esc(s.dst)}`)).join("")}</ul>` : `<p class="muted">None.</p>`;
  h += `<h3>Copies arriving here <span class="muted">${plural(incoming.length, "subscription")}</span></h3>`;
  h += incoming.length ? `<ul class="rows">${incoming.map(([s]) => subRow(s, `from ${esc(s.src)}`)).join("")}</ul>` : `<p class="muted">None.</p>`;
  return h;
}

function typeSummary(types) {
  const T = S.snap.types;
  const all = (cls) => T[cls].every((t) => types.includes(t));
  if (all("swarm") && all("device") && types.length === T.swarm.length + T.device.length) return "swarm and device records";
  if (all("swarm") && types.length === T.swarm.length) return "swarm records";
  if (all("device") && types.length === T.device.length) return "device records";
  return types.join(", ");
}

// Counters of copy subscriptions move every second: written into their placeholders, not re-rendered.
function updateCounters() {
  const subs = new Map();
  for (const b of Object.values(S.snap.brokers)) for (const s of b.subs) subs.set(s.id, s);
  document.querySelectorAll("[data-sent]").forEach((el) => {
    const s = subs.get(el.dataset.sent);
    if (!s) return;
    const n = s.sent.toLocaleString("en");
    setText(el, el.dataset.short
      ? (s.status === "failed" ? `failing since ${ago(s.lastFailure)}` : `sent ${n}, last ${ago(s.last)}`)
      : s.status === "failed" ? `Failing since ${ago(s.lastFailure)}. Sent ${n}, failed ${s.failed}.`
      : `Sent ${n} notifications, last ${ago(s.last)}${s.failed ? `, failed ${s.failed}` : ""}.`);
    el.classList.toggle("warn", s.status === "failed");
  });
}

// ------------------------------------------------------------------------------------- dock: subscriptions and registrations

const OBJ_ORDER = { "copy:swarm": 0, "copy:device": 1, "reg:local": 2, "reg:mesh": 3, "reg:laptop": 4 };
const PURPOSE = { "copy:swarm": "Leader DDM → member DDM", "copy:device": "NDS → Leader and Replica DDM",
                  "reg:local": "NDS reads its own DDM", "reg:mesh": "DDM reads DDM", "reg:laptop": "laptop reads DDM" };

function renderObjectsTab() {
  if ($("#objects").hidden) return;
  const rows = S.model.flatMap((e) => e.objs.map((o) => ({ e, o, k: `${e.kind}:${e.cls}` })));
  const live = rows.filter((r) => !r.o.planned && !r.o.retiring && !r.o.stale);   // as the header counts them
  const regs = live.filter((r) => r.e.kind === "reg"), subs = live.filter((r) => r.e.kind === "copy");
  const by = (xs, c) => xs.filter((r) => r.e.cls === c).length;
  setText($("#n-all"), String(rows.length));
  setText($("#n-sub"), String(rows.filter((r) => r.e.kind === "copy").length));
  setText($("#n-reg"), String(rows.filter((r) => r.e.kind === "reg").length));

  const sw = S.snap.swarm, plan = S.snap.plan, n = sw.members.length;
  const twoHolders = sw.replica && sw.replica !== sw.leader && sw.members.includes(sw.replica);
  const count = (f) => rows.filter(f).length;
  const others = [[count((r) => r.o.retiring), "retiring"], [count((r) => r.o.planned), "planned"],
                  [count((r) => r.o.stale && !r.o.retiring), "last known on brokers not answering"]].filter(([k]) => k);
  patch($("#obj-sum"), `In service: <b>${regs.length}</b> registrations (${by(regs, "local")} local, ${by(regs, "mesh")} mesh, ${by(regs, "laptop")} laptop)`
    + (plan ? `, plan n + n(n−1) + n = ${plan.registrations}` : "")
    + ` · <b>${subs.length}</b> copy subscriptions (${by(subs, "swarm")} swarm, ${by(subs, "device")} device)`
    + (plan ? `, plan (n−1) + ${twoHolders ? "2n" : "n"} = ${plan.subscriptions}` : "")
    + (n ? ` · n = ${n} members` : "") + others.map(([k, t]) => ` · ${k} ${t}`).join(""));

  const terms = S.objFilter.toLowerCase().split(/\s+/).filter(Boolean);
  const hay = (r) => [r.o.holder, r.o.dst, r.e.kind === "copy" ? "copy subscription push" : "registration read pull",
                      r.e.cls, recordsOf(r.e), r.o.planned ? "planned" : "", r.o.retiring ? "retiring" : ""].join(" ").toLowerCase();
  const shown = rows
    .filter((r) => (S.objKind === "all" || (S.objKind === "sub") === (r.e.kind === "copy")) && terms.every((t) => hay(r).includes(t)))
    .sort((a, b) => OBJ_ORDER[a.k] - OBJ_ORDER[b.k] || devNum(a.o.holder) - devNum(b.o.holder) || devNum(a.o.dst) - devNum(b.o.dst));
  const selKey = S.sel && S.sel.kind === "edge" ? S.sel.id : null;
  const rel = selKey ? null : selectedBrokers();
  const state = (r) => {
    const o = r.o;
    if (o.planned) return `<span class="warn">planned, not created yet</span>`;
    if (o.retiring) return `<span class="muted">retiring, ${o.retiredFor ?? "?"} s</span>`;
    if (o.stale) return `<span class="warn">last known: ${esc(o.holder)} does not answer</span>`;
    return r.e.kind === "copy" ? `<span data-sent="${esc(o.id)}" data-short="1"></span>` : `<span class="muted">waits for queries</span>`;
  };
  const row = (r) => {
    const isSub = r.e.kind === "copy";
    const cls = [r.e.key === selKey ? "sel" : "", rel && (rel.has(r.o.holder) || rel.has(r.o.dst)) ? "rel" : ""].filter(Boolean).join(" ");
    return `<tr data-edge="${esc(r.e.key)}" tabindex="0"${cls ? ` class="${cls}"` : ""}>
      <td>${swatch(r.e)} ${isSub ? "Copy subscription" : "Registration"}<small>${PURPOSE[r.k]}</small></td>
      <td>${esc(r.o.holder)}</td><td>${isSub ? "sends to" : "reads"} ${esc(r.o.dst)}</td><td>${recordsTag(recordsOf(r.e))}</td>
      <td>${isSub ? `pushes each change; ${esc(r.o.dst)} stores it` : "forwards each query; stores nothing"}</td><td>${state(r)}</td></tr>`;
  };
  patch($("#otable"), `<thead><tr><th>Object</th><th>Lives on</th><th>Other end</th><th>Records</th><th>How data moves</th><th>State</th></tr></thead><tbody>`
    + (shown.length ? shown.map(row).join("") : `<tr><td colspan="6" class="muted">Nothing matches.</td></tr>`) + `</tbody>`);
}

// ------------------------------------------------------------------------------------- events and jobs

function renderEvents() {
  const evs = S.snap.events || [];
  const last = evs.length ? evs[evs.length - 1].seq : 0;
  if (last === S.eventsSeq) return;
  S.eventsSeq = last;
  $("#events").innerHTML = evs.slice().reverse().map((e) =>
    `<li class="${e.level}"><time>${clock(e.at)}</time><span class="src">${esc(e.src)}</span><span class="msg">${
      e.src === "console" && /^(swarmctl|scenario) /.test(e.text) ? `<code>${esc(e.text)}</code>` : esc(e.text)}</span></li>`).join("");
}

function showTab(name) {
  for (const t of ["events", "objects", "console"]) {
    $(`#tab-${t}`).setAttribute("aria-selected", String(t === name));
    $(`#${t}`).hidden = t !== name;
  }
  if (name === "objects" && S.snap) { renderObjectsTab(); updateCounters(); }
}

function showObjects(kind) {
  S.objKind = kind;
  const radio = document.querySelector(`[name=objkind][value="${kind}"]`);
  if (radio) radio.checked = true;
  showTab("objects");
}

async function startJob(body, label) {
  try {
    const { id } = await api("POST", "/api/job", body);
    S.job = { id, since: 0, label: "", running: true, exit: null, result: null };
    $("#console").textContent = "";
    showTab("console");
    pollJob();
    if (label) toast(label);
  } catch (e) {
    toast(e.message, true);
  }
}

async function pollJob() {
  try {
    const j = await api("GET", `/api/job?since=${S.job.since}`);
    if (j.id !== S.job.id) { S.job = { id: j.id, since: 0, label: "", running: true, exit: null, result: null }; $("#console").textContent = ""; return pollJob(); }
    const pre = $("#console");
    const atBottom = pre.scrollTop + pre.clientHeight >= pre.scrollHeight - 4;
    if (j.lines.length) {
      pre.textContent += j.lines.join("\n") + "\n";
      S.job.since += j.lines.length;
      if (atBottom) pre.scrollTop = pre.scrollHeight;
    }
    const wasRunning = S.job.running;
    Object.assign(S.job, { label: j.label, running: j.running, exit: j.exit, result: j.result });
    const state = j.running ? "running" : j.result ? (j.exit === 0 ? "passed" : "failed") : j.exit === 0 ? "finished" : `failed (exit ${j.exit})`;
    $("#job-state").textContent = `${j.label}: ${state}`;
    $("#btn-stop").hidden = !j.running;
    if (wasRunning && !j.running && j.result) toast(`${j.label}: ${j.exit === 0 ? "PASS" : "FAIL"}`, j.exit !== 0);
    if (j.running) setTimeout(pollJob, 400);
  } catch (e) {
    setTimeout(pollJob, 1500);
  }
}

function syncJob() {
  const j = S.snap.job;
  if (j && j.id > S.job.id) { S.job = { id: j.id, since: 0, label: j.label, running: true, exit: null, result: null }; $("#console").textContent = ""; pollJob(); }
}

// ------------------------------------------------------------------------------------- main loop

function render() {
  if (!S.snap) return;
  const key = layout();
  if (S.nodesFor !== key) buildNodes(key);
  S.model = buildModel(S.snap);
  S.byKey = new Map(S.model.map((e) => [e.key, e]));
  resolveEdgeSel();
  renderHeader();
  renderNodes();
  renderEdges();
  renderInspector();
  renderEvents();
  renderObjectsTab();
  updateCounters();
}

async function poll() {
  try {
    const snap = await api("GET", "/api/state");
    if (snap.ready) {
      const first = !S.snap;
      S.snap = snap;
      render();
      animateCopies(first);
      syncJob();
      if (snap.docker.ok) $("#notice").hidden = true;
    }
  } catch (e) {
    const n = $("#notice");
    n.hidden = false;
    n.textContent = "The console backend does not answer. Check that the ui container runs: docker compose ps ui";
  }
  setTimeout(poll, 1000);
}

// ------------------------------------------------------------------------------------- wiring

async function copyText(text) {
  try { await navigator.clipboard.writeText(text); toast("Copied. Paste it in a terminal on this machine."); }
  catch { prompt("Copy this command:", text); }
}

document.addEventListener("click", async (ev) => {
  const t = ev.target.closest("button, tr.ent, tr[data-edge], [data-objs]");
  if (!t) return;
  if (t.matches("tr.ent")) { t.nextElementSibling.hidden = !t.nextElementSibling.hidden; return; }
  if (t.dataset.objs) return showObjects(t.dataset.objs);
  if (t.dataset.edge) return selectEdge(t.dataset.edge);
  if (t.dataset.copy) return copyText(t.dataset.copy);
  if (t.dataset.back) { S.sel = S.back; S.back = null; return render(); }
  if (t.dataset.try) {
    const [broker, type] = t.dataset.try.split("|");
    S.pendingQuery = { broker, type };
    S.sel = { kind: "broker", id: broker };
    S.back = null;
    return render();
  }
  if (t.dataset.act) {
    try {
      await api("POST", "/api/device", { device: t.dataset.dev, action: t.dataset.act });
    } catch (e) { toast(e.message, true); }
    return;
  }
  if (t.dataset.elect) return startJob({ cmd: "elect", leader: t.dataset.elect }, `Handing the lock over to ${t.dataset.elect}`);
  if (t.dataset.resign) return startJob({ cmd: "resign" }, "The Leader steps down; the members elect a new one");
  if (t.dataset.remove) {
    const dev = t.dataset.remove;
    if (!confirm(`Remove ${dev}? It leaves the swarm (a Leader hands the lock over first), then its containers and data are deleted.`)) return;
    try { await api("POST", "/api/device", { device: dev, action: "remove" }); } catch (e) { toast(e.message, true); }
    if (S.sel && S.sel.id === dev) { S.sel = null; render(); }
    return;
  }
  if (t.dataset.found) return openFound(t.dataset.found);
  if (t.matches(".layer")) {
    const layer = t.dataset.layer;
    S.layers[layer] = !S.layers[layer];
    t.setAttribute("aria-pressed", String(S.layers[layer]));
    renderEdges();
  }
});

document.addEventListener("keydown", (ev) => {
  const t = ev.target;
  if ((ev.key === "Enter" || ev.key === " ") && t.matches && t.matches("tr.ent, tr[data-edge], [data-objs]")) {
    ev.preventDefault();
    return t.click();
  }
  if (ev.key === "Escape" && S.sel && !document.querySelector("dialog[open]") && !t.matches("input, select")) {
    if (S.sel.kind === "edge" && S.back) { S.sel = S.back; S.back = null; } else { S.sel = S.back = null; }
    render();
  }
});

document.addEventListener("submit", (ev) => {
  if (ev.target.matches("#qform")) { ev.preventDefault(); runQuery(ev.target); }
});

document.addEventListener("change", (ev) => {
  const t = ev.target;
  if (t.matches("#qform [name=what]")) syncQueryForm(t.form);
  if (t.matches("[name=objkind]")) { S.objKind = t.value; renderObjectsTab(); updateCounters(); }
  if (t.matches("[data-explain]")) {
    S.explain = t.checked;
    document.body.classList.toggle("no-explain", !S.explain);
    document.querySelectorAll("[data-explain]").forEach((x) => { x.checked = S.explain; });
    try { localStorage.setItem("cognets-explain", S.explain ? "1" : "0"); } catch { /* private window */ }
  }
});

$("#obj-filter").addEventListener("input", (ev) => { S.objFilter = ev.target.value; renderObjectsTab(); updateCounters(); });
$("#tab-objects").addEventListener("click", () => showTab("objects"));
$("#btn-dock").addEventListener("click", (ev) => {
  const tall = document.body.classList.toggle("dock-tall");
  ev.currentTarget.setAttribute("aria-pressed", String(tall));
  ev.currentTarget.textContent = tall ? "Shrink" : "Expand";
});
try { S.explain = localStorage.getItem("cognets-explain") !== "0"; } catch { /* private window */ }
document.body.classList.toggle("no-explain", !S.explain);

$("#map").addEventListener("click", (ev) => { if (ev.target === ev.currentTarget && S.sel) { S.sel = null; render(); } });
$("#tab-events").addEventListener("click", () => showTab("events"));
$("#tab-console").addEventListener("click", () => showTab("console"));
$("#btn-verify").addEventListener("click", () => startJob({ cmd: "verify" }));
$("#btn-probe").addEventListener("click", () => startJob({ cmd: "probe" }));
$("#btn-findings").addEventListener("click", () => startJob({ cmd: "findings" }, "Reproducing the findings takes about 2 minutes"));
async function addDevice() {
  try {
    const { device: dev } = await api("POST", "/api/device", { action: "add" });
    toast(`Adding ${dev}: containers are created and started, then its agent joins the swarm.`);
  } catch (e) { toast(e.message, true); }
}
$("#btn-stop").addEventListener("click", async () => {
  try { await api("POST", "/api/job/stop", {}); toast("Stopping: devices the scenario cut off or switched off are brought back"); }
  catch (e) { toast(e.message, true); }
});

async function openScenarios() {
  if (!S.scenarios) {
    try { S.scenarios = (await api("GET", "/api/scenarios")).scenarios; } catch (e) { return toast(e.message, true); }
  }
  const dlg = $("#dlg-scenario");
  const members = S.snap.swarm.members;
  $("#scenario-list").innerHTML = S.scenarios.map((c, i) => `
    <label class="scenario"><input type="radio" name="name" value="${esc(c.name)}"${i === 0 ? " checked" : ""}>
      <span><b>${esc(c.title)}</b> <span class="muted">about ${c.minutes < 1 ? "30 s" : `${c.minutes} min`}</span><br>${esc(c.about)}</span></label>`).join("");
  dlg.querySelector("[name=device]").innerHTML = `<option value="">a random member</option>` +
    members.filter((m) => m !== S.snap.swarm.leader).map((m) => `<option>${esc(m)}</option>`).join("");
  const sync = () => {
    const c = S.scenarios.find((x) => x.name === dlg.querySelector("[name=name]:checked").value);
    dlg.querySelector(".p-count").hidden = !c.params.includes("count");
    dlg.querySelector(".p-device").hidden = !c.params.includes("device");
  };
  dlg.querySelectorAll("[name=name]").forEach((r) => r.addEventListener("change", sync));
  sync();
  dlg.showModal();
}
$("#btn-scenario").addEventListener("click", openScenarios);
$("#dlg-scenario").addEventListener("close", (ev) => {
  const dlg = ev.currentTarget;
  if (dlg.returnValue !== "ok") return;
  const name = dlg.querySelector("[name=name]:checked").value;
  const c = S.scenarios.find((x) => x.name === name);
  const body = { cmd: "scenario", name };
  if (c.params.includes("count")) body.count = Number(dlg.querySelector("[name=count]").value);
  if (c.params.includes("device") && dlg.querySelector("[name=device]").value) body.device = dlg.querySelector("[name=device]").value;
  startJob(body, `Scenario: ${c.title}. Watch the map; the steps and checks appear in the console.`);
});

function openFound(leader) {
  const dlg = $("#dlg-found");
  const running = S.snap.devices.filter((d) => d.power === "on" && d.agent).map((d) => d.id);
  const lead = leader || running[0];
  dlg.querySelector("[name=leader]").innerHTML = running.map((d) => `<option${d === lead ? " selected" : ""}>${esc(d)}</option>`).join("");
  dlg.querySelector("[name=replica]").innerHTML = `<option value="">none</option>` +
    running.map((d) => `<option${d === running.find((x) => x !== lead) ? " selected" : ""}>${esc(d)}</option>`).join("");
  dlg.showModal();
}
$("#btn-found").addEventListener("click", () => openFound());
$("#dlg-found").addEventListener("close", (ev) => {
  const dlg = ev.currentTarget;
  if (dlg.returnValue !== "ok") return;
  const leader = dlg.querySelector("[name=leader]").value, replica = dlg.querySelector("[name=replica]").value;
  if (replica === leader) return toast("The Replica must be another device", true);
  startJob({ cmd: "found", leader, replica }, `Founding the swarm with ${leader} as Leader`);
});
$("#btn-deploy").addEventListener("click", () => $("#dlg-deploy").showModal());
$("#dlg-deploy").addEventListener("close", (ev) => {
  const dlg = ev.currentTarget;
  if (dlg.returnValue !== "ok") return;
  startJob({ cmd: "deploy", service: dlg.querySelector("[name=service]").value, submodels: Number(dlg.querySelector("[name=submodels]").value) });
});

poll();
