/* Night's Watch console: a single-page app over the console API (no build step, no framework). */
"use strict";

// ------------------------------------------------------------------ palette (validated dark steps)
const C = {
  surface: "#191919", raised: "#222222", line: "#2c2c2c", grid: "#262626",
  text: "#efefef", text2: "#9c9c9c", text3: "#6f6f6f", window: "#474747",
  type: { network: "#338ced", dns: "#e76624", auth: "#00a888", file: "#d28e05" },
  sev: { critical: "#dc3c3d", high: "#f18a59", medium: "#fbb315", low: "#9c9c9c" },
  good: "#0aac23",
};
const TYPES = ["network", "dns", "auth", "file"];
const SEV_ICON = { critical: "▲▲", high: "▲", medium: "●", low: "○" };
const PLUS = "path://M9 1h6v8h8v6h-8v8H9v-8H1V9h8z";
const STAR = "path://M12 1.5l3.1 6.9 7.4.7-5.6 5 1.7 7.4L12 17.6l-6.6 3.9 1.7-7.4-5.6-5 7.4-.7z";
const DET_SYMBOL = {
  password_spray: "diamond", exfiltration: "rect", unusual_share_access: "triangle",
  lateral_movement: PLUS, dns_beaconing: STAR, behaviour_anomaly: "circle",
};

// ------------------------------------------------------------------ helpers
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const nf = new Intl.NumberFormat("en-GB");
const n = (x) => (x == null ? "–" : nf.format(x));
const pretty = (s) => String(s || "").replaceAll("_", " ");
const DOW = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const pad = (x) => String(x).padStart(2, "0");
const d = (iso) => new Date(iso);
const hhmm = (iso) => { const t = d(iso); return `${pad(t.getUTCHours())}:${pad(t.getUTCMinutes())}`; };
const hhmmss = (iso) => { const t = d(iso); return `${hhmm(iso)}:${pad(t.getUTCSeconds())}`; };
const dayLabel = (iso) => { const t = d(iso); return `${DOW[t.getUTCDay()]} ${pad(t.getUTCDate())} ${MON[t.getUTCMonth()]}`; };
const stamp = (iso) => `${dayLabel(iso)} ${hhmm(iso)}`;
const bytes = (b) => (b == null ? "–" : b >= 1e6 ? `${(b / 1e6).toFixed(1)} MB` : b >= 1e3 ? `${(b / 1e3).toFixed(1)} KB` : `${b} B`);
const minuteOfDay = (iso) => { const t = d(iso); return t.getUTCHours() * 60 + t.getUTCMinutes() + t.getUTCSeconds() / 60; };
const clockOf = (m) => `${pad(Math.floor(m / 60) % 24)}:${pad(Math.floor(m % 60))}`;

const cache = {};
async function api(path) {
  if (!cache[path]) cache[path] = fetch(path).then((r) => { if (!r.ok) throw new Error(`${path}: ${r.status}`); return r.json(); });
  return cache[path];
}

const charts = {};
function chart(id) {
  if (!charts[id]) charts[id] = echarts.init(document.getElementById(id), null, { renderer: "canvas" });
  return charts[id];
}
window.addEventListener("resize", () => Object.values(charts).forEach((c) => c.resize()));

const tooltip = {
  backgroundColor: C.raised, borderColor: C.line, textStyle: { color: C.text, fontSize: 12 },
  extraCssText: "box-shadow: 0 8px 24px rgba(0,0,0,.45); border-radius: 8px;",
};
const axis = {
  axisLine: { lineStyle: { color: C.line } }, axisTick: { show: false },
  axisLabel: { color: C.text2, fontSize: 11 }, splitLine: { lineStyle: { color: C.grid } },
};
const base = { backgroundColor: "transparent", textStyle: { color: C.text, fontFamily: "Inter, -apple-system, sans-serif" }, animationDuration: 700 };

function countUp(el, to, fmt = n, ms = 900) {
  const t0 = performance.now();
  const step = (t) => {
    const p = Math.min(1, (t - t0) / ms), e = 1 - Math.pow(1 - p, 3);
    el.textContent = fmt(Math.round(to * e));
    if (p < 1) requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
}

function kpi(label, value, sub, accent, fmt) {
  const el = document.createElement("div");
  el.className = "kpi";
  el.style.setProperty("--accent", accent);
  el.innerHTML = `<div class="label">${esc(label)}</div><div class="value"></div><div class="sub">${esc(sub || "")}</div>`;
  const v = el.querySelector(".value");
  if (typeof value === "number") countUp(v, value, fmt); else v.textContent = value ?? "–";
  return el;
}

function alertCard(a) {
  const el = document.createElement("div");
  el.className = `alert sev-${a.severity}`;
  el.innerHTML = `<div class="row"><span class="sev">${SEV_ICON[a.severity] || ""} ${esc(a.severity.toUpperCase())}</span>
    <span class="when">${stamp(a.detected_at)}</span><span class="entity">${esc(a.entity)}</span>
    <span class="det">${esc(a.detector)}</span></div><div class="text">${esc(a.summary)}</div>`;
  el.addEventListener("click", () => openAlert(a.alert_id));
  return el;
}

// ------------------------------------------------------------------ router
const views = { overview: initOverview, replay: initReplay, lateral: initLateral, heatmap: initHeatmap, pipeline: initPipeline };
const started = {};
function route() {
  const name = (location.hash || "#overview").slice(1);
  const view = views[name] ? name : "overview";
  document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${view}`));
  document.querySelectorAll(".tabs a").forEach((a) => a.classList.toggle("active", a.dataset.view === view));
  if (!started[view]) { started[view] = true; views[view]().catch(showError); }
  requestAnimationFrame(() => Object.values(charts).forEach((c) => c.resize()));
}
window.addEventListener("hashchange", route);
function showError(e) {
  console.error(e);
  const s = $("#status"); s.classList.remove("ok"); $("#status-text").textContent = "can't reach the lake – is Trino up?";
}

// ------------------------------------------------------------------ status pill
async function loadStatus() {
  const { scorecard: s, counts } = await api("/api/summary");
  const el = $("#status");
  if (s) {
    el.classList.add("ok");
    $("#status-text").textContent = `${s.attacks_detected} / ${s.attacks} attacks caught · ${n(s.false_alerts)} false alarms`;
  } else if (counts && counts.events) {
    el.classList.add("ok");
    $("#status-text").textContent = `${n(counts.events)} events · not scored yet (make score)`;
  }
}

// ================================================================== OVERVIEW
async function initOverview() {
  const [{ scorecard: s, counts, detectors }, alerts, { attacks, matches }] = await Promise.all([
    api("/api/summary"), api("/api/alerts"), api("/api/attacks"),
  ]);
  const k = $("#kpis");
  k.append(
    kpi("Events analysed", counts.events || 0, counts.first_event ? `${dayLabel(counts.first_event)} → ${dayLabel(counts.last_event)}` : "", C.type.network),
    kpi("Attacks caught", s ? `${s.attacks_detected} / ${s.attacks}` : "–", s ? "scored against the answer key" : "run make score", C.good),
    kpi("Alerts raised", alerts.length, `${alerts.filter((a) => a.severity === "critical").length} critical`, C.sev.high),
    kpi("False alarms", s ? s.false_alerts : "–", s ? `${s.false_alerts_per_day} per day` : "", s && s.false_alerts === 0 ? C.good : C.sev.critical),
    kpi("Median time to detect", s ? `${Number(s.median_minutes_to_detect).toFixed(1)} min` : "–", s ? `slowest ${Number(s.worst_minutes_to_detect).toFixed(1)} min` : "", C.type.dns),
  );
  renderFeed(alerts);
  renderTiming(attacks, matches);
  renderDetectors(detectors);
}

function renderFeed(alerts) {
  const days = [...new Set(alerts.map((a) => a.event_date))].sort();
  const sevs = ["critical", "high", "medium"].filter((x) => alerts.some((a) => a.severity === x));
  const state = { day: "all", sev: "all" };
  const f = $("#alert-filters");
  const pill = (group, value, label, colour) => {
    const b = document.createElement("button");
    b.className = "pill" + (state[group] === value ? " on" : "");
    b.innerHTML = (colour ? `<span class="sw" style="background:${colour}"></span>` : "") + esc(label);
    b.onclick = () => { state[group] = value; draw(); };
    return b;
  };
  const draw = () => {
    f.replaceChildren(
      pill("sev", "all", "All"), ...sevs.map((x) => pill("sev", x, x, C.sev[x])),
      Object.assign(document.createElement("span"), { style: "width:10px" }),
      pill("day", "all", "Both days"), ...days.map((x) => pill("day", x, dayLabel(x))),
    );
    const shown = alerts.filter((a) => (state.day === "all" || a.event_date === state.day) && (state.sev === "all" || a.severity === state.sev));
    $("#feed").replaceChildren(...shown.map(alertCard));
  };
  draw();
}

function renderTiming(attacks, matches) {
  if (!attacks.length) { $("#chart-timing").innerHTML = '<div class="empty">Run <code>make score</code> to load the answer key.</div>'; return; }
  const rows = attacks.map((a) => ({
    ...a,
    label: `${pretty(a.attack_type)} · ${dayLabel(a.start_time).slice(4)}`,
    dur: (d(a.end_time) - d(a.start_time)) / 60000,
  }));
  const byId = Object.fromEntries(rows.map((r) => [r.attack_id, r]));
  const dets = [...new Set(matches.map((m) => m.detector))].sort();
  const caught = Object.fromEntries(rows.map((r) => [r.label, r.minutes_to_detect]));
  chart("chart-timing").setOption({
    ...base,
    grid: { left: 215, right: 24, top: 60, bottom: 44 },
    tooltip: { ...tooltip, trigger: "item" },
    legend: { top: 0, left: 0, textStyle: { color: C.text2, fontSize: 11 }, itemWidth: 12, itemHeight: 12, itemGap: 12, data: ["attack", ...dets.map(pretty)] },
    xAxis: { ...axis, type: "value", name: "minutes since the attack started", nameLocation: "middle", nameGap: 26, nameTextStyle: { color: C.text3 }, min: 0 },
    yAxis: {
      ...axis, type: "category", inverse: true, data: rows.map((r) => r.label), splitLine: { show: false },
      axisLabel: {
        color: C.text, fontSize: 12,
        formatter: (v) => `${v}  {t|${caught[v] == null ? "MISSED" : Number(caught[v]).toFixed(1) + " min"}}`,
        rich: { t: { color: C.good, fontWeight: 700, fontSize: 12 } },
      },
    },
    series: [
      { name: "attack", type: "bar", barWidth: 14, itemStyle: { color: C.window, borderRadius: 4 },
        data: rows.map((r) => ({ value: r.dur, desc: r.description })),
        tooltip: { formatter: (p) => `${esc(p.data.desc)}<br><span style="color:${C.text2}">lasted ${Math.round(p.value)} min</span>` } },
      ...dets.map((det) => ({
        name: pretty(det), type: "scatter", symbol: DET_SYMBOL[det], symbolSize: 14, z: 5,
        itemStyle: { color: C.text, borderColor: C.surface, borderWidth: 2 },
        data: matches.filter((m) => m.detector === det && byId[m.attack_id]).map((m) => {
          const r = byId[m.attack_id];
          return [(d(m.detected_at) - d(r.start_time)) / 60000, r.label];
        }),
        tooltip: { formatter: (p) => `${pretty(det)}<br>fired ${p.value[0].toFixed(1)} min in` },
      })),
    ],
  });
}

function renderDetectors(detectors) {
  if (!detectors.length) { $("#detectors").innerHTML = '<div class="empty">Run <code>make score</code> for per-detector precision.</div>'; return; }
  const max = Math.max(...detectors.map((x) => x.alerts));
  $("#detectors").innerHTML = detectors.map((x) => `
    <div class="det-row"><div class="det-name">${esc(x.detector)}</div>
      <div class="bar" title="${x.true_alerts} real, ${x.false_alerts} false">
        <span style="width:${(100 * x.true_alerts) / max}%;background:${C.type.network}"></span>
        <span style="width:${(100 * x.false_alerts) / max}%;background:${C.type.dns}"></span></div>
      <div class="det-meta"><b>${Math.round(100 * x.precision)}%</b> precise · caught ${x.attacks_caught}</div></div>`).join("") +
    `<div class="note">Bar length: alerts raised. Blue: real. Orange: false alarms.</div>`;
}

// ================================================================== ALERT DRAWER
async function openAlert(id) {
  const drawer = $("#drawer"), body = $("#drawer-body");
  body.innerHTML = '<div class="empty">Loading the evidence from silver…</div>';
  drawer.classList.add("open"); $("#scrim").classList.add("open"); drawer.setAttribute("aria-hidden", "false");
  const det = await api(`/api/alerts/${id}`);
  const a = det.alert;
  const alerts = await api("/api/alerts");
  const match = alerts.find((x) => x.alert_id === id);
  body.style.setProperty("--sev", C.sev[a.severity]);
  body.innerHTML = `
    <div class="d-sev" style="--sev:${C.sev[a.severity]}">${SEV_ICON[a.severity]} ${esc(a.severity.toUpperCase())}</div>
    <div class="d-title">${esc(a.entity)}</div>
    <div class="d-det">${esc(a.detector)} · ${dayLabel(a.event_date)}</div>
    ${match && match.attack_id ? `<div class="truth">Answer key: <b>✓ real attack</b> <span class="mono">${esc(match.attack_id)}</span></div>` : ""}
    <div class="d-summary" style="--sev:${C.sev[a.severity]}">${esc(a.summary)}</div>
    <div class="facts">
      <div class="fact"><div class="k">First evidence</div><div class="v">${hhmmss(a.first_seen)}</div></div>
      <div class="fact"><div class="k">Detector fired</div><div class="v" style="color:${C.sev[a.severity]}">${hhmmss(a.detected_at)}</div></div>
      <div class="fact"><div class="k">Last evidence</div><div class="v">${hhmmss(a.last_seen)}</div></div>
    </div>
    <h3>Activity, minute by minute</h3><div class="chart" id="chart-drawer" style="height:150px"></div>
    ${det.graph ? '<h3>Who it reached</h3><div class="chart" id="chart-drawer-graph" style="height:340px"></div>' : ""}
    <h3>The evidence: ${n(det.total)} log lines from silver${det.truncated ? ` (first ${det.events.length} shown)` : ""}</h3>
    <div class="logs">${det.events.map(logLine).join("")}</div>
    <div class="note">Exactly the rows the detector saw: same entity, same activity, from 2 minutes before the first evidence to 2 minutes after the last.</div>`;
  if (charts["chart-drawer"]) { charts["chart-drawer"].dispose(); delete charts["chart-drawer"]; }
  chart("chart-drawer").setOption({
    ...base, grid: { left: 8, right: 8, top: 10, bottom: 22, containLabel: true }, tooltip: { ...tooltip, trigger: "axis" },
    xAxis: { ...axis, type: "category", data: det.per_minute.map((r) => hhmm(r.minute)) },
    yAxis: { ...axis, type: "value", minInterval: 1 },
    series: [{ type: "bar", data: det.per_minute.map((r) => r.events), itemStyle: { color: C.sev[a.severity], borderRadius: [3, 3, 0, 0] }, barMaxWidth: 14 }],
  });
  if (det.graph) {
    if (charts["chart-drawer-graph"]) { charts["chart-drawer-graph"].dispose(); delete charts["chart-drawer-graph"]; }
    chart("chart-drawer-graph").setOption(lateralOption(det.graph, true));
  }
}
function closeDrawer() { $("#drawer").classList.remove("open"); $("#scrim").classList.remove("open"); $("#drawer").setAttribute("aria-hidden", "true"); }
$("#drawer-close").onclick = closeDrawer;
$("#scrim").onclick = closeDrawer;
document.addEventListener("keydown", (e) => { if (e.key === "Escape") closeDrawer(); });

function logLine(e) {
  const who = esc(e.src_host || e.src_ip || "?");
  let m;
  switch (e.event_type) {
    case "auth": {
      const res = e.auth_outcome === "FAILURE" ? '<span class="bad">FAILURE</span>' : '<span class="okw">SUCCESS</span>';
      m = `${esc((e.auth_method || "").toUpperCase())} ${res} user=${esc(e.username)} from ${esc(e.src_ip)}${e.src_host ? ` (${esc(e.src_host)})` : ""} → ${esc(e.dst_host || "")}${e.failure_reason ? ` <span class="muted">${esc(e.failure_reason)}</span>` : ""}`;
      break;
    }
    case "network":
      m = `${who} → ${esc(e.dst_host || e.dst_ip)}:${esc(e.dst_port)}${e.app_protocol ? ` [${esc(e.app_protocol)}]` : ""} out=${bytes(e.bytes_out)} in=${bytes(e.bytes_in)}${e.bytes_in === 0 ? ' <span class="bad">REFUSED</span>' : ""}`;
      break;
    case "dns":
      m = `${who} ${esc(e.dns_qtype || "A")} ${esc(e.dns_query)} → ${esc(e.dns_answer || e.dns_rcode || "")}`;
      break;
    case "file":
      m = `${esc(e.file_action)} ${esc(e.username)}@${who} \\\\fs01\\${esc(e.file_share)} ${esc((e.file_path || "").split("\\").pop())} (${bytes(e.file_bytes)})`;
      break;
    default:
      m = esc(JSON.stringify(e));
  }
  return `<div class="log"><span class="t">${hhmmss(e.event_time)}</span><span class="k k-${e.event_type}">${esc(e.event_type.toUpperCase())}</span><span class="m">${m}</span></div>`;
}

// ================================================================== LATERAL MOVEMENT MAP
function lateralOption(g, compact = false) {
  const nodes = [], links = [];
  nodes.push({
    name: g.source.name, category: 0, symbolSize: compact ? 46 : 64, symbol: "circle",
    itemStyle: { color: C.sev.critical, shadowBlur: 30, shadowColor: "rgba(220,60,61,.7)" },
    label: { show: true, fontWeight: 800, fontSize: compact ? 12 : 14, color: "#fff" },
    tip: `<b>${esc(g.source.name)}</b><br>the compromised device (${esc(g.source.dept || "")} ${esc(g.source.asset_type || "")})`,
  });
  for (const p of g.probed) {
    const owned = p.successful_logins > 0;
    nodes.push({
      name: p.destination, category: owned ? 2 : 1,
      symbol: p.asset_type === "server" ? "roundRect" : "circle",
      symbolSize: Math.min(compact ? 34 : 46, 16 + p.attempts * 2.2),
      itemStyle: { color: owned ? C.sev.critical : C.sev.high, borderColor: C.surface, borderWidth: 2 },
      label: { show: true, color: C.text, fontSize: 11, position: "right", distance: 6 },
      tip: `<b>${esc(p.destination)}</b> ${esc(p.asset_type || "")}${p.dept ? " · " + esc(p.dept) : ""}<br>${p.attempts} attempts on ports ${esc(p.ports)}<br>${p.refused} refused · ${p.failed_logins} failed / <b>${p.successful_logins} successful</b> NTLM logins${p.new ? "<br><i>never reached before</i>" : ""}`,
    });
    links.push({
      source: g.source.name, target: p.destination,
      lineStyle: { color: owned ? C.sev.critical : C.sev.high, width: 1 + Math.log2(1 + p.attempts) * 1.3, opacity: 0.85, curveness: 0.08 },
      label: owned ? { show: true, formatter: `${p.successful_logins} login${p.successful_logins > 1 ? "s" : ""} ✓`, color: "#ff9a9b", fontSize: 11, fontWeight: 700 } : { show: false },
    });
  }
  for (const u of g.usual) {
    if (g.probed.some((p) => p.destination === u.name)) continue;
    nodes.push({
      name: u.name, category: 3, symbol: u.asset_type === "server" ? "roundRect" : "circle", symbolSize: 16,
      itemStyle: { color: "#4b4b4b", borderColor: C.surface, borderWidth: 2 }, label: { show: true, color: C.text3, fontSize: 10, position: "right" },
      tip: `<b>${esc(u.name)}</b><br>a machine this device normally uses on admin ports (from the training week)`,
    });
    links.push({ source: g.source.name, target: u.name, lineStyle: { color: "#555", type: "dashed", width: 1, opacity: 0.6 } });
  }
  return {
    ...base,
    tooltip: { ...tooltip, formatter: (p) => (p.dataType === "node" ? p.data.tip : "") },
    legend: compact ? undefined : { show: false },
    series: [{
      type: "graph", layout: "force", roam: true, draggable: true,
      force: { repulsion: compact ? 300 : 900, edgeLength: compact ? [70, 130] : [150, 260], gravity: compact ? 0.06 : 0.04, friction: 0.15 },
      categories: [{ name: "compromised device" }, { name: "probed: never reached before" }, { name: "logged into" }, { name: "its usual machines" }],
      data: nodes, links, edgeSymbol: ["none", "arrow"], edgeSymbolSize: 7,
      emphasis: { focus: "adjacency", lineStyle: { width: 4 } },
      lineStyle: { opacity: 0.8 },
    }],
  };
}

async function initLateral() {
  const incidents = await api("/api/lateral");
  if (!incidents.length) { $("#lateral-incidents").innerHTML = '<div class="card empty">No lateral movement detected.</div>'; return; }
  $("#lateral-legend").innerHTML = [
    ["compromised device", C.sev.critical], ["probed, never reached before", C.sev.high], ["logged into ✓", C.sev.critical], ["its usual machines", "#4b4b4b"],
  ].map(([t, c], i) => `<span><i style="background:${c};${i === 2 ? "outline:2px solid #ff9a9b;outline-offset:-2px" : ""}"></i>${t}</span>`).join("") +
    '<span class="muted">● laptop ■ server</span>';
  const pick = (i) => {
    document.querySelectorAll(".incident").forEach((el, j) => el.classList.toggle("on", i === j));
    const g = incidents[i];
    $("#lateral-title").textContent = `${g.device} · ${dayLabel(g.event_date)}`;
    $("#lateral-summary").textContent = g.summary;
    chart("chart-lateral").setOption(lateralOption(g), true);
    $("#lateral-table").innerHTML = `<table><thead><tr><th>Machine</th><th>Type</th><th>Ports</th><th class="num">Attempts</th><th class="num">Refused</th><th class="num">Logged in</th></tr></thead><tbody>${
      [...g.probed].sort((x, y) => y.successful_logins - x.successful_logins || y.attempts - x.attempts).map((p) => `<tr>
        <td class="mono">${esc(p.destination)} ${p.new ? '<span class="tag new">new</span>' : ""}</td><td>${esc(p.asset_type || "")}</td>
        <td class="mono">${esc(p.ports)}</td><td class="num">${p.attempts}</td><td class="num">${p.refused}</td>
        <td class="num">${p.successful_logins ? `<span class="tag bad">${p.successful_logins}</span>` : "0"}</td></tr>`).join("")}</tbody></table>`;
  };
  $("#lateral-incidents").replaceChildren(...incidents.map((g, i) => {
    const el = document.createElement("div");
    el.className = "incident";
    const owned = g.probed.filter((p) => p.successful_logins > 0).length;
    el.innerHTML = `<div class="row" style="display:flex;justify-content:space-between;align-items:baseline"><span class="entity">${esc(g.device)}</span><span class="when">${dayLabel(g.event_date)}</span></div>
      <div class="hint">${g.probed.length} machines probed · ${g.probed.reduce((s, p) => s + p.attempts, 0)} attempts · ${owned ? `<b style="color:${C.sev.critical}">${owned} logged into</b>` : "no successful logins"}</div>`;
    el.onclick = () => pick(i);
    return el;
  }));
  pick(0);
}

// ================================================================== REPLAY
async function initReplay() {
  const days = ["2026-12-07", "2026-12-08"];
  const speeds = [[30, "30 min/s"], [60, "1 h/s"], [120, "2 h/s"]];
  const st = { day: days[1], speed: 60, minute: 0, playing: false, data: null, fired: new Set() };
  const segDay = $("#replay-day"), segSpeed = $("#replay-speed");
  const seg = (el, items, key, cb) => {
    el.replaceChildren(...items.map(([v, label]) => {
      const b = document.createElement("button");
      b.textContent = label; b.className = st[key] === v ? "on" : "";
      b.onclick = () => { st[key] = v; seg(el, items, key, cb); cb && cb(); };
      return b;
    }));
  };
  seg(segDay, days.map((x) => [x, dayLabel(x)]), "day", () => load());
  seg(segSpeed, speeds, "speed");
  $("#replay-legend").innerHTML = TYPES.map((t) => `<span><i style="background:${C.type[t]}"></i>${t}</span>`).join("") +
    `<span><i style="background:rgba(220,60,61,.35)"></i>attack in progress</span>`;

  const c = chart("chart-replay");
  async function load() {
    pause();
    const r = await api(`/api/replay/${st.day}`);
    const per = Object.fromEntries(TYPES.map((t) => [t, new Array(1440).fill(0)]));
    for (const row of r.per_minute) { const m = Math.floor(minuteOfDay(row.minute)); if (per[row.event_type]) per[row.event_type][m] = row.events; }
    const total = per.network.map((_, i) => TYPES.reduce((s, t) => s + per[t][i], 0));
    st.data = { ...r, per, total, cum: total.reduce((acc, v, i) => (acc.push((acc[i - 1] || 0) + v), acc), []) };
    st.minute = 0; st.fired = new Set(); $("#replay-feed").innerHTML = '<div class="empty">Press ▶ and watch the day unfold. Alerts appear here the moment each detector fires.</div>';
    c.setOption({
      ...base, animation: false,
      grid: { left: 8, right: 12, top: 30, bottom: 28, containLabel: true },
      tooltip: { ...tooltip, trigger: "axis", formatter: (ps) => `${clockOf(ps[0].value[0])}<br>` + ps.filter((p) => p.seriesIndex > 0).map((p) => `${p.marker}${p.seriesName} ${n(p.value[1])}`).join("<br>") },
      xAxis: { ...axis, type: "value", min: 0, max: 1439, interval: 120, axisLabel: { ...axis.axisLabel, showMaxLabel: false, formatter: (v) => clockOf(v) } },
      yAxis: { ...axis, type: "value" },
      series: [
        { name: "whole day", type: "line", data: total.map((v, i) => [i, v]), symbol: "none", lineStyle: { width: 1, color: "#3a3a3a" }, areaStyle: { color: "rgba(255,255,255,0.035)" }, z: 1, silent: true },
        ...TYPES.map((t) => ({ name: t, type: "line", stack: "s", symbol: "none", lineStyle: { width: 1.5, color: C.type[t] }, areaStyle: { color: C.type[t], opacity: 0.55 }, data: [], z: 2 })),
        { name: "now", type: "line", data: [], markLine: { symbol: "none", silent: true, data: [], lineStyle: { color: "#fff", width: 1.5 } }, markArea: { silent: true, data: [] } },
      ],
    }, true);
    draw();
  }

  function draw() {
    if (!st.data) return;
    const m = Math.floor(st.minute);
    const { per, attacks, alerts, cum } = st.data;
    const active = attacks.filter((a) => minuteOfDay(a.start_time) <= st.minute);
    c.setOption({
      series: [
        {},
        ...TYPES.map((t) => ({ data: per[t].slice(0, m + 1).map((v, i) => [i, v]) })),
        {
          markLine: {
            data: [
              { xAxis: st.minute, label: { show: false } },
              ...alerts.filter((a) => minuteOfDay(a.detected_at) <= st.minute).map((a) => ({
                xAxis: minuteOfDay(a.detected_at), lineStyle: { color: C.sev[a.severity], width: 1.5, type: "dashed" },
                label: { show: true, formatter: SEV_ICON[a.severity], color: C.sev[a.severity], position: "end", fontSize: 11 },
              })),
            ],
          },
          markArea: {
            data: active.map((a) => [{
              xAxis: minuteOfDay(a.start_time), itemStyle: { color: "rgba(220,60,61,0.16)" },
              label: { show: true, formatter: pretty(a.attack_type), color: "#ff8a8b", fontSize: 11, position: "insideTop" },
            }, { xAxis: Math.min(st.minute, minuteOfDay(a.end_time)) }]),
          },
        },
      ],
    });
    $("#replay-clock").textContent = clockOf(st.minute);
    $("#replay-scrub").value = m;
    const now = attacks.filter((a) => minuteOfDay(a.start_time) <= st.minute && st.minute <= minuteOfDay(a.end_time));
    const fired = alerts.filter((a) => minuteOfDay(a.detected_at) <= st.minute);
    $("#replay-counters").innerHTML = `
      <div class="counter"><div class="k">Events so far</div><div class="v">${n(cum[m])}</div></div>
      <div class="counter"><div class="k">Attacks in progress</div><div class="v" style="color:${now.length ? C.sev.critical : C.text}">${now.length}</div></div>
      <div class="counter"><div class="k">Alerts fired</div><div class="v" style="color:${fired.length ? C.sev.high : C.text}">${fired.length}</div></div>`;
    const feed = $("#replay-feed");
    const ids = new Set(fired.map((a) => a.alert_id));
    if ([...st.fired].some((id) => !ids.has(id))) { st.fired = new Set(); feed.replaceChildren(); }
    if (fired.length && feed.querySelector(".empty")) feed.replaceChildren();
    for (const a of fired.sort((x, y) => d(x.detected_at) - d(y.detected_at))) {
      if (st.fired.has(a.alert_id)) continue;
      st.fired.add(a.alert_id);
      feed.prepend(alertCard(a));
    }
  }

  let last = null, raf = null, lastDraw = 0;
  function tick(t) {
    if (!st.playing) return;
    if (last != null) st.minute = Math.min(1439, st.minute + ((t - last) / 1000) * st.speed);
    last = t;
    if (t - lastDraw > 60) { draw(); lastDraw = t; }
    if (st.minute >= 1439) { draw(); pause(); return; }
    raf = requestAnimationFrame(tick);
  }
  function play() { if (st.minute >= 1439) st.minute = 0; st.playing = true; last = null; $("#replay-play").textContent = "❚❚"; $("#replay-play").classList.add("playing"); raf = requestAnimationFrame(tick); }
  function pause() { st.playing = false; cancelAnimationFrame(raf); $("#replay-play").textContent = "▶"; $("#replay-play").classList.remove("playing"); }
  $("#replay-play").onclick = () => (st.playing ? pause() : play());
  $("#replay-scrub").oninput = (e) => { st.minute = Number(e.target.value); draw(); };
  window.nwReplay = { seek: (m) => { st.minute = m; draw(); }, play, pause }; // handy for demos and screenshots
  await load();
}

// ================================================================== HEATMAP
async function initHeatmap() {
  const h = await api("/api/heatmap");
  if (!h.devices.length) { $("#chart-heatmap").innerHTML = '<div class="empty">No gold data yet. Run <code>make gold</code>.</div>'; return; }
  const start = d(h.start);
  const hours = Array.from({ length: h.hours }, (_, i) => new Date(start.getTime() + i * 3600e3).toISOString());
  const index = Object.fromEntries(h.devices.map((x, i) => [x.name, i]));
  const firstOfDept = new Set(h.devices.map((x, i) => (i === 0 || h.devices[i - 1].dept !== x.dept ? i : -1)).filter((i) => i >= 0));
  const max = Math.max(...h.cells.map((c) => c[2]));
  const cells = h.cells.map(([x, y, v]) => [x, y, Math.log10(1 + v), v]);
  const marks = h.alerts.filter((a) => a.device && index[a.device] != null).map((a) => ({
    value: [Math.floor((d(a.detected_at) - start) / 3600e3), index[a.device]],
    itemStyle: { color: C.sev[a.severity] }, alert: a,
  }));
  const state = { alerts: true };
  const render = () => chart("chart-heatmap").setOption({
    ...base,
    grid: { left: 8, right: 70, top: 10, bottom: 70, containLabel: true },
    tooltip: {
      ...tooltip, formatter: (p) => p.seriesType === "effectScatter"
        ? `<b style="color:${C.sev[p.data.alert.severity]}">${SEV_ICON[p.data.alert.severity]} ${esc(p.data.alert.detector)}</b> · ${esc(p.data.alert.entity)}<br><div style="max-width:360px;white-space:normal">${esc(p.data.alert.summary)}</div>`
        : `<b>${esc(h.devices[p.value[1]].name)}</b> · ${esc(h.devices[p.value[1]].dept)}<br>${stamp(hours[p.value[0]])}<br>${n(p.value[3])} events`,
    },
    xAxis: { ...axis, type: "category", data: hours, splitLine: { show: false },
      axisLabel: { ...axis.axisLabel, interval: 0, formatter: (v, i) => (i % 24 === 0 ? dayLabel(v) : "") } },
    yAxis: { ...axis, type: "category", data: h.devices.map((x) => x.name), inverse: true, splitLine: { show: false },
      axisLabel: { ...axis.axisLabel, interval: 0, fontWeight: 700, formatter: (v, i) => (firstOfDept.has(i) ? h.devices[i].dept : "") } },
    visualMap: {
      type: "continuous", min: 0, max: Math.log10(1 + max), dimension: 2, seriesIndex: 0, right: 0, top: "middle", itemHeight: 220,
      text: ["busy", "quiet"], textStyle: { color: C.text2 }, calculable: false,
      inRange: { color: ["#16191e", "#0f4a96", "#2370cd", "#519ced", "#b6d5f8"] },
    },
    dataZoom: [{ type: "inside", xAxisIndex: 0 }, { type: "slider", xAxisIndex: 0, height: 22, bottom: 14, borderColor: C.line, backgroundColor: "#1c1c1c", fillerColor: "rgba(51,140,237,.18)", textStyle: { color: C.text2 }, labelFormatter: (v) => dayLabel(hours[Math.round(v)] || hours[0]) }],
    series: [
      { type: "heatmap", data: cells, progressive: 0, emphasis: { itemStyle: { borderColor: "#fff", borderWidth: 1 } } },
      { type: "effectScatter", data: state.alerts ? marks : [], symbolSize: 9, z: 5, rippleEffect: { scale: 4.5, brushType: "stroke", period: 3 }, showEffectOn: "render" },
    ],
  }, true);
  const seg = $("#heatmap-mode");
  const draw = () => {
    seg.replaceChildren(...[[true, "Show alerts"], [false, "Activity only"]].map(([v, t]) => {
      const b = document.createElement("button"); b.textContent = t; b.className = state.alerts === v ? "on" : "";
      b.onclick = () => { state.alerts = v; draw(); render(); }; return b;
    }));
  };
  draw(); render();
  chart("chart-heatmap").on("click", (p) => { if (p.seriesType === "effectScatter") openAlert(p.data.alert.alert_id); });
}

// ================================================================== PIPELINE
async function initPipeline() {
  const p = await api("/api/pipeline");
  const c = p.counts;
  $("#pipeline-kpis").append(
    kpi("Raw messages landed", c.bronze, "bronze: untouched bytes", C.type.network),
    kpi("Clean events", c.events, "silver: parsed, enriched, de-duplicated", C.type.auth),
    kpi("Dead-lettered", c.dlq, "broke a data contract at the producer", C.type.dns),
    kpi("Quarantined", c.quarantined, c.quarantined === 0 ? "nothing: bad messages never reach Spark" : c.quarantined == null ? "" : "failed parsing in Spark", C.type.file),
    kpi("Removed in between", c.bronze != null && c.events != null ? c.bronze - c.events : null, "dead letters + duplicates", C.text3),
  );
  const hours = [...new Set(p.volume.map((r) => r.hour))].sort();
  const pos = Object.fromEntries(hours.map((h, i) => [h, i]));
  const per = Object.fromEntries(TYPES.map((t) => [t, new Array(hours.length).fill(0)]));
  for (const r of p.volume) if (per[r.event_type]) per[r.event_type][pos[r.hour]] = r.events;
  $("#volume-legend").innerHTML = TYPES.map((t) => `<span><i style="background:${C.type[t]}"></i>${t}</span>`).join("");
  const scoredFrom = hours.findIndex((h) => h >= "2026-12-07");
  chart("chart-volume").setOption({
    ...base, grid: { left: 8, right: 12, top: 16, bottom: 28, containLabel: true },
    tooltip: { ...tooltip, trigger: "axis", formatter: (ps) => `${stamp(hours[ps[0].dataIndex])}<br>` + ps.map((x) => `${x.marker}${x.seriesName} ${n(x.value)}`).join("<br>") },
    xAxis: { ...axis, type: "category", data: hours, boundaryGap: false, splitLine: { show: false }, axisLabel: { ...axis.axisLabel, interval: 0, formatter: (v, i) => (i % 24 === 0 ? dayLabel(v) : "") } },
    yAxis: { ...axis, type: "value" },
    series: TYPES.map((t, i) => ({
      name: t, type: "line", stack: "v", symbol: "none", data: per[t], lineStyle: { width: 1.5, color: C.type[t] }, areaStyle: { color: C.type[t], opacity: 0.5 },
      markArea: i === 0 && scoredFrom >= 0 ? { silent: true, itemStyle: { color: "rgba(255,255,255,0.04)" }, label: { color: C.text2, position: "insideTop" }, data: [[{ xAxis: hours[scoredFrom], name: "scored days" }, { xAxis: hours[hours.length - 1] }]] } : undefined,
    })),
  });
  chart("chart-versions").setOption({
    ...base, grid: { left: 8, right: 12, top: 30, bottom: 24, containLabel: true },
    legend: { top: 0, left: 0, textStyle: { color: C.text2 } },
    tooltip: { ...tooltip, trigger: "axis" },
    xAxis: { ...axis, type: "category", data: p.versions.map((r) => hhmm(r.hour)), splitLine: { show: false } },
    yAxis: { ...axis, type: "value" },
    series: [
      { name: "v1", type: "bar", stack: "v", data: p.versions.map((r) => r.v1), itemStyle: { color: C.type.network, borderRadius: 3 }, barWidth: "62%" },
      { name: "v2 (+ app_protocol)", type: "bar", stack: "v", data: p.versions.map((r) => r.v2), itemStyle: { color: C.type.dns, borderRadius: 3 } },
    ],
  });
  $("#storage").innerHTML = p.storage.length
    ? `<table><thead><tr><th>Table</th><th class="num">Data files</th><th class="num">Size</th><th class="num">Snapshots</th></tr></thead><tbody>${
      p.storage.map((s) => `<tr><td class="mono">lake.${esc(s.table)}</td><td class="num">${n(s.data_files)}</td><td class="num">${bytes(s.bytes)}</td><td class="num">${n(s.snapshots)}</td></tr>`).join("")}</tbody></table>`
    : '<div class="empty">Iceberg metadata tables are read through Trino.</div>';
}

// ------------------------------------------------------------------ go
loadStatus().catch(showError);
route();
