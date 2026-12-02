// Tapedeck dashboard. Plain JavaScript, no build step.
//
// Data flow:
//   on load / symbol or interval change:  GET /api/candles (history) + GET /api/trades (recent tape)
//   then live over SignalR (/hubs/market): "candle", "trade", "depth" for the selected symbol;
//   "tickers" (prices, best bid/ask) and "alert" for everyone
//
// Candles can arrive several times (live updates, then final, then corrections). We keep one bar per
// window and only replace it with a version that "supersedes" it — the same rule as CandleEvent.Supersedes
// on the server — so duplicates and out-of-order updates are harmless.
"use strict";

const MAX_BARS = 2000;
const MAX_TAPE_ROWS = 80;
const BOOK_ROWS = 12;     // levels shown per side
const MAX_ALERTS = 100;

const state = {
  exchange: "coinbase",
  symbol: "BTC-USD",
  interval: "1m",
  bars: new Map(),       // openTime (ms) -> candle
  lastRenderedTime: 0,   // newest bar time already drawn
  needsFullRender: false,
  pendingRender: false,
  latencies: [],         // recent ingest→screen delays in ms
  lastPrices: new Map(), // "exchange:symbol" -> price, for up/down colouring
  tickers: new Map(),    // "exchange:symbol" -> latest ticker
  depth: null,           // latest order book for the selected symbol
  pendingDepth: false,
  alerts: [],            // newest first
  alertFilter: "all",
};

const el = {
  chart: document.getElementById("chart"),
  title: document.getElementById("title"),
  exchange: document.getElementById("exchange"),
  legend: document.getElementById("legend"),
  candleState: document.getElementById("candle-state"),
  tape: document.getElementById("tape"),
  tickers: document.getElementById("tickers"),
  intervals: document.getElementById("intervals"),
  latency: document.getElementById("latency"),
  connection: document.getElementById("connection"),
  venues: document.getElementById("venues"),
  book: document.getElementById("book"),
  bookStatus: document.getElementById("book-status"),
  alerts: document.getElementById("alerts"),
  alertsEmpty: document.getElementById("alerts-empty"),
  alertFilter: document.getElementById("alert-filter"),
};

// ---------- Chart ----------

const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

const chart = LightweightCharts.createChart(el.chart, {
  autoSize: true,
  layout: { background: { color: "transparent" }, textColor: css("--muted"), fontFamily: "ui-monospace, Consolas, monospace" },
  grid: { vertLines: { color: css("--grid") }, horzLines: { color: css("--grid") } },
  rightPriceScale: { borderColor: css("--border") },
  timeScale: { borderColor: css("--border"), timeVisible: true, secondsVisible: false },
  crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
});

const candleSeries = chart.addCandlestickSeries({
  upColor: css("--up"), downColor: css("--down"), borderVisible: false,
  wickUpColor: css("--up"), wickDownColor: css("--down"),
});
candleSeries.priceScale().applyOptions({ scaleMargins: { top: 0.08, bottom: 0.26 } });

const volumeSeries = chart.addHistogramSeries({ priceFormat: { type: "volume" }, priceScaleId: "" });
volumeSeries.priceScale().applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } });

// The chart library shows UTC; shift times so the axis reads in the viewer's local time.
const toChartTime = (ms) => Math.floor(ms / 1000) - new Date(ms).getTimezoneOffset() * 60;

function toBar(c) {
  const time = toChartTime(Date.parse(c.openTime));
  return {
    candle: { time, open: c.open, high: c.high, low: c.low, close: c.close },
    volume: { time, value: c.volume, color: c.close >= c.open ? css("--up-bg") : css("--down-bg") },
  };
}

function supersedes(a, b) {
  return a.tradeCount > b.tradeCount || (a.tradeCount === b.tradeCount && a.isFinal && !b.isFinal);
}

function applyCandle(c) {
  if (c.exchange !== state.exchange || c.symbol !== state.symbol || c.interval !== state.interval) return;
  const key = Date.parse(c.openTime);
  const existing = state.bars.get(key);
  if (existing && !supersedes(c, existing)) return;

  state.bars.set(key, c);
  // Updating an older bar (a late correction) needs a full redraw; the newest bar can be patched in place.
  if (key < state.lastRenderedTime) state.needsFullRender = true;
  scheduleRender();
}

function scheduleRender() {
  if (state.pendingRender) return;
  state.pendingRender = true;
  requestAnimationFrame(render); // many updates per frame → one redraw
}

function render() {
  state.pendingRender = false;
  if (state.bars.size > MAX_BARS) {
    const keys = [...state.bars.keys()].sort((a, b) => a - b);
    for (const k of keys.slice(0, state.bars.size - MAX_BARS)) state.bars.delete(k);
    state.needsFullRender = true;
  }

  const sorted = [...state.bars.entries()].sort((a, b) => a[0] - b[0]);
  if (state.needsFullRender || state.lastRenderedTime === 0) {
    const bars = sorted.map(([, c]) => toBar(c));
    candleSeries.setData(bars.map((b) => b.candle));
    volumeSeries.setData(bars.map((b) => b.volume));
    state.needsFullRender = false;
  } else {
    for (const [key, c] of sorted) {
      if (key < state.lastRenderedTime) continue;
      const b = toBar(c);
      candleSeries.update(b.candle);
      volumeSeries.update(b.volume);
    }
  }
  if (sorted.length) state.lastRenderedTime = sorted[sorted.length - 1][0];
  updatePriceFormat(sorted);
  updateLegend(sorted.length ? sorted[sorted.length - 1][1] : null);
}

function decimalsFor(price) {
  if (price >= 1) return 2;
  if (price >= 0.01) return 4;
  return 6;
}

let currentDecimals = -1;
function updatePriceFormat(sorted) {
  if (!sorted.length) return;
  const d = decimalsFor(sorted[sorted.length - 1][1].close);
  if (d === currentDecimals) return;
  currentDecimals = d;
  candleSeries.applyOptions({ priceFormat: { type: "price", precision: d, minMove: 1 / 10 ** d } });
}

const fmt = (n, d) => Number(n).toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d });
// Crypto sizes can be tiny (0.00000004 BTC): show up to 8 decimals so they never round to 0.
const fmtSize = (n) => Number(n).toLocaleString(undefined, { maximumFractionDigits: 8 });

function updateLegend(c) {
  if (!c) {
    el.legend.textContent = "";
    el.candleState.textContent = "no candles yet for this interval";
    return;
  }
  const d = decimalsFor(c.close);
  const change = c.open ? ((c.close - c.open) / c.open) * 100 : 0;
  el.legend.innerHTML =
    `<span>O <b>${fmt(c.open, d)}</b></span><span>H <b>${fmt(c.high, d)}</b></span>` +
    `<span>L <b>${fmt(c.low, d)}</b></span><span>C <b>${fmt(c.close, d)}</b></span>` +
    `<span>Vol <b>${fmtSize(c.volume)}</b></span><span>trades <b>${c.tradeCount}</b></span>` +
    `<span style="color:${change >= 0 ? css("--up") : css("--down")}">${change >= 0 ? "+" : ""}${change.toFixed(2)}%</span>`;
  const opened = new Date(c.openTime).toLocaleTimeString();
  el.candleState.textContent = c.isFinal
    ? `candle ${opened} · final`
    : `candle ${opened} · live (updates until the window closes and the watermark passes it)`;
}

chart.subscribeCrosshairMove((param) => {
  if (!param.time) { render(); return; }
  for (const c of state.bars.values()) {
    if (toChartTime(Date.parse(c.openTime)) === param.time) { updateLegend(c); return; }
  }
});

// ---------- Trade tape ----------

function addTrade(t, fresh) {
  const li = document.createElement("li");
  li.className = `${t.side}${fresh ? " fresh" : ""}`;
  const time = new Date(t.eventTime);
  const ms = String(time.getMilliseconds()).padStart(3, "0");
  li.innerHTML =
    `<span class="t">${time.toLocaleTimeString(undefined, { hour12: false })}.${ms}</span>` +
    `<span class="p">${fmt(t.price, decimalsFor(t.price))}</span>` +
    `<span class="s">${fmtSize(t.size)}</span>`;
  el.tape.prepend(li);
  while (el.tape.children.length > MAX_TAPE_ROWS) el.tape.lastElementChild.remove();
}

function recordLatency(t) {
  state.latencies.push(Date.now() - Date.parse(t.ingestTime));
  if (state.latencies.length > 100) state.latencies.shift();
  const sorted = [...state.latencies].sort((a, b) => a - b);
  el.latency.textContent = `${sorted[Math.floor(sorted.length / 2)]} ms`;
}

// ---------- Tickers ----------

function renderTickers(list) {
  for (const t of list) {
    const key = `${t.exchange}:${t.symbol}`;
    let btn = el.tickers.querySelector(`[data-key="${CSS.escape(key)}"]`);
    if (!btn) {
      btn = document.createElement("button");
      btn.className = "ticker";
      btn.dataset.key = key;
      btn.innerHTML = `<span class="sym"></span><span class="ex"></span><span class="px"></span><span class="rate"></span>`;
      btn.querySelector(".sym").textContent = t.symbol;
      btn.querySelector(".ex").textContent = t.exchange;
      btn.addEventListener("click", () => selectStream(t.exchange, t.symbol));
      el.tickers.append(btn);
    }
    const px = btn.querySelector(".px");
    const previous = state.lastPrices.get(key);
    if (previous !== undefined && previous !== t.price) px.className = `px ${t.price > previous ? "up" : "down"}`;
    state.lastPrices.set(key, t.price);
    px.textContent = fmt(t.price, decimalsFor(t.price));
    btn.querySelector(".rate").textContent =
      `${t.tradesPerMinute} trades/min` + (t.spreadBps != null ? ` · spread ${Number(t.spreadBps).toFixed(1)} bp` : "");
    state.tickers.set(key, t);
    btn.setAttribute("aria-pressed", String(t.exchange === state.exchange && t.symbol === state.symbol));
  }
  updateVenues();
}

// The same symbol on other exchanges: their mid price, and how far it is from this exchange's (in basis points).
function updateVenues() {
  const here = state.tickers.get(`${state.exchange}:${state.symbol}`);
  const others = [...state.tickers.values()].filter((t) => t.symbol === state.symbol && t.exchange !== state.exchange && t.mid != null);
  if (!here?.mid || !others.length) { el.venues.textContent = ""; return; }
  el.venues.innerHTML = others.map((t) => {
    const bps = ((t.mid - here.mid) / here.mid) * 10000;
    return `${t.exchange} <b>${fmt(t.mid, decimalsFor(t.mid))}</b> (${bps >= 0 ? "+" : ""}${bps.toFixed(1)} bp)`;
  }).join(" · ");
}

// ---------- Order book ----------

// Book sizes: 4 decimals is plenty to compare levels at a glance.
const fmtBook = (n) => Number(n).toLocaleString(undefined, { maximumFractionDigits: 4 });

function applyDepth(d) {
  if (d.exchange !== state.exchange || d.symbol !== state.symbol) return;
  state.depth = d;
  if (state.pendingDepth) return;
  state.pendingDepth = true;
  requestAnimationFrame(renderDepth);
}

function renderDepth() {
  state.pendingDepth = false;
  const d = state.depth;
  if (!d) { el.book.replaceChildren(); el.bookStatus.textContent = "waiting…"; return; }

  el.book.classList.toggle("stale", !d.inSync);
  el.bookStatus.textContent = d.inSync ? `top ${BOOK_ROWS} · in sync` : "resyncing…";
  if (!d.inSync) return; // keep the last good picture, dimmed

  const asks = d.asks.slice(0, BOOK_ROWS);
  const bids = d.bids.slice(0, BOOK_ROWS);
  const cumulative = (levels) => { let total = 0; return levels.map((l) => (total += l.size)); };
  const askTotals = cumulative(asks);
  const bidTotals = cumulative(bids);
  const max = Math.max(askTotals.at(-1) ?? 0, bidTotals.at(-1) ?? 0) || 1;
  const pd = decimalsFor((asks[0] ?? bids[0])?.price ?? 1);

  const row = (side, l, total) =>
    `<div class="row ${side}"><div class="bar" style="width:${((total / max) * 100).toFixed(1)}%"></div>` +
    `<span class="p">${fmt(l.price, pd)}</span><span>${fmtBook(l.size)}</span><span>${fmtBook(total)}</span></div>`;

  let html = "";
  for (let i = asks.length - 1; i >= 0; i--) html += row("ask", asks[i], askTotals[i]); // best ask nearest the middle
  if (asks.length && bids.length) {
    const spread = asks[0].price - bids[0].price;
    const mid = (asks[0].price + bids[0].price) / 2;
    html += `<div class="spread"><span>spread <b>${fmt(spread, pd)}</b> (${((spread / mid) * 10000).toFixed(1)} bp)</span><span>mid <b>${fmt(mid, pd)}</b></span></div>`;
  }
  for (let i = 0; i < bids.length; i++) html += row("bid", bids[i], bidTotals[i]);
  el.book.innerHTML = html; // numbers only, built here
}

// ---------- Alerts ----------

function addAlert(a, fresh) {
  if (state.alerts.some((x) => x.alertId === a.alertId)) return;
  state.alerts.unshift(a);
  state.alerts.sort((x, y) => Date.parse(y.time) - Date.parse(x.time));
  if (state.alerts.length > MAX_ALERTS) state.alerts.length = MAX_ALERTS;
  renderAlerts(fresh ? a.alertId : null);
}

function renderAlerts(freshId) {
  const shown = state.alerts.filter((a) => state.alertFilter === "all" || a.symbol === state.symbol || a.symbol === "*");
  el.alerts.replaceChildren(...shown.map((a) => {
    const li = document.createElement("li");
    li.className = `${a.severity}${a.alertId === freshId ? " fresh" : ""}`;
    const time = document.createElement("time");
    time.dateTime = a.time;
    time.textContent = new Date(a.time).toLocaleTimeString(undefined, { hour12: false });
    const text = document.createElement("span");
    const rule = document.createElement("span");
    rule.className = "rule";
    rule.textContent = a.rule.replace("_", " ");
    text.append(rule, document.createTextNode(a.message)); // text, never HTML
    const dot = document.createElement("span");
    dot.className = "dot";
    dot.title = a.severity;
    li.append(dot, time, text);
    return li;
  }));
  el.alertsEmpty.hidden = shown.length > 0;
}

el.alertFilter.addEventListener("click", (e) => {
  const filter = e.target.closest("button")?.dataset.filter;
  if (!filter) return;
  state.alertFilter = filter;
  for (const b of el.alertFilter.querySelectorAll("button")) b.setAttribute("aria-pressed", String(b.dataset.filter === filter));
  renderAlerts(null);
});

// ---------- Loading and switching ----------

async function getJson(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url}: ${response.status}`);
  return response.json();
}

async function loadAlerts() {
  for (const a of (await getJson("/api/alerts?limit=100")).reverse()) addAlert(a, false);
}

async function loadHistory() {
  const q = `exchange=${encodeURIComponent(state.exchange)}&symbol=${encodeURIComponent(state.symbol)}`;
  const [candles, trades, depth] = await Promise.all([
    getJson(`/api/candles?${q}&interval=${state.interval}&limit=500`),
    getJson(`/api/trades?${q}&limit=${MAX_TAPE_ROWS}`),
    fetch(`/api/depth?${q}`).then((r) => (r.status === 200 ? r.json() : null)),
  ]);
  if (depth) applyDepth(depth);
  for (const c of candles) applyCandle(c);
  el.tape.replaceChildren();
  for (const t of trades.reverse()) addTrade(t, false);
  state.needsFullRender = true;
  scheduleRender();
  chart.timeScale().scrollToRealTime();
}

function resetChart() {
  state.bars.clear();
  state.lastRenderedTime = 0;
  currentDecimals = -1;
  candleSeries.setData([]);
  volumeSeries.setData([]);
  chart.applyOptions({ timeScale: { secondsVisible: state.interval === "1s" } });
  updateLegend(null);
}

function updateHeading() {
  el.title.textContent = state.symbol;
  el.exchange.textContent = state.exchange;
  document.title = `${state.symbol} · Tapedeck`;
  for (const b of el.intervals.querySelectorAll("button")) b.setAttribute("aria-pressed", String(b.dataset.interval === state.interval));
  for (const b of el.tickers.querySelectorAll(".ticker"))
    b.setAttribute("aria-pressed", String(b.dataset.key === `${state.exchange}:${state.symbol}`));
}

async function selectStream(exchange, symbol) {
  if (exchange === state.exchange && symbol === state.symbol) return;
  if (connection.state === signalR.HubConnectionState.Connected)
    await connection.invoke("Unsubscribe", state.exchange, state.symbol);
  state.exchange = exchange;
  state.symbol = symbol;
  state.depth = null;
  renderDepth();
  remember();
  resetChart();
  updateHeading();
  updateVenues();
  renderAlerts(null);
  if (connection.state === signalR.HubConnectionState.Connected)
    await connection.invoke("Subscribe", state.exchange, state.symbol);
  await loadHistory();
}

async function selectInterval(interval) {
  if (interval === state.interval) return;
  state.interval = interval;
  remember();
  resetChart();
  updateHeading();
  await loadHistory();
}

el.intervals.addEventListener("click", (e) => {
  const interval = e.target.closest("button")?.dataset.interval;
  if (interval) selectInterval(interval).catch(console.error);
});

// Remember the last symbol and interval for this browser only.
function remember() {
  try { localStorage.setItem("tapedeck", JSON.stringify({ exchange: state.exchange, symbol: state.symbol, interval: state.interval })); }
  catch { /* storage unavailable: fine */ }
}
try {
  const saved = JSON.parse(localStorage.getItem("tapedeck") ?? "null");
  if (saved?.symbol) Object.assign(state, { exchange: saved.exchange, symbol: saved.symbol, interval: saved.interval ?? state.interval });
} catch { /* ignore */ }

// ---------- Live connection ----------

const connection = new signalR.HubConnectionBuilder()
  .withUrl("/hubs/market")
  .withAutomaticReconnect()
  .build();

connection.on("candle", applyCandle);
connection.on("trade", (t) => {
  if (t.exchange !== state.exchange || t.symbol !== state.symbol) return;
  addTrade(t, true);
  recordLatency(t);
});
connection.on("tickers", renderTickers);
connection.on("depth", applyDepth);
connection.on("alert", (a) => addAlert(a, true));

const setConnection = (s) => { el.connection.dataset.state = s; el.connection.textContent = s; };
connection.onreconnecting(() => setConnection("reconnecting"));
connection.onclose(() => setConnection("offline"));
connection.onreconnected(async () => {
  setConnection("live");
  // Group memberships are lost on reconnect, and updates may have been missed: subscribe and reload.
  await connection.invoke("Subscribe", state.exchange, state.symbol);
  resetChart();
  await loadHistory();
});

async function start() {
  updateHeading();
  try {
    await connection.start();
    setConnection("live");
    await connection.invoke("Subscribe", state.exchange, state.symbol); // subscribe first, so nothing is missed while history loads
  } catch (err) {
    console.error(err);
    setConnection("offline");
  }
  await Promise.all([loadHistory(), loadAlerts()]).catch(console.error);
}

start();
