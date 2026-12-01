# Tapedeck Stock

Real-time crypto market-data analytics with **C#/.NET** and **Apache Kafka**. Live trades stream in from
public exchange WebSockets, get normalized into one event format, and flow through Kafka to independent
services: candles, order books, alerts, paper trading and a live dashboard. Kafka keeps the stream, so any
of it can be rewound and replayed. Paper trading only: no real orders, no real money.

## Progress

| Milestone | Status | What it adds |
|---|---|---|
| 0. Data-source spike | ✅ done | [`spikes/FeedProbe`](spikes/FeedProbe/README.md): measured the Coinbase and Kraken feeds |
| 1. Ingest → Kafka | ✅ done | Coinbase trades → normalized `TradeEvent` → Kafka topic `md.trades.v1` |
| **2. Candles** | ✅ **done** | Event-time OHLCV candles (1s/1m/5m/1h) with watermarks and late-trade corrections → `md.candles.v1` → Postgres |
| **3. Live dashboard** | ✅ **done** | Web page with a live candle chart, trade tape and tickers over SignalR |
| 4. Second exchange + order books | next | Kraken; order-book reconstruction with resync |
| 5. Alerts | | Volume spikes, large trades, cross-exchange divergence |
| 6. Paper trading + replay | | Strategy engine; deterministic backtests |
| 7. Observability + load test | | Throughput, latency and lag dashboards |

## How data flows today

```
Coinbase WebSocket
      │
      ▼
[Tapedeck.Ingestor] ── normalize, gap check, dedupe ──► Kafka md.trades.v1  (key = symbol)
                                                             │
                     ┌───────────────────────────────────────┼──────────────────────────────┐
                     ▼  group "tapedeck-candles"             │                              ▼  manual assignment, from "now"
   [Tapedeck.Candles: CandleAggregatorService]               │                   [Tapedeck.Dashboard: MarketStreamService]
     event-time windows, watermarks, late corrections        │                     ├─ "trade"   ─┐
                     │                                        │                     ├─ "candle"  ─┼─► SignalR ─► browser
                     ▼                                        │                     └─ "tickers" ─┘
             Kafka md.candles.v1 ────────────────────────────┼─────────────────────────┘
                     │                                        │
                     ▼  group "tapedeck-candle-store"        │
   [Tapedeck.Candles: CandleStoreService]                     │
     batch upsert, commit after write                         │
                     │                                        │
                     ▼                                        │
       Postgres/TimescaleDB "candles" ◄── GET /api/candles ── [Dashboard REST] (history on page load)
```

Each arrow out of Kafka is an **independent reader**. The dashboard, the aggregator and the store each
read at their own pace. A slow database never slows the chart, and any of them can restart and catch up.

### The two event types

`md.trades.v1`, one per trade (key `BTC-USD`):

```json
{"exchange":"coinbase","symbol":"BTC-USD","tradeId":"1152806633","price":59248.46,"size":0.00000004,
 "side":"sell","eventTime":"2026-12-01T01:49:56.956645+00:00","ingestTime":"2026-12-01T01:49:57.02+00:00"}
```

`md.candles.v1`, published every time a candle changes (key `BTC-USD`):

```json
{"exchange":"coinbase","symbol":"BTC-USD","interval":"1m","openTime":"2026-12-01T02:31:00+00:00",
 "closeTime":"2026-12-01T02:32:00+00:00","open":60283.3,"high":60310.43,"low":60241.77,"close":60251.82,
 "volume":8.32,"buyVolume":4.1,"tradeCount":420,"isFinal":true}
```

A candle's lifecycle is: **live** updates while its window is open, then **final** once the watermark
passes its end, then possibly **corrected** by a late trade. Readers keep the version with the most trades,
preferring final over live (`CandleEvent.Supersedes`), so receiving the same update twice is harmless.

## Key ideas in Milestone 2 (candles)

| Idea | In this code |
|---|---|
| **Event time** | A trade goes into the window of *when it happened* (`eventTime`), not when it arrived. Out-of-order trades still land in the right candle, and the earliest trade by time is the open. |
| **Watermark** | Per symbol: the newest trade time minus 2 s ("everything before this has arrived"). It only moves forward. A window becomes **final** when the watermark passes its end. |
| **Allowed lateness** | A final window stays in memory 30 s longer. A late trade within that time **corrects** it (re-published). After that, a trade is **dropped** and counted as "too late". |
| **Idle symbols** | A quiet symbol's watermark would never move, so its last candle would never close. In live mode, once a partition is caught up, the wall clock also pushes watermarks to `now − 5 s`. This is off for replay, which must depend on event time only. |
| **State rebuilt from Kafka** | Candle state lives in memory. On startup the aggregator seeks back by time to the start of the oldest window that can still change (the current hour, minus lateness) and replays it. No external state store is needed. |
| **Idempotent writes** | The store commits Kafka offsets only *after* the database write, and the upsert ignores versions that don't supersede the stored row. Reprocessing is harmless: at-least-once delivery gives an exactly-once result. |
| **Deterministic** | `CandleAggregator` has no clock and no I/O. The same trades in the same order give the same candles, which is tested. |

## Key ideas in Milestone 3 (dashboard)

| Idea | In this code |
|---|---|
| **Push, not poll** | SignalR keeps a WebSocket to each browser. The server sends `trade` and `candle` the moment Kafka delivers them, and `tickers` twice a second. |
| **Groups** | A browser joins the group for the symbol it shows, so it only receives that symbol's trades and candles. |
| **History + live** | On load, the page subscribes first, then fetches history from Postgres (`/api/candles`). Updates arriving during the fetch merge using the same "supersedes" rule. |
| **Manual assignment** | The dashboard reads every partition from the end and never commits. Each dashboard instance sees everything new, and none of them takes partitions from the others. |
| **Render batching** | Many updates per frame trigger one chart redraw (`requestAnimationFrame`). |
| **Latency on screen** | The header shows the median time from the Ingestor receiving a trade to the page showing it (same machine, same clock). Measured: about 15–20 ms. |

## Repository layout

| Path | What it is |
|---|---|
| `Tapedeck.slnx` | Solution file; open it in Visual Studio / Rider, or use `dotnet build` / `dotnet test` |
| `Directory.Build.props` | Settings shared by every project (target framework, nullable, warnings as errors) |
| `nuget.config` | Package source (nuget.org), so restore works on any machine |
| `docker-compose.yml` | Kafka (KRaft), topic creation, Kafka UI, Postgres + TimescaleDB |
| `infra/postgres/init.sql` | Creates the `candles` hypertable on the first database start |
| `src/Tapedeck.Contracts` | Event types on Kafka (`TradeEvent`, `CandleEvent`), intervals, topic names, JSON format |
| `src/Tapedeck.Streaming` | Shared Kafka building blocks: settings, (de)serialization, duplicate filter |
| `src/Tapedeck.Ingestor` | Worker service: exchange WebSocket → `md.trades.v1` |
| `src/Tapedeck.Candles` | Worker service: `md.trades.v1` → candles → `md.candles.v1` → Postgres |
| `src/Tapedeck.Dashboard` | ASP.NET Core: web page, REST API, SignalR hub |
| `tests/Tapedeck.Ingestor.Tests` | Ingestor unit tests, including a real recorded Coinbase feed in `Fixtures/` |
| `tests/Tapedeck.Candles.Tests` | Candle engine tests: OHLCV, event time, watermarks, lateness, determinism |
| `spikes/FeedProbe` | Milestone 0 measurement tool (kept as is) |

**`src/Tapedeck.Ingestor`**

| File | Responsibility |
|---|---|
| `Program.cs`, `appsettings.json` | Wiring and settings (exchange, symbols, Kafka) |
| `IngestorWorker.cs` | Pipeline: parse → check sequence → drop duplicates → publish |
| `Connection/ExchangeConnection.cs` | WebSocket lifecycle: connect, subscribe, receive, reconnect with backoff, silence timeout |
| `Exchanges/IExchangeAdapter.cs`, `CoinbaseAdapter.cs` | Exchange-specific parsing and normalization |
| `Pipeline/SequenceGapDetector.cs` | Detects lost messages from the exchange's counter |
| `Publishing/KafkaTradePublisher.cs` | Idempotent Kafka producer |
| `IngestorStats.cs` | Counters and the 10-second status line |

**`src/Tapedeck.Candles`**

| File | Responsibility |
|---|---|
| `Program.cs`, `appsettings.json` | Wiring and settings (lateness, watermark lag, publish rate, Postgres) |
| `Aggregation/CandleAggregator.cs` | The engine: windows, watermarks, finalization, corrections, eviction |
| `Aggregation/CandleState.cs` | One candle being built (OHLCV maths) |
| `CandleAggregatorService.cs` | Kafka in/out; one aggregator per partition; rebuild-by-seek on assignment; idle watermark |
| `Storage/CandleStoreService.cs` | Second consumer: batches candles, writes, then commits |
| `Storage/CandleWriter.cs` | Batch upsert with the "supersedes" guard in SQL |
| `CandlesStats.cs` | Counters and the 10-second status line |

**`src/Tapedeck.Dashboard`**

| File | Responsibility |
|---|---|
| `Program.cs` | Wiring, static files, REST endpoints, SignalR hub route |
| `MarketStreamService.cs` | Kafka → SignalR: pushes trades and candles to groups, tickers to everyone |
| `MarketHub.cs` | SignalR hub: `Subscribe` / `Unsubscribe` to a symbol |
| `MarketState.cs` | Recent trades and last prices in memory |
| `CandleQueries.cs` | Reads candle history from Postgres |
| `wwwroot/index.html`, `app.css`, `app.js` | The page: chart (Lightweight Charts), trade tape, tickers |

## Run it

**Requirements:** .NET SDK 9 or 10, and Docker Desktop (running).

**1. Start the infrastructure** (from the repo root):

```powershell
docker compose up -d
```

This starts Kafka and Postgres, creates the topics and the table, and starts the Kafka UI. The first run
downloads the images.

**2. Start the three services, each in its own terminal:**

```powershell
dotnet run --project src/Tapedeck.Ingestor
```

```powershell
dotnet run --project src/Tapedeck.Candles
```

```powershell
dotnet run --project src/Tapedeck.Dashboard
```

**3. Open the dashboard:** <http://localhost:5080>

Pick a symbol from the ticker row and an interval (1s / 1m / 5m / 1h). The trade tape and the current
candle update live.

**Other places to look**

| What | Where |
|---|---|
| Kafka topics, messages and consumer lag | <http://localhost:8080> |
| Status lines | each service's terminal, every 10 s |
| Stored candles | `docker compose exec postgres psql -U tapedeck -c "SELECT * FROM candles ORDER BY open_time DESC LIMIT 5"` |

**Run the tests:**

```powershell
dotnet test
```

**Stop:** Ctrl+C in each terminal, then `docker compose down` (keeps data) or `docker compose down -v` (deletes it).

## Design decisions so far

| Decision | Why |
|---|---|
| Kafka key = symbol | All events of one symbol go to one partition, so they stay in order |
| Kafka timestamp = event time | Consumers can seek by "when it happened"; the candle rebuild depends on it |
| Idempotent producers, `acks=all` | Retries never duplicate or reorder messages inside Kafka |
| `decimal` everywhere for prices and sizes | No floating-point rounding, which matters for exact replay |
| Candle state in memory, rebuilt from Kafka | No extra state store; Kafka retention already holds the input |
| Candle updates published every 100 ms (coalesced) | Live chart without one message per trade per interval |
| Postgres + TimescaleDB for history | Plain SQL, upserts, time-partitioned storage |
| Plain JS + Lightweight Charts, no frontend build | The page is small; the focus of the project is the backend |
| JSON on the wire | Readable in the Kafka UI. Protobuf/Avro with a schema registry is still open; only `ContractsJson.cs` would change |
| Topics created by `kafka-init`, auto-create off | A typo in a topic name fails loudly |

**Verified against live data:** Coinbase's `sequence_num` counts every message on a connection and restarts
at 0. Coinbase's `side` is the maker side, so the adapter inverts it.

## Known limits

- **Lost exchange messages are detected, not recovered.** Backfilling from Coinbase's REST API is a later improvement.
- **The Ingestor's duplicate filter is in memory.** After an Ingestor restart, Coinbase's snapshot can re-publish recent trades. The candle aggregator drops them by trade id, but other future consumers must also deduplicate.
- **A partial first hour after a fresh start:** history begins when the first trades were ingested, so the first 1h/5m candles only contain what was captured.
- **The idle watermark assumes roughly synced clocks.** It uses `now − 5 s`; this machine ran about 0.6 s behind Coinbase.
- **Dashboard instances are not shared state:** each keeps its own recent trades, which is fine for one machine.
- **The chart and SignalR client libraries load from public CDNs**, so the page needs internet access.
