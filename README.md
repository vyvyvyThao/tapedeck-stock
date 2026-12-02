# Tapedeck Stock

Real-time crypto market-data analytics with **C#/.NET** and **Apache Kafka**. Live trades and order books
stream in from public exchange WebSockets (Coinbase and Kraken), get normalized into one event format, and
flow through Kafka to independent services: candles, order books, alerts and a live dashboard. Kafka keeps
the stream, so any of it can be rewound and replayed. Paper trading only: no real orders, no real money.

## Progress

| Milestone | Status | What it adds |
|---|---|---|
| 0. Data-source spike | ✅ done | [`spikes/FeedProbe`](spikes/FeedProbe/README.md): measured the Coinbase and Kraken feeds |
| 1. Ingest → Kafka | ✅ done | Coinbase trades → normalized `TradeEvent` → `md.trades.v1` |
| 2. Candles | ✅ done | Event-time OHLCV candles (1s/1m/5m/1h) with watermarks and late corrections → `md.candles.v1` → Postgres |
| 3. Live dashboard | ✅ done | Candle chart, trade tape and tickers over SignalR |
| **4. Second exchange + order books** | ✅ **done** | Kraken; verified order books → `md.book.v1`; Books service rebuilds and validates them → `md.quotes.v1`, `md.depth.v1` |
| **5. Alerts** | ✅ **done** | Alerts service: large trades, volume spikes, cross-exchange price gaps, silent feeds → `alerts.v1` → dashboard |
| 6. Paper trading + replay | next | Strategy engine; deterministic backtests |
| 7. Observability + load test | | Throughput, latency and lag dashboards |

## How data flows today

```
 Coinbase WebSocket            Kraken WebSocket
 (market_trades, level2)       (trade, book depth 100)
          └──────────┬────────────────┘
                     ▼
            [Tapedeck.Ingestor]  one pipeline per exchange: normalize, gap/checksum check, dedupe
                     │
        ┌────────────┴──────────────────┐
        ▼                               ▼
  md.trades.v1                     md.book.v1  (top-50 snapshots + deltas, keyframe every 10 s)
   │      │                             │
   │      ▼                             ▼
   │  [Tapedeck.Candles]          [Tapedeck.Books]  rebuild + validate every book
   │   aggregator → md.candles.v1      ├─► md.quotes.v1  (best bid/ask, ≤10/s per book)
   │   store → Postgres                └─► md.depth.v1   (top 20 levels, ≤4/s, compacted)
   │      │                                 │
   ▼      ▼                                 ▼
 [Tapedeck.Alerts]  trades + candles + quotes → 4 rules → alerts.v1
                     │
                     ▼
 [Tapedeck.Dashboard]  reads trades, candles, quotes, depth, alerts → SignalR → browser
                       + Postgres for candle history
```

Every arrow out of Kafka is an **independent reader** with its own position. A slow database never slows
the chart, a crashed Alerts service doesn't affect candles, and each one catches up on its own after a restart.

### Event types on Kafka

| Topic | Event | Key | Producer → main readers |
|---|---|---|---|
| `md.trades.v1` | `TradeEvent`: one trade | symbol | Ingestor → Candles, Alerts, Dashboard |
| `md.book.v1` | `BookEvent`: snapshot or delta of the top 50 levels | symbol | Ingestor → Books |
| `md.candles.v1` | `CandleEvent`: live, final or corrected candle | symbol | Candles → candle store, Alerts, Dashboard |
| `md.quotes.v1` | `QuoteEvent`: best bid/ask, mid, spread | symbol | Books → Alerts, Dashboard |
| `md.depth.v1` | `DepthEvent`: top 20 levels for display | `exchange:symbol` | Books → Dashboard |
| `alerts.v1` | `AlertEvent` | symbol | Alerts → Dashboard |

## Key ideas, milestone by milestone

### M1–M3: trades, candles, dashboard

| Idea | In this code |
|---|---|
| **Normalization** | Each exchange has an adapter (`CoinbaseAdapter`, `KrakenAdapter`) that turns its JSON into the same `TradeEvent`, e.g. `BTC/USD` → `BTC-USD`, maker side → aggressor side. |
| **Event time and watermarks** | Candles use when a trade happened. A per-symbol watermark (newest trade time − 2 s) decides when a candle is final; late trades within 30 s correct it. |
| **State rebuilt from Kafka** | Candles and Books keep state in memory and rebuild it on startup by seeking back in time, instead of using a database for state. |
| **Idempotent writes** | The candle store commits Kafka offsets after the database write; re-writing a candle is harmless. |
| **Push to browsers** | SignalR groups per symbol; history from Postgres; render batching. |

### M4: second exchange and order books

| Idea | In this code |
|---|---|
| **Order book** | All resting buy orders (bids) and sell orders (asks) by price. `OrderBook` (shared) keeps both sides sorted. |
| **Snapshot + deltas** | Exchanges send the full book once, then only changes. Coinbase's full book is ~70,000 levels per symbol; Kraken sends the top 100. |
| **Verify at the source** | The Ingestor keeps each exchange's full book and checks it after every update: Kraken sends a CRC32 checksum of its top 10 levels (all 18,321 checks in a recorded sample matched ours); Coinbase has no checksum, so a missing `sequence_num` is the signal. On any failure the Ingestor reconnects to get fresh snapshots. |
| **Depth-limited view** | Kafka gets only the top 50 levels: snapshots plus the levels that changed. Changes deeper in the book are not published, so Coinbase's ~840 updates/s become ~40 events/s. |
| **Verify again at the reader** | Every `BookEvent` carries a sequence number and Tapedeck's own checksum of the top 10 levels. The Books service checks both after every event, so it catches lost or altered messages anywhere between the Ingestor and itself. |
| **Keyframes** | A full snapshot of each book is re-published every 10 s. A reader that starts late or loses sync recovers within 10 s on its own, without asking anyone. |
| **Conflation** | Quotes and depth are published at a fixed rate with the latest state, not once per change: hundreds of book events/s become ~25 quotes/s. |
| **Log compaction** | `md.depth.v1` is compacted: Kafka keeps only the newest message per key, so a dashboard starting up reads one message per book instead of a day of history. |

### M5: alerts

| Rule | Fires when | Default |
|---|---|---|
| **Large trade** | One trade's value (price × size) is at least the threshold | $100,000 warning, $1,000,000 critical |
| **Volume spike** | A final 1-minute candle's volume is ≥ 3× the average of the previous 30 *and* ≥ 4 standard deviations above it (z-score). Needing both avoids noise in jumpy markets. | — |
| **Price divergence** | The mid price of a symbol differs between two exchanges by ≥ 20 bp (0.2%) for ≥ 3 s. Then quiet for 5 min. | — |
| **Stale feed** | An exchange that was sending data has been silent ≥ 30 s; a "recovered" alert follows. | — |

How the service avoids false alarms after a restart: it re-reads 35 minutes of candles to rebuild the volume
history, but publishes alerts only once each partition has caught up to the present ("live"). Alert ids are
deterministic (rule + stream + time), so readers can drop repeats.

All thresholds live in `src/Tapedeck.Alerts/appsettings.json` and can be overridden on the command line, e.g.
`dotnet run --project src/Tapedeck.Alerts -- --Alerts:LargeTrade:MinNotional=2000` (handy for a demo).

## Repository layout

| Path | What it is |
|---|---|
| `Tapedeck.slnx`, `Directory.Build.props`, `nuget.config` | Solution, shared build settings, package source |
| `docker-compose.yml` | Kafka (KRaft), topic creation, Kafka UI, Postgres + TimescaleDB |
| `infra/postgres/init.sql` | Creates the `candles` table on first start |
| `scripts/start-all.ps1` | Starts the infrastructure and all five services |
| `src/Tapedeck.Contracts` | Event types (`TradeEvent`, `BookEvent`, `CandleEvent`, `QuoteEvent`, `DepthEvent`, `AlertEvent`), topic names, `BookChecksum`, JSON format |
| `src/Tapedeck.Streaming` | Shared Kafka helpers (`KafkaClients`, `ContractSerializer`), `OrderBook`, duplicate filter |
| `src/Tapedeck.Ingestor` | Exchanges → `md.trades.v1`, `md.book.v1` |
| `src/Tapedeck.Candles` | Trades → candles → `md.candles.v1` → Postgres |
| `src/Tapedeck.Books` | `md.book.v1` → validated books → `md.quotes.v1`, `md.depth.v1` |
| `src/Tapedeck.Alerts` | Trades, candles, quotes → rules → `alerts.v1` |
| `src/Tapedeck.Dashboard` | Web page, REST API, SignalR hub |
| `tests/*` | 71 unit tests, including real recorded feeds in `tests/Tapedeck.Ingestor.Tests/Fixtures` |
| `spikes/FeedProbe` | Milestone 0 measurement tool |

**New in M4/M5, file by file**

| File | Responsibility |
|---|---|
| `Ingestor/Exchanges/KrakenAdapter.cs` | Kraken trades and book; Kraken's checksum algorithm |
| `Ingestor/Exchanges/CoinbaseAdapter.cs` | Now also parses `level2` (channel `l2_data`) |
| `Ingestor/Pipeline/BookTracker.cs` | Full exchange book + the published top-50 view; snapshot/delta/keyframe events |
| `Ingestor/IngestorWorker.cs` | Per exchange: trades and books, checksum and gap checks, resync by reconnecting |
| `Ingestor/Connection/ExchangeConnection.cs` | Now has `RequestReconnect` for resyncs |
| `Streaming/OrderBook.cs` | Sorted bids/asks, truncation, top-N, diff between views, checksum |
| `Contracts/BookChecksum.cs` | Tapedeck's exchange-independent CRC32 of the top 10 levels |
| `Books/BookReplica.cs` | Rebuilds one book and validates sequence + checksum (pure, tested with injected faults) |
| `Books/BooksService.cs` | Kafka in/out, start a few seconds back, conflated quotes and depth |
| `Alerts/Rules/*.cs` | One class per rule, pure and unit-tested |
| `Alerts/AlertsService.cs` | Kafka in/out, warm-up from history, alerts only when live |
| `Dashboard/wwwroot/*` | Order-book ladder, alerts panel, spreads, cross-exchange price comparison |

## Run it

**Requirements:** .NET SDK 9 or 10, and Docker Desktop (running).

**Everything at once** (from the repo root). This opens one window per service:

```powershell
.\scripts\start-all.ps1
```

**Or step by step:**

```powershell
docker compose up -d
```

Then one terminal each:

```powershell
dotnet run --project src/Tapedeck.Ingestor
```

```powershell
dotnet run --project src/Tapedeck.Candles
```

```powershell
dotnet run --project src/Tapedeck.Books
```

```powershell
dotnet run --project src/Tapedeck.Alerts
```

```powershell
dotnet run --project src/Tapedeck.Dashboard
```

**Open the dashboard:** <http://localhost:5080>

Pick a symbol and exchange from the ticker row. The heading shows the same symbol's price on the other
exchange; the order book, trade tape and candle chart update live, and alerts appear on the left.

**Other places to look**

| What | Where |
|---|---|
| Topics, messages and consumer lag | Kafka UI at <http://localhost:8080> |
| Health of each service | its window: one status line every 10 s (gaps, checksum failures, resyncs, alerts…) |
| Stored candles | `docker compose exec postgres psql -U tapedeck -c "SELECT * FROM candles ORDER BY open_time DESC LIMIT 5"` |

**Tests:** `dotnet test`

**Stop:** press Ctrl+C in each service window, then run `docker compose down` (keeps data) or `docker compose down -v` (deletes it).
Ctrl+C lets a service leave its consumer group cleanly. If you close the window instead, Kafka waits
about 45 s before giving that service's partitions to a new instance.

## Observed live (2026-12-02, BTC/ETH/SOL on both exchanges)

| Measure | Value |
|---|---|
| Kraken book events published | ~400–700/s |
| Coinbase book events published (top-50 view) | ~40/s (from ~840 raw updates/s) |
| Books service: gaps / checksum mismatches over several minutes | 0 / 0 |
| Ingest → screen latency (trades) | ~15–50 ms |
| After an Ingestor restart | the candle aggregator dropped 344 re-sent trades and corrected 67 candles with trades from the 10 s outage; 0 too late |

## Design decisions so far

| Decision | Why |
|---|---|
| Kafka key = symbol (both exchanges together) | Each symbol's events stay in order; the divergence rule sees both exchanges' quotes in one partition |
| Kafka timestamp = event time | Consumers can seek by "when it happened"; all rebuilds depend on it |
| Idempotent producers, `acks=all` | Retries never duplicate or reorder messages inside Kafka |
| `decimal` everywhere; Kraken numbers read from their exact text | No floating-point rounding; Kraken's checksum depends on trailing zeros |
| Publish a top-50 view, not full books | Small, bounded messages; deep levels are noise for this system |
| Two checksums (exchange's at the source, ours downstream) | Each layer verifies what it can see |
| Periodic keyframes instead of a "please resend" channel | Readers recover by themselves; no feedback loop between services |
| One process per service, all exchanges in one Ingestor | Simple to run; each service could scale out with Kafka consumer groups |
| JSON on the wire | Readable in the Kafka UI; Protobuf/Avro is still open (only `ContractsJson.cs` would change) |

## Known limits

- **Lost exchange messages are detected and resynced, but not recovered.** Trades missed during an outage are partly refilled by the exchanges' trade snapshots on reconnect. A REST backfill would close the rest.
- **One gap resyncs all of an exchange's books**, because reconnecting is the only way to get fresh snapshots. It's simple, but brief.
- **Book volume is the real throughput driver** (~500–750 msgs/s here). The abstract's 5,000 msgs/s target will need more symbols or replay-at-speed (M7).
- **Alerts are only as good as their thresholds.** The defaults are a starting point, not tuned on long history.
- **The stale-feed rule uses the wall clock**, so it doesn't apply in replay.
- **Dashboard state lives in each dashboard instance's memory**, which is fine for one machine.
- **Chart and SignalR libraries load from public CDNs**, so the page needs internet access.
