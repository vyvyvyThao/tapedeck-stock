# FeedProbe (Milestone 0 spike)

A throwaway console app that answers one question before anything else is built:
**what do the exchange feeds actually send, and how fast?**

It connects to one public exchange WebSocket feed, subscribes to trades or the order book,
records every raw message to a JSON Lines file, and reports message and item rates.
There's no Kafka here on purpose. This step is about understanding the data.

## 1. Install

| What | Required? | Why |
|---|---|---|
| **.NET SDK** (10 recommended, 9 works) | ✅ Yes | Builds and runs the app |
| **Internet connection** | ✅ Yes | The app connects to the exchanges' public WebSocket feeds |
| Git | Optional | Version control for the project |
| Code editor (VS Code with the C# Dev Kit extension, Visual Studio, or Rider) | Optional | Reading and editing the code |

**Not needed:** exchange accounts, API keys, Docker, Kafka, or a database. FeedProbe uses only
public market data and built-in .NET libraries; there are no packages to install.

### Install the .NET SDK

**Windows** (PowerShell):

```powershell
winget install Microsoft.DotNet.SDK.10
```

**macOS / Linux:** download the SDK from <https://dotnet.microsoft.com/download> and follow the
installer instructions for your system.

Open a **new** terminal afterwards so it picks up the updated PATH, then check the installation:

```powershell
dotnet --list-sdks
```

You should see a line starting with `10.` (or `9.`).

### Match the target framework to your SDK

The project file currently targets **.NET 9** (`<TargetFramework>net9.0</TargetFramework>` in
`FeedProbe.csproj`). Use the table to see what to do:

| Installed SDKs | What to do |
|---|---|
| .NET 10 | Change `net9.0` to `net10.0` in `FeedProbe.csproj` (the project standard) |
| .NET 9 only | Nothing; it runs as is |

## 2. Run

All settings are given as command-line arguments. There is no configuration file.

**Step 1: go to the project folder**

```powershell
cd C:\onedrive\Desktop\tho\tapedeck-stock\spikes\FeedProbe
```

**Step 2: do a quick 1-minute test**

```powershell
dotnet run -- --exchange coinbase --minutes 1
```

The first run compiles the app, which takes a few seconds. You should then see `connected to ...`,
a subscription confirmation, and a status line every 5 seconds. At the end it prints a summary and
saves a recording under `recordings/`.

> The `--` separates `dotnet run`'s own arguments from FeedProbe's. Everything after it goes to FeedProbe.

**Step 3: run a real measurement**

```powershell
dotnet run -- --exchange kraken --channel book --depth 100 --minutes 20
```

**Stopping:** wait for `--minutes` to elapse, or press **Ctrl+C** at any time. Either way it closes
the connection, saves the recording, and writes the summary.

### Common runs

| Goal | Command |
|---|---|
| Show all options | `dotnet run -- --help` |
| Coinbase trades, 15 min (defaults) | `dotnet run -- --exchange coinbase` |
| Kraken trades, until Ctrl+C | `dotnet run -- --exchange kraken --minutes 0` |
| Coinbase order book, 30 min | `dotnet run -- --exchange coinbase --channel book --minutes 30` |
| Kraken deep book, more coins | `dotnet run -- --exchange kraken --channel book --depth 500 --symbols BTC-USD,ETH-USD,SOL-USD,XRP-USD,DOGE-USD` |
| Measure only, no file | `dotnet run -- --exchange coinbase --channel book --no-record` |
| Save recordings elsewhere | `dotnet run -- --exchange kraken --out D:\recordings` |

To measure both exchanges at the same time, run each command in its own terminal window.

### Where the output goes

| Output | Location |
|---|---|
| Live status lines and the final summary | The terminal |
| Raw recording | `recordings/{exchange}-{channel}-{yyyyMMdd-HHmmss}.jsonl` |
| Summary file | Same name, ending in `.summary.json` |

`recordings/` is relative to the folder you run from, unless you pass `--out`.

### Options

| Option | Values | Default |
|---|---|---|
| `--exchange` | `coinbase`, `kraken` | required |
| `--channel` | `trades`, `book` | `trades` |
| `--symbols` | comma-separated, `BASE-QUOTE` form | `BTC-USD,ETH-USD,SOL-USD` |
| `--depth` | Kraken book depth: `10`, `25`, `100`, `500`, `1000` | `10` |
| `--minutes` | stop after n minutes; `0` = until Ctrl+C | `15` |
| `--out` | recordings directory | `recordings` |
| `--no-record` | measure only | off |

Ctrl+C stops cleanly: it closes the socket, flushes the recording, and writes the summary.

### Troubleshooting

| Problem | Cause and fix |
|---|---|
| `'dotnet' is not recognized` | The SDK isn't installed, or the terminal was opened before installing. Install it, then open a new terminal. |
| `NETSDK1045: The current .NET SDK does not support targeting .NET 10.0` | The project targets `net10.0` but only an older SDK is installed. Install the .NET 10 SDK, or set `TargetFramework` back to `net9.0`. |
| `Couldn't find a project to run` | You're not in the `spikes/FeedProbe` folder. `cd` into it first. |
| Repeated `disconnected ... reconnecting` lines | Network, firewall, VPN or proxy problems, or exchange maintenance. Check that the exchange's status page shows no outage. |
| `ack:subscribe:failed` or `error:` lines | The exchange rejected the subscription, usually because of a symbol it doesn't list. Check the symbol name on the exchange. |
| Very low rates | Normal for trades and quiet hours. Use `--channel book`, add symbols, or run during busy market hours. |

## Output

Every 5 seconds it prints a status line:

```
[00:00:10] msgs/s     54.2 | items/s    898.6 (peak   1222) | KB/s   102.0 | total msgs       518 | reconnects 0
```

- **msgs/s**: WebSocket messages per second.
- **items/s**: trades or changed book levels per second. Exchanges batch several items into one
  message, so this is the real throughput number. Initial snapshot items are counted separately
  (`snapshotItems`) so they don't inflate the rates.

At the end it prints a summary (average / median / p95 / peak rates, counts per message type,
reconnects) and saves it next to the recording as `*.summary.json`.

**Recording format** (`recordings/{exchange}-{channel}-{yyyyMMdd-HHmmss}.jsonl`), one line per message:

```json
{"recv":"2026-11-19T03:53:02.14+00:00","ex":"coinbase","raw":{ ...exchange message, verbatim... }}
{"recv":"...","ex":"coinbase","event":"disconnected","detail":"no data for 30s"}
```

`recv` is the local receive time, so you can compare it with the exchange's own timestamps to
see delivery latency. Recordings are gitignored because they get large. Copy small samples into a
fixtures folder when you need them as test data.

## Behavior worth knowing

- **Reconnects** with exponential backoff (1s → 30s) when the server closes the connection, the
  network fails, or the feed is silent for 30 seconds. Each disconnect is written to the recording.
- **Coinbase** also subscribes to `heartbeats`, because the server can close idle connections.
- **Kraken** sends heartbeats on its own, plus a `status` message that includes upcoming maintenance.
- Subscription acks, status messages and errors are printed as they arrive.

## First results (smoke test, 2026-11-18 ~22:53 local, ~20 s per run, BTC/ETH/SOL-USD)

These come from short runs late in the evening, so treat them as a sanity check, not measurements.

| Feed | msgs/s | items/s (steady) | Notes |
|---|---|---|---|
| Coinbase `market_trades` | ~6 | ~25 | Trades batched about every 250 ms |
| Kraken `trade` | ~2.6 | ~2 | |
| Coinbase `level2` | ~53 | ~840 | Initial snapshot ≈ 70k levels (~1.5 MB) |
| Kraken `book` (depth 100) | ~550 | ~790 | Roughly one level change per message |

**Takeaway:** trades alone are far below the abstract's 5,000 msgs/sec target. The order books
carry the volume. Longer runs during busy hours, with more symbols and deeper books, will show
whether the target holds. If not, revise it or reach it with replay-at-speed of recorded data.

## What to do next (Milestone 0 checklist)

- [ ] Run each feed for 15–30 minutes, at least once during a busy period (e.g. US market open).
- [ ] Try more symbols and deeper Kraken books, and note how the rates scale.
- [ ] Inspect the recordings: field names, timestamp formats, sequence numbers, Kraken `checksum`.
- [ ] Test a disconnect (turn the network off briefly) and look at what the recording shows.
- [ ] Read each exchange's terms of use for market data.
- [ ] Write the findings in `docs/01-data-sources.md`.

## Sources

- [Coinbase Advanced Trade WebSocket channels](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels)
- [Coinbase Advanced Trade WebSocket overview](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-overview)
- [Kraken WebSocket v2: trade](https://docs.kraken.com/api/docs/websocket-v2/trade)
- [Kraken WebSocket v2: book](https://docs.kraken.com/api/docs/websocket-v2/book)
