# Trading Data Processing Core

[![CI](https://github.com/stitch80-trading-system/trading-data-processing-core/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/trading-data-processing-core/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

A Kotlin / Kafka Streams service that consumes raw and historical kline (candle) topics from
several data sources, computes indicators per symbol and interval, detects EMA Wave entry signals
with initial stop-loss prices, and writes one enriched kline per processed candle for a TimescaleDB
sink. It is signal-only: there is no order execution.

It is the engine of a multi-repository system. Architecture, decisions and reports are in the
[docs repository](https://github.com/stitch80-trading-system/docs).

## Where it sits

```mermaid
flowchart LR
    P[Exchange producers] -->|raw.binance.klines.*<br/>raw.hyperliquid.klines.*| E[Signal engine<br/>this repository]
    L[Historical loaders] -->|hist.binance.klines.*<br/>hist.hyperliquid.klines.*<br/>proxy.yahoo.klines.*| E
    R[(Instrument registry<br/>Postgres)] -.->|config.instruments<br/>optional| E
    E -->|enriched.klines<br/>enriched.klines.backtest| C[Kafka Connect JDBC sink]
    C --> T[(TimescaleDB)]
    T --> A[Backtest analyzer]
    T --> F[Chart viewer]
    E -->|signals<br/>off by default| N[Telegram notification service]
```

Kline topic names end in `.<symbol>.<interval>`, for example `raw.binance.klines.btcusdt.4h`. The
input patterns and output topic names are set in
[`application.conf`](src/main/resources/application.conf).

## Topology

The topology is built with the low-level Processor API in
[`Main.kt`](src/main/kotlin/com/stitch80/processing/Main.kt). It has two branches that share code
but not state.

| | Real-time branch | Backtest branch |
|---|---|---|
| Source | `raw.*` patterns | `hist.*` and `proxy.yahoo.*` patterns |
| State store | `indicator-state` | `indicator-state-backtest` |
| Enriched sink | `enriched.klines` | `enriched.klines.backtest` |
| Signals sink | `signals` | none |
| Warmup candles | skipped if state already exists | reset state, then replayed |

- **Processor.** Each branch runs
  [`IndicatorProcessor`](src/main/kotlin/com/stitch80/processing/topology/IndicatorProcessor.kt).
  It parses the candle, updates indicators, runs signal detection, stores the state and forwards
  the enriched record.
- **State keys.** State is one `IndicatorState` object per `symbol:interval`, in a persistent
  (RocksDB) key-value store with changelogging. The state serde is JSON (Jackson). The changelog
  uses `LogAppendTime`, because record timestamps are historical candle times that a broker can
  reject.
- **Serialization.** Input and output values are Avro, using `GenericAvroSerde` with Confluent
  Schema Registry. Keys are strings. Output schemas are in
  [`src/main/resources/avro`](src/main/resources/avro).
- **Time.** `CandleTimestampExtractor` takes the record time from the candle's `closeTime`, not
  from the time the record was produced, which is meaningless for backfilled data.
- **Open candles.** A record with `isClosed=false` is buffered in the state store. It is processed
  when an update with a new `openTime` arrives. Closed records are processed directly.
- **Warmup.** Producers mark warmup candles with the `X-Warmup` header, and the first one per
  series with `X-Warmup-Reset`. The two branches treat them as in the table above.
- **Guarantees.** `processing.guarantee` is `exactly_once_v2`, with one stream thread by default.
- **Startup checks.** Missing output topics are created. Kline topics of one symbol must have equal
  partition counts, or startup fails (`COPARTITION_CHECK=false` skips this). Per-symbol override
  keys that match nothing are logged as warnings.
- **The backtest branch is optional.** `backtest-branch-enabled=false` removes its source, store,
  changelog and output topic.

## Indicators and signals

Computed per series:

- EMA(34) of high, close and low (the "ribbon"), and EMA(8) and EMA(21) of close. Each EMA is
  seeded with a simple average over its first period.
- ATR(14), as a simple moving average of True Range.
- ADX(14) with Wilder smoothing, only when the regime filter mode is `ADX`.
- Confirmed swing highs and lows, used by one of the stop-loss strategies.

A BUY is emitted when all of the following hold. SELL is the mirror case.

1. The trend is bullish: 5 closes above the ribbon without a close below it have established it.
   It stays bullish until a bearish trend is established the same way.
2. EMA(8) crossed above EMA(21) and has stayed above it for the required number of bars.
3. The close is back inside the ribbon (a pullback).
4. An entry trigger fires. Triggers are evaluated in this order and the first match names the
   signal type.

   | Trigger group | Signal types | Default |
   |---|---|---|
   | Reversal candle | `BULLISH_ENGULFING` / `BEARISH_ENGULFING`, `BULLISH_HAMMER` / `BEARISH_HAMMER`, `INSIDE_BAR_BREAKOUT` | on |
   | Ribbon midpoint | `RIBBON_MIDPOINT` | on |
   | EMA(21) confluence | `EMA21_CONFLUENCE` | on |
   | Volume above its average | `VOLUME_CONFIRMED` | off |

5. The regime filter passes: `NONE` (default), `ADX` above a threshold, or `ATR` above its average.
6. Optionally, the ribbon slopes in the trend direction (off by default).
7. Cooldown has expired: 20 bars between same-direction signals, 10 between any two.

Each signal carries an initial stop-loss. All three strategies are computed for every signal, so
one engine run is enough to compare them; the configured one is also reported as the stop.

| Strategy | BUY stop |
|---|---|
| `ATR_OFFSET` (default) | ribbon low minus a multiple of ATR |
| `RECENT_SWING` | lowest confirmed swing low below the ribbon within the lookback, else `ATR_OFFSET` |
| `RIBBON_OFFSET` | ribbon low minus a multiple of the ribbon width |

Trailing stop strategies (`RIBBON_TRAIL`, `EMA21_TRAIL`, `STEP_TRAILING`, `CHANDELIER`) exist in
the code, but the default is `NONE` and they have no tests.

The full rule reference is
[ema-wave-strategy.md](https://github.com/stitch80-trading-system/docs/blob/main/ema-wave-strategy.md).
The strategy has not demonstrated an edge; see the review linked in the warning above.

## Configuration

Configuration is HOCON (Typesafe Config) in one file,
[`application.conf`](src/main/resources/application.conf), under the `app` root: `kafka`,
`indicators`, `ema-wave`, `registry`, `health` and `metrics`. Many settings have an environment
variable override, such as `KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL`, `KAFKA_APP_ID` and
`KAFKA_STATE_DIR`. Any setting can also be set with a system property in `JAVA_OPTS`.

### Per-symbol overrides

`ema-wave.overrides` holds partial configurations keyed by `interval` or `SYMBOL:interval`.
Resolution order is `SYMBOL:interval`, then `interval`, then the defaults. Keys use the symbol as
it appears in the records, for example `"XYZ:GOLD:1d"`. The shipped overrides only switch the
regime filter to `ADX` for some daily series.

### Instrument registry

The registry is a list of instruments kept in Postgres and published to the compacted topic
`config.instruments` by a script in the devops repository. When enabled, the engine reads it as a
global state store. A record's `strategyOverrides` JSON is layered over the HOCON chain above, and
a change takes effect without a restart. Snake-case keys are converted to the kebab-case HOCON
names. A missing or invalid override falls back to HOCON, and invalid ones are counted.

### Flags that ship off

| Setting | Environment variable | What it gates |
|---|---|---|
| `registry.enabled` | `APP_REGISTRY_ENABLED` | Whether `config.instruments` is consumed at all. Off means no global store and HOCON only. |
| `registry.enforce-membership` | `APP_REGISTRY_ENFORCE_MEMBERSHIP` | Whether candles for series not in the registry are dropped. Off means they are processed and counted. No effect while the registry is disabled. |
| `ema-wave.forward-signals` | `EMA_WAVE_FORWARD_SIGNALS` | Whether signals are published to the `signals` topic. Off means they appear only as fields on enriched records. |

When forwarding is on, a signal is published only if its candle closed within
`max-signal-age-ms` (5 minutes by default), so warmup history does not produce notifications.

### Operations

`/health` and `/ready` are served on port 8180, and Prometheus metrics on port 9190 at `/metrics`
(JVM, process and registry counters; see the limitations below).

## Testing

`./gradlew test` needs no broker, Schema Registry or database. There are 139 tests in 21 classes;
137 run and 2 are disabled (the golden-file regeneration helper and a debugging aid).

- **Unit tests** for the ATR, ADX, EMA and swing-pivot calculators, stop-loss strategies, entry
  triggers and filters, config resolution, record mapping and the startup validators.
- **Processor tests** that drive `IndicatorProcessor` with a `MockProcessorContext`.
- **Topology tests** with `TopologyTestDriver` and a mock Schema Registry, which check that the
  registry global store and the processor are wired together.
- **Regression and characterisation tests** named after specific findings, for example the True
  Range gap (F1) and swing detection (F11). Some pin behaviour that is known to be wrong, marked
  `KNOWN`, so that a change to it is deliberate.

The disabled `StateStoreInspector` is a manual debugging aid: it prints the contents of a local
state store and asserts nothing.

### Golden-file test

[`EmaWaveGoldenFileTest`](src/test/kotlin/com/stitch80/processing/topology/EmaWaveGoldenFileTest.kt)
replays a fixed slice of 400 BTCUSDT 4h bars through the processor with the real configuration,
and compares the emitted signals and stops with committed CSV files, once with the default config
and once with the ADX filter. It exists so that a refactoring cannot change signals unnoticed.

A failure after an intentional change is expected. To regenerate the files:

1. Remove `@Disabled` from `regenerateGoldenFiles`.
2. Run `./gradlew test --tests '*EmaWaveGoldenFileTest.regenerateGoldenFiles*'`.
3. Restore `@Disabled`.
4. Review `git diff src/test/resources/golden/` and explain every changed row.
5. Run `./gradlew test --tests '*EmaWaveGoldenFileTest*'`.
6. Commit the CSV files together with the change that moved them.

## Design decisions

Architecture decision records are in
[docs/adr](https://github.com/stitch80-trading-system/docs/tree/main/adr).

- **ADR 0001, the signal engine is the source of truth.** Strategy rules, including position
  management, are defined only in this engine; the Python analyzer replays its output and does not
  re-implement them.
- **ADR 0002, the instrument registry is the control plane.** A registry in Postgres decides which
  listings exist and supplies per-series overrides, while HOCON keeps the default strategy
  parameters.

What the engine does when registry data is missing:

- A series with no registry record, or a record without a valid override, uses the HOCON settings.
- The engine reads the registry only from Kafka, so it does not need Postgres at run time.
- With `registry.enabled=true` the `config.instruments` topic must already exist. Otherwise the
  global store cannot initialise and startup fails.
- With `enforce-membership=true` as well, candles without an enabled record are dropped, so an
  empty registry drops every candle.

Paths such as `docs/plans/...` and `docs/adr/...` in code comments refer to the separate
[docs repository](https://github.com/stitch80-trading-system/docs), where they are `plans/...` and
`adr/...`.

## Known limitations

Signals and positions:

- A signal in the opposite direction overwrites the open position state without emitting an exit
  and without checking the old stop on that bar. This must be fixed before trailing stops are used.
- The `ema-wave.exit` settings are parsed but not implemented. With the default trailing stop
  `NONE` the engine emits only BUY and SELL, never an exit.
- With trailing stops on, the stop is updated from the current bar's high or low and then tested
  against the same bar, which is intrabar look-ahead.
- The ATR regime filter and the ribbon slope check pass when there is not yet enough history.
- Resetting the above/below counter after a signal does not reset the trend, so a new run of closes
  outside the ribbon is not required for the next signal.

State and processing:

- Changing an EMA period for a series that already has state can leave that EMA permanently `NaN`.
- Every update of an open candle rewrites the whole state object and its changelog record.
- On the open-candle path, a warmup state reset is undone, and the forwarded record carries the
  timestamp of the next candle.
- The partition-count and override-key checks run only at startup, not for topics or registry
  records that appear later.

Leftovers and unverified settings:

- A second strategy was removed from the engine, and traces remain: unused `rsi`, `stochastic`,
  `ao` and `ema` indicator settings.
- The partition-count startup check is a leftover of a removed higher-timeframe veto. It can
  still stop startup.
- Some registered metrics are never incremented (candles, signals, processing duration and the
  higher-timeframe veto counter), so they always read zero.
- `pyramiding`, `chandelier-lookback` and the take-profit output fields are parsed or declared but
  not used.
- The per-symbol `ADX` overrides are not supported by current evidence (see ADR 0002).

## Build and run

Requirements: JDK 21. The Gradle wrapper is included.

```bash
./gradlew build          # compile and test
./gradlew installDist    # build a runnable distribution
./build/install/trading-data-processing-core/bin/trading-data-processing-core
```

To run, the service needs Kafka and Confluent Schema Registry (defaults `localhost:9092` and
`http://localhost:8081`). Kafka Connect and TimescaleDB are needed to store the output. The
[devops repository](https://github.com/stitch80-trading-system/devops) provides the Docker Compose
stack, database schema, sink connectors and registry scripts. Kafka Streams state is written to
`/tmp/kafka-streams` unless `KAFKA_STATE_DIR` is set.

## License

[MIT](LICENSE)
