package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.state.IndicatorState
import com.stitch80.processing.state.IndicatorStateSerde
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.processor.api.MockProcessorContext
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.KeyValueStore
import org.apache.kafka.streams.state.Stores
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Test
import java.io.File
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.Locale
import java.util.Properties

/**
 * Golden-file regression test for the EMA Wave signal engine (Phase 3 task 3.5).
 *
 * Purpose: Phase 4 rewrites `AppConfig`. This test's only job is to make that rewrite
 * *unable* to change emitted signals without someone noticing — it pins the exact BUY/SELL
 * set (and SL) the engine produces over a fixed 400-bar BTCUSDT 4h slice, replayed through
 * the real production topology (`IndicatorProcessor` driven by the real `AppConfig.load()`),
 * not through the calculator/detector directly. Driving those directly (as the unit tests do)
 * would not exercise config *resolution*, which is exactly what Phase 4 is about to change.
 *
 * Harness: copied from [IndicatorProcessorHtfObservabilityTest] — `MockProcessorContext` +
 * an in-memory `KeyValueStore` + `IndicatorProcessor`, driven with hand-built kline
 * `GenericRecord`s.
 *
 * Fixture: `src/test/resources/golden/btcusdt_4h_slice.csv`, 400 BTCUSDT 4h bars,
 * `open_time,open,high,low,close` (no volume column — harmless, since
 * `entry.volume-confirmation = false`). `open_time` is parsed as UTC; `closeTime` is derived
 * as `openTime + 4h - 1ms`; `baseVolume`/`quoteVolume` are set to `"0"` and `numberOfTrades`
 * to `0`. Every candle has `isClosed = true` (direct `processClosedCandle` path) and carries
 * no headers, so `shouldSkipForWarmup` never skips a bar — all 400 are processed, in file
 * order, through a single `IndicatorProcessor` instance so indicator/EMA state accumulates
 * normally across the run.
 *
 * Reading signals: `ema-wave.forward-signals = false` in `application.conf`, so EMA Wave
 * signals are never forwarded to the signals sink — they are written onto the *enriched*
 * record instead. Both cases read `context.forwarded()` filtered to
 * [IndicatorProcessor.ENRICHED_SINK_NAME] and keep only bars where `ewSignal` is non-null.
 *
 * Two cases over the *same* slice, because config resolution differs:
 *   - **default**: `AppConfig.emaWaveConfigFor("BTCUSDT", "4h")` falls through to the plain
 *     `ema-wave` defaults. Verified by reading `application.conf`: `symbols/BTCUSDT.conf` is
 *     `include`d only inside the *divergence* `signal.overrides` block and touches nothing
 *     under `ema-wave`; the only `ema-wave.overrides` keys anywhere are `"XYZ:*:1d"`
 *     commodity/forex/NVDA entries, none of which match `BTCUSDT` or a bare `"4h"`. So
 *     `regime-filter.mode = "NONE"` and `AdxCalculator` is never even constructed
 *     (`IndicatorProcessor.kt:103-104` builds it only in ADX mode) — this case alone gives the
 *     ADX path zero end-to-end coverage.
 *   - **ADX**: same slice, `AppConfig.load()` copied with `emaWave.regimeFilter.mode = "ADX"`.
 *     The copy is proven to actually be the config in effect: the test asserts
 *     `emaWaveConfigFor("BTCUSDT", "4h").regimeFilter.mode == "ADX"` before replaying (no
 *     override shadows it, per the previous paragraph). This is the highest-risk maths in the
 *     change-set (F1/F2 in the phase-3 test plan) and needs end-to-end coverage, not only its
 *     unit test.
 *
 * F6 (scope finding, not a Phase-3 bug): with `trailing-sl.strategy = "NONE"`,
 * `updateEmaWavePosition` returns before any exit check, so no `EXIT_*` row can occur in
 * either case — only `BUY`/`SELL`. The sanity gate below asserts this rather than assuming it.
 *
 * ## Regenerating the golden files
 *
 * Only do this after an *intentional* maths/config change legitimately moves the signal set —
 * this test's entire purpose is to make that change loud, not silent.
 *
 *   1. In this file, remove (or comment out) the `@Disabled` annotation on
 *      [regenerateGoldenFiles].
 *   2. `export JAVA_HOME=/Users/stitch80/Library/Java/JavaVirtualMachines/corretto-21.0.11/Contents/Home`
 *      (required for every Gradle invocation in this repo — see the phase-3 test plan, §5).
 *   3. `./gradlew test --tests '*EmaWaveGoldenFileTest.regenerateGoldenFiles*'` — this
 *      overwrites both `btcusdt_4h_expected_signals.csv` and
 *      `btcusdt_4h_expected_signals_adx.csv` with freshly computed output. The same sanity
 *      gates used by the real tests run first, so a broken engine cannot mint a broken
 *      baseline.
 *   4. Re-add `@Disabled` to [regenerateGoldenFiles].
 *   5. `git diff src/test/resources/golden/` and confirm every changed row is explained by
 *      the change you just made.
 *   6. `./gradlew test --tests '*EmaWaveGoldenFileTest*'` and confirm both real tests pass.
 *   7. Commit the regenerated CSVs together with the production change that moved them.
 */
class EmaWaveGoldenFileTest {

    @Test
    fun `default EMA Wave config reproduces the pinned BTCUSDT 4h signal set`() {
        val generated = runPipeline(AppConfig.load())

        assertSaneSignalSet(generated, "default")

        val expected = readGolden(defaultGoldenFile)
        assertThat(generated.map { it.toRow() })
            .describedAs(
                "replayed signal set must exactly match the committed golden file " +
                    "(${defaultGoldenFile.path}); see class KDoc to regenerate if this is intentional"
            )
            .containsExactlyElementsOf(expected)
    }

    @Test
    fun `ADX regime filter reproduces its pinned signal set and never emits more signals than default`() {
        val base = AppConfig.load()
        val adxConfig = base.copy(
            emaWave = base.emaWave.copy(
                regimeFilter = base.emaWave.regimeFilter.copy(mode = "ADX")
            )
        )
        // Guard the config-resolution assumption this case depends on: no override may shadow
        // the ADX mode we just set for BTCUSDT:4h back to something else.
        assertThat(adxConfig.emaWaveConfigFor(SYMBOL, INTERVAL).regimeFilter.mode)
            .describedAs("BTCUSDT:4h must resolve to the copied ADX config, not be shadowed by an override")
            .isEqualTo("ADX")

        val defaultGenerated = runPipeline(base)
        val adxGenerated = runPipeline(adxConfig)

        assertSaneSignalSet(adxGenerated, "adx")
        assertThat(adxGenerated.size)
            .describedAs("a regime filter can only remove signals, never add them")
            .isLessThanOrEqualTo(defaultGenerated.size)

        val expected = readGolden(adxGoldenFile)
        assertThat(adxGenerated.map { it.toRow() })
            .describedAs(
                "replayed ADX signal set must exactly match the committed golden file " +
                    "(${adxGoldenFile.path}); see class KDoc to regenerate if this is intentional"
            )
            .containsExactlyElementsOf(expected)
    }

    /** See class KDoc, "Regenerating the golden files". Never runs unless enabled by hand. */
    @Disabled("Writes the golden fixtures instead of checking them — enable manually, see class KDoc")
    @Test
    fun regenerateGoldenFiles() {
        val defaultGenerated = runPipeline(AppConfig.load())
        assertSaneSignalSet(defaultGenerated, "default")

        val base = AppConfig.load()
        val adxConfig = base.copy(
            emaWave = base.emaWave.copy(
                regimeFilter = base.emaWave.regimeFilter.copy(mode = "ADX")
            )
        )
        val adxGenerated = runPipeline(adxConfig)
        assertSaneSignalSet(adxGenerated, "adx")
        assertThat(adxGenerated.size).isLessThanOrEqualTo(defaultGenerated.size)

        writeGolden(defaultGoldenFile, defaultGenerated.map { it.toRow() })
        writeGolden(adxGoldenFile, adxGenerated.map { it.toRow() })

        println(
            "Regenerated golden files: default=${defaultGenerated.size} signals, " +
                "adx=${adxGenerated.size} signals"
        )
    }

    // ── Sanity gates ──────────────────────────────────────────────────────

    /**
     * Asserted against every freshly generated signal set — default or ADX, checked or
     * regenerated — so an obviously-wrong baseline can never be committed as a golden file.
     */
    private fun assertSaneSignalSet(rows: List<GeneratedSignal>, label: String) {
        assertThat(rows)
            .describedAs("[$label] signal set must not be empty")
            .isNotEmpty()
        assertThat(rows.size)
            .describedAs(
                "[$label] expected well under 60 signals over 400 bars; a much larger " +
                    "count means cooldown is not gating re-entry"
            )
            .isLessThan(60)
        rows.forEach { row ->
            assertThat(row.signal)
                .describedAs("[$label] F6: only BUY/SELL can fire while trailing-sl.strategy=NONE, row=$row")
                .isIn("BUY", "SELL")
            assertThat(row.slPct)
                .describedAs("[$label] sl_pct must be a sane positive percentage, row=$row")
                .isGreaterThan(0.0)
                .isLessThan(50.0)
            when (row.signal) {
                "BUY" -> assertThat(row.slPrice)
                    .describedAs("[$label] BUY stop-loss must sit below entry close, row=$row")
                    .isLessThan(row.close)
                "SELL" -> assertThat(row.slPrice)
                    .describedAs("[$label] SELL stop-loss must sit above entry close, row=$row")
                    .isGreaterThan(row.close)
            }
        }
    }

    // ── Pipeline plumbing (copied pattern from IndicatorProcessorHtfObservabilityTest) ──────

    private fun runPipeline(config: AppConfig): List<GeneratedSignal> {
        val props = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "ema-wave-golden-test")
            put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        }
        val context: MockProcessorContext<String, GenericRecord> = MockProcessorContext(props)

        val store: KeyValueStore<String, IndicatorState> = Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(IndicatorProcessor.STATE_STORE_NAME),
            Serdes.String(),
            IndicatorStateSerde()
        ).withLoggingDisabled().withCachingDisabled().build()
        store.init(context.getStateStoreContext(), store)
        context.addStateStore(store)

        val processor = IndicatorProcessor(appConfig = config)
        processor.init(context)

        for (bar in loadSlice()) {
            processor.process(Record(SYMBOL, candleRecord(bar), bar.openTime))
        }

        return context.forwarded()
            .filter { it.childName().orElse(null) == IndicatorProcessor.ENRICHED_SINK_NAME }
            .mapNotNull { captured ->
                val value = captured.record().value()
                val signal = value["ewSignal"] as String? ?: return@mapNotNull null
                GeneratedSignal(
                    openTime = value["openTime"] as Long,
                    close = (value["close"] as String).toDouble(),
                    signal = signal,
                    signalType = value["ewSignalType"] as String,
                    slStrategy = value["ewSlStrategy"] as String,
                    slPct = value["ewSlPct"] as Double,
                    slPrice = value["ewSlPrice"] as Double,
                )
            }
    }

    private fun candleRecord(bar: Bar): GenericRecord =
        GenericData.Record(klineSchema).apply {
            put("symbol", SYMBOL)
            put("interval", INTERVAL)
            put("openTime", bar.openTime)
            put("closeTime", bar.openTime + BAR_DURATION_MS - 1)
            put("open", bar.open)
            put("high", bar.high)
            put("low", bar.low)
            put("close", bar.close)
            put("baseVolume", "0")
            put("quoteVolume", "0")
            put("numberOfTrades", 0L)
            put("isClosed", true)
        }

    private fun loadSlice(): List<Bar> =
        sliceFile.readLines()
            .drop(1) // header: open_time,open,high,low,close
            .filter { it.isNotBlank() }
            .map { line ->
                val cols = line.split(",")
                Bar(
                    openTime = OffsetDateTime.parse(cols[0], OPEN_TIME_FORMAT).toInstant().toEpochMilli(),
                    open = cols[1].toDouble(),
                    high = cols[2].toDouble(),
                    low = cols[3].toDouble(),
                    close = cols[4].toDouble(),
                )
            }

    // ── Golden-file I/O ───────────────────────────────────────────────────

    private fun writeGolden(file: File, rows: List<SignalRow>) {
        val lines = listOf(GOLDEN_HEADER) + rows.map { it.toCsv() }
        file.writeText(lines.joinToString("\n") + "\n")
    }

    private fun readGolden(file: File): List<SignalRow> =
        file.readLines()
            .drop(1) // header
            .filter { it.isNotBlank() }
            .map(SignalRow::fromCsv)

    // ── Fixtures ──────────────────────────────────────────────────────────

    companion object {
        private const val SYMBOL = "BTCUSDT"
        private const val INTERVAL = "4h"
        private const val BAR_DURATION_MS = 4 * 60 * 60 * 1000L
        private const val GOLDEN_HEADER = "open_time,signal,signal_type,sl_strategy,sl_pct,sl_price"
    }

    private val sliceFile = File("src/test/resources/golden/btcusdt_4h_slice.csv")
    private val defaultGoldenFile = File("src/test/resources/golden/btcusdt_4h_expected_signals.csv")
    private val adxGoldenFile = File("src/test/resources/golden/btcusdt_4h_expected_signals_adx.csv")

    private val OPEN_TIME_FORMAT: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssX")

    private val klineSchema: Schema = SchemaBuilder.record("KlineEvent").fields()
        .requiredString("symbol")
        .requiredString("interval")
        .requiredLong("openTime")
        .requiredLong("closeTime")
        .requiredDouble("open")
        .requiredDouble("high")
        .requiredDouble("low")
        .requiredDouble("close")
        .requiredString("baseVolume")
        .requiredString("quoteVolume")
        .requiredLong("numberOfTrades")
        .requiredBoolean("isClosed")
        .endRecord()
}

private data class Bar(
    val openTime: Long,
    val open: Double,
    val high: Double,
    val low: Double,
    val close: Double,
)

/** Full-precision generation result — carries `close` so the SL-vs-close sanity gate can check it. */
private data class GeneratedSignal(
    val openTime: Long,
    val close: Double,
    val signal: String,
    val signalType: String,
    val slStrategy: String,
    val slPct: Double,
    val slPrice: Double,
) {
    fun toRow() = SignalRow(
        openTime = openTime,
        signal = signal,
        signalType = signalType,
        slStrategy = slStrategy,
        slPct = formatDouble(slPct),
        slPrice = formatDouble(slPrice),
    )
}

/** CSV row shape — matches the committed golden file exactly (no `close` column). */
private data class SignalRow(
    val openTime: Long,
    val signal: String,
    val signalType: String,
    val slStrategy: String,
    val slPct: String,
    val slPrice: String,
) {
    fun toCsv(): String = "$openTime,$signal,$signalType,$slStrategy,$slPct,$slPrice"

    companion object {
        fun fromCsv(line: String): SignalRow {
            val cols = line.split(",")
            return SignalRow(
                openTime = cols[0].toLong(),
                signal = cols[1],
                signalType = cols[2],
                slStrategy = cols[3],
                slPct = cols[4],
                slPrice = cols[5],
            )
        }
    }
}

/** Fixed, locale-independent double formatting so the golden file is stable across machines. */
private fun formatDouble(value: Double): String = String.format(Locale.ROOT, "%.8f", value)
