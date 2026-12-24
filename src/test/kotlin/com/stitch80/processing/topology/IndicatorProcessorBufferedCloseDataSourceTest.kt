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
import org.junit.jupiter.api.Test
import java.util.Properties

/**
 * Regression coverage for the `bufferAndDetectClose` provenance bug fixed alongside this test
 * (uncommitted as of 2026-09-06): the closed candle built from the state-store buffer used to be
 * stamped with `candle.dataSource` — the label of whichever *incoming* update happened to trigger
 * the close — instead of the label the buffered candle itself actually arrived with.
 * `IndicatorState.bufferedCandleDataSource` (default `"unknown"`) now carries the buffered
 * candle's own provenance forward until it closes, and `IndicatorProcessor.bufferAndDetectClose`
 * builds the closed candle from that field instead of from the triggering update.
 *
 * Why this matters: `data_source` is the sole enforcement mechanism for the three-tier evidence
 * model (`devops/docker/init-scripts/005-add-data-source.sql`). `venue` may gate real capital;
 * `proxy` (Yahoo) never may; `unknown` fails safe alongside `proxy`. A buffered candle silently
 * inheriting a later candle's `venue` label would be a promotion in the unsafe direction.
 *
 * This exercises the REALTIME buffered path only (`isClosed = false`, as Hyperliquid sends on
 * every live update). Historical candles arrive already closed and go through
 * `processClosedCandle` directly (see `IndicatorProcessor.process`), never through the buffer, so
 * there is nothing to regress on that path.
 *
 * Harness: same `MockProcessorContext` + in-memory `KeyValueStore` + `IndicatorProcessor` pattern
 * as [EmaWaveGoldenFileTest] / [EmaWaveStopLossFieldsTest], but hand-fed two bars instead of a CSV
 * slice: bar 1 buffers (no candle is buffered yet, so nothing closes), bar 2 arrives on a
 * different `openTime`, which closes bar 1 and buffers itself in turn. Exactly one enriched
 * record — bar 1's close — is ever forwarded, so the `dataSource` on that single record is the
 * whole test.
 */
class IndicatorProcessorBufferedCloseDataSourceTest {

    @Test
    fun `a proxy candle buffered then closed by an incoming venue candle keeps its proxy label`() {
        val rows = runPipeline(bufferedDataSource = "proxy", closingDataSource = "venue")

        assertThat(rows).hasSize(1)
        assertThat(rows.single().get("dataSource").toString())
            .describedAs("the closed candle must keep the BUFFERED candle's own label, not the incoming candle's")
            .isEqualTo("proxy")
    }

    @Test
    fun `an unknown candle buffered then closed by an incoming venue candle keeps its unknown label`() {
        val rows = runPipeline(bufferedDataSource = "unknown", closingDataSource = "venue")

        assertThat(rows).hasSize(1)
        assertThat(rows.single().get("dataSource").toString())
            .describedAs("the closed candle must keep the BUFFERED candle's own label, not the incoming candle's")
            .isEqualTo("unknown")
    }

    @Test
    fun `a venue candle buffered then closed by another venue candle stays venue`() {
        val rows = runPipeline(bufferedDataSource = "venue", closingDataSource = "venue")

        assertThat(rows).hasSize(1)
        assertThat(rows.single().get("dataSource").toString()).isEqualTo("venue")
    }

    // ── Pipeline plumbing (same pattern as EmaWaveGoldenFileTest / EmaWaveStopLossFieldsTest) ──

    /**
     * Feeds two unclosed (Hyperliquid-style) candles through a fresh [IndicatorProcessor]: bar 1
     * carries [bufferedDataSource] and only gets buffered; bar 2 carries [closingDataSource] on a
     * new `openTime`, which closes bar 1 (forwarding it) and is then buffered itself. Returns the
     * enriched records forwarded to [IndicatorProcessor.ENRICHED_SINK_NAME] — expected: exactly
     * one, for bar 1's close.
     */
    private fun runPipeline(bufferedDataSource: String, closingDataSource: String): List<GenericRecord> {
        val props = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "buffered-close-data-source-test")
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

        val processor = IndicatorProcessor(appConfig = AppConfig.load(), clock = TopologyHarness.CLOCK)
        processor.init(context)

        // Bar 1: buffered only — no candle is buffered yet, so bufferAndDetectClose cannot
        // close anything on this call.
        processor.process(
            Record(SYMBOL, unclosedCandleRecord(openTime = OPEN_TIME_1, dataSource = bufferedDataSource), OPEN_TIME_1)
        )
        // Bar 2: new openTime closes bar 1 — stamped with bufferedDataSource under the fix,
        // or with closingDataSource if the old bug were reintroduced — then buffers itself.
        processor.process(
            Record(SYMBOL, unclosedCandleRecord(openTime = OPEN_TIME_2, dataSource = closingDataSource), OPEN_TIME_2)
        )

        return context.forwarded()
            .filter { it.childName().orElse(null) == IndicatorProcessor.ENRICHED_SINK_NAME }
            .map { it.record().value() }
    }

    private fun unclosedCandleRecord(openTime: Long, dataSource: String): GenericRecord =
        GenericData.Record(klineSchema).apply {
            put("symbol", SYMBOL)
            put("interval", INTERVAL)
            put("openTime", openTime)
            put("closeTime", openTime + BAR_DURATION_MS - 1)
            put("open", 100.0)
            put("high", 101.0)
            put("low", 99.0)
            put("close", 100.5)
            put("baseVolume", "10")
            put("quoteVolume", "1000")
            put("numberOfTrades", 5L)
            put("isClosed", false) // Hyperliquid-style: every live update is unclosed
            put("dataSource", dataSource)
        }

    companion object {
        private const val SYMBOL = "REGRESSIONUSDT"
        private const val INTERVAL = "1h"
        private const val BAR_DURATION_MS = 60 * 60 * 1000L
        private const val OPEN_TIME_1 = 1_800_000_000_000L
        private const val OPEN_TIME_2 = OPEN_TIME_1 + BAR_DURATION_MS
    }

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
        .optionalString("dataSource")
        .endRecord()
}
