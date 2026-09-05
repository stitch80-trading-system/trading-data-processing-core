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
import java.io.File
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.Properties

/**
 * Change 2: all three EMA Wave stop-loss prices (ewSlAtrPrice / ewSlSwingPrice / ewSlRibbonPrice)
 * must be emitted on every EMA Wave signal bar, and `ewSlPrice`/`ewSlPct` must keep matching
 * whatever the CONFIGURED strategy produced.
 *
 * Getting a real EMA Wave signal to fire needs ribbon warmup, a held 8/21 crossover, and an
 * entry trigger all satisfied at once — rather than hand-building a candle sequence for that,
 * this replays the SAME proven BTCUSDT 4h slice as [EmaWaveGoldenFileTest], through the real
 * production topology and `AppConfig.load()` (`ema-wave.stop-loss.strategy = "ATR_OFFSET"` in
 * `application.conf`). This file is intentionally independent of the golden-file mechanism: it
 * does not read or write the golden CSVs and asserts nothing about which signals fire, only
 * about the new fields on whatever signals this slice produces.
 */
class EmaWaveStopLossFieldsTest {

    @Test
    fun `all three EMA Wave stop-loss prices are emitted on every signal bar, and ewSlPrice matches ewSlAtrPrice under the configured ATR_OFFSET strategy`() {
        val config = AppConfig.load()
        assertThat(config.emaWaveConfigFor(SYMBOL, INTERVAL).stopLoss.strategy)
            .describedAs("this test's ewSlPrice-equals-ewSlAtrPrice assertion assumes the production default is ATR_OFFSET")
            .isEqualTo("ATR_OFFSET")

        val rows = runPipeline(config)

        assertThat(rows).describedAs("sanity: the slice must actually produce EMA Wave signals").isNotEmpty()

        rows.forEach { row ->
            assertThat(row.ewSlAtrPrice).describedAs("ewSlAtrPrice must be populated, row=$row").isNotNull()
            assertThat(row.ewSlSwingPrice).describedAs("ewSlSwingPrice must be populated, row=$row").isNotNull()
            assertThat(row.ewSlRibbonPrice).describedAs("ewSlRibbonPrice must be populated, row=$row").isNotNull()

            assertThat(row.ewSlPrice)
                .describedAs("ewSlPrice must equal ewSlAtrPrice when the configured strategy is ATR_OFFSET, row=$row")
                .isEqualTo(row.ewSlAtrPrice)
            assertThat(row.ewSlPct)
                .describedAs("ewSlPct must equal ewSlAtrPct when the configured strategy is ATR_OFFSET, row=$row")
                .isEqualTo(row.ewSlAtrPct)
        }
    }

    // ── Pipeline plumbing (same pattern as EmaWaveGoldenFileTest / IndicatorProcessorHtfObservabilityTest) ──────

    private fun runPipeline(config: AppConfig): List<Row> {
        val props = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "ema-wave-sl-fields-test")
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
                value["ewSignal"] as String? ?: return@mapNotNull null
                Row(
                    openTime = value["openTime"] as Long,
                    ewSlPrice = value["ewSlPrice"] as Double?,
                    ewSlPct = value["ewSlPct"] as Double?,
                    ewSlAtrPrice = value["ewSlAtrPrice"] as Double?,
                    ewSlAtrPct = value["ewSlAtrPct"] as Double?,
                    ewSlSwingPrice = value["ewSlSwingPrice"] as Double?,
                    ewSlRibbonPrice = value["ewSlRibbonPrice"] as Double?
                )
            }
    }

    private fun candleRecord(bar: SliceBar): GenericRecord =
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

    private fun loadSlice(): List<SliceBar> =
        sliceFile.readLines()
            .drop(1) // header: open_time,open,high,low,close
            .filter { it.isNotBlank() }
            .map { line ->
                val cols = line.split(",")
                SliceBar(
                    openTime = OffsetDateTime.parse(cols[0], OPEN_TIME_FORMAT).toInstant().toEpochMilli(),
                    open = cols[1].toDouble(),
                    high = cols[2].toDouble(),
                    low = cols[3].toDouble(),
                    close = cols[4].toDouble()
                )
            }

    companion object {
        private const val SYMBOL = "BTCUSDT"
        private const val INTERVAL = "4h"
        private const val BAR_DURATION_MS = 4 * 60 * 60 * 1000L
    }

    private val sliceFile = File("src/test/resources/golden/btcusdt_4h_slice.csv")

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

private data class SliceBar(
    val openTime: Long,
    val open: Double,
    val high: Double,
    val low: Double,
    val close: Double
)

private data class Row(
    val openTime: Long,
    val ewSlPrice: Double?,
    val ewSlPct: Double?,
    val ewSlAtrPrice: Double?,
    val ewSlAtrPct: Double?,
    val ewSlSwingPrice: Double?,
    val ewSlRibbonPrice: Double?
)
