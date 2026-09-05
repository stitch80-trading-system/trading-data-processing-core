package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.state.IndicatorState
import com.stitch80.processing.state.IndicatorStateSerde
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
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
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.Properties

/**
 * When the HTF veto is enabled but the higher-timeframe state is absent from the
 * task-local store (e.g. a co-partitioning drift routed the HTF candles to another
 * task), the signal passes through unvetoed. That pass-through must be observable:
 * a Micrometer counter increments on every occurrence.
 *
 * Uses the production config ("1h" override → htf-veto against "4h", pinned by
 * HtfVetoConfigTest) and seeds a pending-veto state so process() reaches
 * applyHtfVeto without having to organically produce a signal.
 */
class IndicatorProcessorHtfObservabilityTest {

    private val config = AppConfig.load()
    private lateinit var counter: Counter
    private lateinit var context: MockProcessorContext<String, GenericRecord>
    private lateinit var store: KeyValueStore<String, IndicatorState>
    private lateinit var processor: IndicatorProcessor

    @BeforeEach
    fun setUp() {
        counter = SimpleMeterRegistry().counter("processing.htf_veto.missing_state")

        val props = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "htf-observability-test")
            put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        }
        context = MockProcessorContext(props)

        store = Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(IndicatorProcessor.STATE_STORE_NAME),
            Serdes.String(),
            IndicatorStateSerde()
        ).withLoggingDisabled().withCachingDisabled().build()
        store.init(context.getStateStoreContext(), store)
        context.addStateStore(store)

        processor = IndicatorProcessor(appConfig = config, htfStateMissingCounter = counter)
        processor.init(context)
    }

    @Test
    fun `missing HTF state increments counter and passes deferred signal through`() {
        store.put("TESTUSDT:1h", pendingVetoState())

        processor.process(Record("TESTUSDT", candle("TESTUSDT", "1h"), OPEN_TIME))

        assertThat(counter.count())
            .describedAs("counter must record the unvetoed pass-through")
            .isEqualTo(1.0)
        val signals = context.forwarded()
            .filter { it.childName().orElse(null) == IndicatorProcessor.SIGNALS_SINK_NAME }
        assertThat(signals)
            .describedAs("signal must still pass through (graceful degradation)")
            .hasSize(1)
    }

    @Test
    fun `present HTF state does not increment the missing-state counter`() {
        store.put("TESTUSDT:1h", pendingVetoState())
        // HTF state exists with NaN indicators → veto check runs but does not veto
        store.put("TESTUSDT:4h", IndicatorState())

        processor.process(Record("TESTUSDT", candle("TESTUSDT", "1h"), OPEN_TIME))

        assertThat(counter.count()).isEqualTo(0.0)
    }

    // ── Fixtures ──────────────────────────────────────────────────────────

    companion object {
        private const val OPEN_TIME = 1_750_000_000_000L
    }

    private fun pendingVetoState() = IndicatorState().apply {
        pendingVetoSignal = "BUY"
        pendingVetoSignalType = "DIVERGENCE"
        pendingVetoSignalSource = "DIVERGENCE_MOMENTUM"
        pendingVetoExpiry = -1  // never expires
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
        .endRecord()

    private fun candle(symbol: String, interval: String): GenericRecord =
        GenericData.Record(klineSchema).apply {
            put("symbol", symbol)
            put("interval", interval)
            put("openTime", OPEN_TIME)
            put("closeTime", OPEN_TIME + 3_599_999L)
            put("open", 100.0)
            put("high", 101.0)
            put("low", 99.0)
            put("close", 100.5)
            put("baseVolume", "10.0")
            put("quoteVolume", "1000.0")
            put("numberOfTrades", 42L)
            put("isClosed", true)
        }
}
