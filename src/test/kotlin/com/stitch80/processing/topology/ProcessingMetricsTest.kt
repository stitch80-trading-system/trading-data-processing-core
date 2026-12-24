package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.ConfigResolver
import com.stitch80.processing.config.HoconConfigResolver
import com.stitch80.processing.metrics.MetricsServer
import com.stitch80.processing.metrics.ProcessingMetrics
import com.stitch80.processing.metrics.SkipReason
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import com.stitch80.processing.state.IndicatorState
import com.stitch80.processing.state.IndicatorStateSerde
import io.micrometer.core.instrument.MeterRegistry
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

class ProcessingMetricsTest {

    private val metrics = MetricsServer(AppConfig.load().metrics)

    @Test
    fun `candles, signals and durations are recorded by the running topology`() {
        TopologyHarness(metricsServer = metrics).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, sellReadyState())
            harness.pipeSellBar()
            harness.pipe(1, high = 101.0, low = 99.0, close = 100.0)
        }

        assertThat(metrics.candlesProcessed.count()).isEqualTo(2.0)
        assertThat(metrics.signalsGenerated.count()).isEqualTo(1.0)
        assertThat(metrics.sellSignals.count()).isEqualTo(1.0)
        assertThat(metrics.buySignals.count()).isEqualTo(0.0)
        assertThat(metrics.processingTime.count()).isEqualTo(2L)
    }

    @Test
    fun `candles dropped by registry membership and unparseable records are counted as skipped`() {
        val registry = SimpleMeterRegistry()
        val base = AppConfig.load()
        val enforcing = base.copy(registry = base.registry.copy(enforceMembership = true))
        val nothingKnown = object : ConfigResolver by HoconConfigResolver(base) {
            override fun isKnown(symbol: String, interval: String) = false
        }
        val context: MockProcessorContext<String, GenericRecord> = MockProcessorContext(
            Properties().apply {
                put(StreamsConfig.APPLICATION_ID_CONFIG, "processing-metrics-test")
                put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            }
        )
        val store: KeyValueStore<String, IndicatorState> = Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(IndicatorProcessor.STATE_STORE_NAME),
            Serdes.String(),
            IndicatorStateSerde()
        ).withLoggingDisabled().withCachingDisabled().build()
        store.init(context.getStateStoreContext(), store)
        context.addStateStore(store)
        val processor = IndicatorProcessor(
            enforcing, configResolver = nothingKnown, metrics = ProcessingMetrics(registry), clock = TopologyHarness.CLOCK
        )
        processor.init(context)

        processor.process(record(TopologyHarness.candle(0, high = 101.0, low = 99.0, close = 100.0)))
        processor.process(record(TopologyHarness.candle(1, high = 101.0, low = 99.0, close = 100.0, isClosed = false)))
        processor.process(record(GenericData.Record(SchemaBuilder.record("Other").fields().requiredString("symbol").endRecord())
            .apply { put("symbol", "X") }))

        assertThat(skipped(registry)).isEqualTo(3.0)
    }

    @Test
    fun `a replayed warmup candle that was already processed is counted as stale`() {
        val headers = listOf(IndicatorProcessor.WARMUP_HEADER, IndicatorProcessor.RESET_STATE_HEADER)
        TopologyHarness(metricsServer = metrics).use { harness ->
            repeat(2) { harness.pipe(0, high = 101.0, low = 99.0, close = 100.0, headers = headers) }
        }

        assertThat(metrics.candlesProcessed.count()).isEqualTo(1.0)
        assertThat(metrics.processing.skipped(SkipReason.STALE).count()).isEqualTo(1.0)
        assertThat(metrics.processingTime.count()).isEqualTo(1L)
    }

    private fun record(value: GenericRecord) = Record(TopologyHarness.SYMBOL, value, 0L)

    private fun skipped(registry: MeterRegistry): Double =
        registry.find("processing.candles.total").tag("type", "skipped").counters().sumOf { it.count() }
}
