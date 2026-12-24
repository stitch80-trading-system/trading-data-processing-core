package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.HoconConfigResolver
import com.stitch80.processing.config.RegistryConfigResolver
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
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import java.util.Properties

/**
 * Covers the [RegistryConfigResolver] seam inside [IndicatorProcessor] itself: the detector
 * cache invalidation `configResolver.generation()` drives, and the registry-membership drop
 * path. Complements [com.stitch80.processing.config.RegistryConfigResolverTest] (the resolver in
 * isolation) and [RegistryTopologyTest] (the same seam end-to-end through the real topology).
 *
 * `IndicatorProcessor.detectorsByKey` (IndicatorProcessor.kt) memoises per (symbol, interval) via
 * `computeIfAbsent` -- once built, a new registry record changes nothing on its own. This is
 * exactly what "hot reload without a restart" has to overcome, and it is easy to get half right:
 * clearing the cache on every bar would silently discard warm indicator state (a correctness bug
 * that looks like a performance one), so both directions -- rebuilds on a real change, does NOT
 * rebuild otherwise -- are covered here, the second via `assertSame` object identity rather than
 * merely an equal config value.
 */
class IndicatorProcessorRegistryTest {

    private val appConfig = AppConfig.load()

    @Test
    fun `detectors are rebuilt when the resolver generation advances`() {
        val resolver = registryResolverWith("BTCUSDT:1d" to "{}")
        val processor = IndicatorProcessor(appConfig, configResolver = resolver, clock = TopologyHarness.CLOCK)
        processor.init(mockContext())

        processor.process(Record(SYMBOL, candle("BTCUSDT", "1d"), 0L))
        assertNull(processor.detectorsForTest("BTCUSDT", "1d").adxCalc) // mode NONE -> no ADX

        resolver.onRecordChanged("BTCUSDT:1d", """{"regime_filter":{"mode":"ADX"}}""")
        processor.process(Record(SYMBOL, candle("BTCUSDT", "1d", bar = 1), 0L))
        assertNotNull(processor.detectorsForTest("BTCUSDT", "1d").adxCalc) // rebuilt
    }

    @Test
    fun `detectors are NOT rebuilt when the generation is unchanged`() {
        // Rebuilding on every record would discard warm indicator state each bar --
        // a correctness bug that looks like a performance one.
        val resolver = registryResolverWith("BTCUSDT:1d" to "{}")
        val processor = IndicatorProcessor(appConfig, configResolver = resolver, clock = TopologyHarness.CLOCK)
        processor.init(mockContext())

        processor.process(Record(SYMBOL, candle("BTCUSDT", "1d"), 0L))
        val first = processor.detectorsForTest("BTCUSDT", "1d")
        processor.process(Record(SYMBOL, candle("BTCUSDT", "1d", bar = 1), 0L))
        assertSame(first, processor.detectorsForTest("BTCUSDT", "1d"))
    }

    @Test
    fun `a candle for a symbol absent from the registry is dropped and counted`() {
        // The counter lives on RegistryConfigResolver.isKnown (it is the only thing that ever
        // evaluates real membership; see its KDoc) and increments unconditionally. The DROP
        // decision, however, now belongs to IndicatorProcessor itself, gated on its own
        // appConfig.registry.enforceMembership rather than on isKnown's return value -- so the
        // appConfig passed to the processor (not just the resolver fixture) must have
        // enforceMembership on for a drop to actually happen here.
        val counter = SimpleCounter()
        val resolver = registryResolverWith("BTCUSDT:1d" to "{}", unknownSymbolCounter = counter)
        val enforcingConfig = appConfig.copy(registry = appConfig.registry.copy(enforceMembership = true))
        val processor = IndicatorProcessor(enforcingConfig, configResolver = resolver, clock = TopologyHarness.CLOCK)
        val context = mockContext()
        processor.init(context)

        processor.process(Record(SYMBOL, candle("DOGEUSDT", "1d"), 0L))

        assertEquals(0, context.forwarded().size)
        assertEquals(1.0, counter.value())
    }

    @Test
    fun `with enforceMembership false an unknown symbol is processed but still counted`() {
        // application.conf's own comment on enforce-membership promises unknown symbols are
        // "processed on HOCON defaults and only counted" when it is false. This is the end-to-end
        // proof (RegistryConfigResolverTest covers isKnown()/the counter in isolation): the candle
        // is still forwarded, but the resolver counted the unknown symbol along the way.
        val counter = SimpleCounter()
        val resolver = registryResolverWith(
            "BTCUSDT:1d" to "{}",
            enforceMembership = false,
            unknownSymbolCounter = counter
        )
        val processor = IndicatorProcessor(appConfig, configResolver = resolver, clock = TopologyHarness.CLOCK)
        val context = mockContext()
        processor.init(context)

        processor.process(Record(SYMBOL, candle("DOGEUSDT", "1d"), 0L))

        assertEquals(1, context.forwarded().size) // processed, not dropped
        assertEquals(1.0, counter.value())          // but still counted
    }

    @Test
    fun `with the hocon resolver every candle is processed`() {
        // The enforcement must be opt-in. Defaulting it on would mean an unreachable
        // registry silently stops the whole pipeline.
        val processor = IndicatorProcessor(appConfig, configResolver = HoconConfigResolver(appConfig), clock = TopologyHarness.CLOCK)
        val context = mockContext()
        processor.init(context)

        processor.process(Record(SYMBOL, candle("DOGEUSDT", "1d"), 0L))

        assertEquals(1, context.forwarded().size)
    }

    // ── Fixtures ─────────────────────────────────────────────────────────────────────────

    private fun registryResolverWith(
        vararg overrides: Pair<String, String>,
        enforceMembership: Boolean = true,
        unknownSymbolCounter: Counter? = null
    ): RegistryConfigResolver {
        val records = overrides.associate { (combinedKey, overridesJson) ->
            combinedKey to instrumentConfigRecord(
                storageSymbol = combinedKey.substringBeforeLast(":"),
                interval = combinedKey.substringAfterLast(":"),
                overridesJson = overridesJson
            )
        }.toMutableMap()
        val resolver = RegistryConfigResolver(
            hocon = appConfig,
            enforceMembership = enforceMembership,
            unknownSymbolCounter = unknownSymbolCounter
        )
        resolver.attachStore(FakeRegistryStore(records))
        return resolver
    }

    private fun instrumentConfigRecord(storageSymbol: String, interval: String, overridesJson: String): GenericRecord =
        GenericData.Record(instrumentConfigSchema).apply {
            put("storageSymbol", storageSymbol)
            put("interval", interval)
            put("strategyOverrides", overridesJson)
            put("enabled", true)
        }

    private val instrumentConfigSchema: Schema = SchemaBuilder.record("InstrumentConfig").fields()
        .requiredString("storageSymbol")
        .requiredString("interval")
        .requiredString("strategyOverrides")
        .requiredBoolean("enabled")
        .endRecord()

    private fun mockContext(): MockProcessorContext<String, GenericRecord> {
        val props = Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "indicator-processor-registry-test")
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

        return context
    }

    private fun candle(symbol: String, interval: String, bar: Int = 0): GenericRecord =
        GenericData.Record(klineSchema).apply {
            put("symbol", symbol)
            put("interval", interval)
            put("openTime", OPEN_TIME + bar * BAR_DURATION_MS)
            put("closeTime", OPEN_TIME + (bar + 1) * BAR_DURATION_MS - 1)
            put("open", 100.0)
            put("high", 101.0)
            put("low", 99.0)
            put("close", 100.5)
            put("baseVolume", "10")
            put("quoteVolume", "1000")
            put("numberOfTrades", 5L)
            put("isClosed", true)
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

    companion object {
        private const val SYMBOL = "test-key" // record key is unused by IndicatorProcessor; candle's own symbol field drives everything
        private const val OPEN_TIME = 1_800_000_000_000L
        private const val BAR_DURATION_MS = 24 * 60 * 60 * 1000L
    }
}

/** Test double for [Counter] -- delegates every real method to a throwaway Micrometer counter. */
private class SimpleCounter : Counter by SimpleMeterRegistry().counter("test-counter") {
    fun value(): Double = count()
}

/**
 * Minimal [org.apache.kafka.streams.state.ReadOnlyKeyValueStore] fake, same shape as the one in
 * RegistryConfigResolverTest -- duplicated rather than shared because it is a few lines of test
 * scaffolding, not shared production logic.
 */
private class FakeRegistryStore(
    private val records: Map<String, GenericRecord>
) : org.apache.kafka.streams.state.ReadOnlyKeyValueStore<String, GenericRecord> {
    override fun get(key: String): GenericRecord? = records[key]

    override fun range(from: String?, to: String?): org.apache.kafka.streams.state.KeyValueIterator<String, GenericRecord> =
        throw UnsupportedOperationException("not needed by RegistryConfigResolver")

    override fun all(): org.apache.kafka.streams.state.KeyValueIterator<String, GenericRecord> =
        throw UnsupportedOperationException("not needed by RegistryConfigResolver")

    override fun approximateNumEntries(): Long = records.size.toLong()
}
