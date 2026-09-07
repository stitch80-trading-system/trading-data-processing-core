package com.stitch80.processing.config

import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.streams.state.KeyValueIterator
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * Unit coverage for [HoconConfigResolver] and [RegistryConfigResolver] in isolation from Kafka
 * Streams -- [registryResolverWith] attaches a hand-built [ReadOnlyKeyValueStore] fake directly,
 * the same way `RegistryStoreProcessor.init` attaches the real global store in production. See
 * [RegistryTopologyTest] for the end-to-end version, driven through the real topology.
 */
class RegistryConfigResolverTest {

    private val appConfig = AppConfig.load()

    @Test
    fun `hocon resolver reproduces the three-level merge exactly`() {
        val resolver = HoconConfigResolver(appConfig)
        assertEquals(appConfig.emaWaveConfigFor("XYZ:GOLD", "1d"), resolver.emaWaveConfigFor("XYZ:GOLD", "1d"))
        assertEquals("ADX", resolver.emaWaveConfigFor("XYZ:GOLD", "1d").regimeFilter.mode)
        assertEquals("NONE", resolver.emaWaveConfigFor("BTCUSDT", "4h").regimeFilter.mode)
    }

    @Test
    fun `hocon resolver treats every symbol as known`() {
        // Without a registry there is nothing to be unknown against; the engine must not
        // start dropping candles the moment this seam is introduced.
        assertTrue(HoconConfigResolver(appConfig).isKnown("ANYTHING", "4h"))
    }

    @Test
    fun `registry overrides layer over hocon defaults, not replace them`() {
        // The registry sends only {"regime_filter":{"mode":"ADX"}}. Every other field --
        // ribbon periods, stop-loss, cooldown -- must still come from application.conf.
        val resolver = registryResolverWith("XYZ:GOLD:1d" to """{"regime_filter":{"mode":"ADX"}}""")
        val cfg = resolver.emaWaveConfigFor("XYZ:GOLD", "1d")
        assertEquals("ADX", cfg.regimeFilter.mode)
        assertEquals(appConfig.emaWave.ribbon, cfg.ribbon)        // untouched
        assertEquals(appConfig.emaWave.stopLoss, cfg.stopLoss)    // untouched
        assertEquals(appConfig.emaWave.cooldown, cfg.cooldown)    // untouched
    }

    @Test
    fun `an empty override object yields exactly the hocon default`() {
        val resolver = registryResolverWith("BTCUSDT:1d" to "{}")
        assertEquals(appConfig.emaWave, resolver.emaWaveConfigFor("BTCUSDT", "1d"))
    }

    @Test
    fun `symbols containing colons resolve correctly`() {
        // "XYZ:GOLD:1d" has three segments. Splitting on the FIRST colon yields symbol
        // "XYZ" and silently resolves every HIP-3 instrument to defaults.
        val resolver = registryResolverWith("XYZ:GOLD:1d" to """{"regime_filter":{"mode":"ADX"}}""")
        assertEquals("ADX", resolver.emaWaveConfigFor("XYZ:GOLD", "1d").regimeFilter.mode)
        assertFalse(resolver.isKnown("XYZ", "GOLD:1d"))
    }

    @Test
    fun `a symbol absent from the registry is not known and falls back to hocon defaults`() {
        val resolver = registryResolverWith("BTCUSDT:1d" to "{}")
        assertFalse(resolver.isKnown("DOGEUSDT", "1d"))
        // Resolution still returns defaults rather than throwing: the drop decision belongs
        // to the processor, which counts it; a throw here would kill the stream thread.
        assertEquals(appConfig.emaWave, resolver.emaWaveConfigFor("DOGEUSDT", "1d"))
    }

    @Test
    fun `a disabled member is not known`() {
        val resolver = registryResolverWith(disabled = setOf("BTCUSDT:1d"))
        assertFalse(resolver.isKnown("BTCUSDT", "1d"))
    }

    @Test
    fun `generation advances when a record changes and is stable when it does not`() {
        val resolver = registryResolverWith("BTCUSDT:1d" to "{}")
        val g0 = resolver.generation()
        resolver.onRecordUnchanged("BTCUSDT:1d")
        assertEquals(g0, resolver.generation())
        resolver.onRecordChanged("BTCUSDT:1d", """{"regime_filter":{"mode":"ADX"}}""")
        assertTrue(resolver.generation() > g0)
    }

    @Test
    fun `malformed override json leaves the instrument on hocon defaults and does not throw`() {
        // A bad registry row must not take down the stream thread for every other symbol.
        val resolver = registryResolverWith("BTCUSDT:1d" to "{not json")
        assertEquals(appConfig.emaWave, resolver.emaWaveConfigFor("BTCUSDT", "1d"))
    }

    // ── Test fixture ─────────────────────────────────────────────────────────────────────
    //
    // Builds a RegistryConfigResolver with enforceMembership=true (so isKnown actually checks
    // the fake store's content rather than short-circuiting true) and a hand-rolled
    // ReadOnlyKeyValueStore fake standing in for the real global store. Each combinedKey
    // ("XYZ:GOLD:1d") is split on the LAST colon into storageSymbol/interval, exactly as the
    // real store's keys must be interpreted -- see RegistryConfigResolver's "storageSymbol"
    // KDoc section for why the record carries them as separate fields rather than trusting the
    // concatenated key string.

    private fun registryResolverWith(
        vararg overrides: Pair<String, String>,
        disabled: Set<String> = emptySet()
    ): RegistryConfigResolver {
        val allKeys = overrides.map { it.first }.toSet() + disabled
        val records = allKeys.associateWith { combinedKey ->
            val overridesJson = overrides.toMap()[combinedKey] ?: "{}"
            instrumentConfigRecord(
                storageSymbol = combinedKey.substringBeforeLast(":"),
                interval = combinedKey.substringAfterLast(":"),
                overridesJson = overridesJson,
                enabled = combinedKey !in disabled
            )
        }
        val resolver = RegistryConfigResolver(hocon = appConfig, enforceMembership = true)
        resolver.attachStore(FakeRegistryStore(records))
        return resolver
    }

    private fun instrumentConfigRecord(
        storageSymbol: String,
        interval: String,
        overridesJson: String,
        enabled: Boolean
    ): GenericRecord =
        GenericData.Record(instrumentConfigSchema).apply {
            put("storageSymbol", storageSymbol)
            put("interval", interval)
            put("strategyOverrides", overridesJson)
            put("enabled", enabled)
        }

    private val instrumentConfigSchema: Schema = SchemaBuilder.record("InstrumentConfig").fields()
        .requiredString("storageSymbol")
        .requiredString("interval")
        .requiredString("strategyOverrides")
        .requiredBoolean("enabled")
        .endRecord()
}

/**
 * Minimal [ReadOnlyKeyValueStore] fake for unit-testing [RegistryConfigResolver] without Kafka
 * Streams. The resolver only ever calls [get]; the rest exist purely to satisfy the interface.
 */
private class FakeRegistryStore(
    private val records: Map<String, GenericRecord>
) : ReadOnlyKeyValueStore<String, GenericRecord> {
    override fun get(key: String): GenericRecord? = records[key]

    override fun range(from: String?, to: String?): KeyValueIterator<String, GenericRecord> =
        throw UnsupportedOperationException("not needed by RegistryConfigResolver")

    override fun all(): KeyValueIterator<String, GenericRecord> =
        throw UnsupportedOperationException("not needed by RegistryConfigResolver")

    override fun approximateNumEntries(): Long = records.size.toLong()
}
