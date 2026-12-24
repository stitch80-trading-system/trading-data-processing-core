package com.stitch80.processing.config

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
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
    fun `registry overrides layer over the full hocon chain, not just the interval layer`() {
        // XYZ:GOLD:1d's only HOCON override is regime-filter.mode=ADX, set at the SYMBOL level --
        // application.conf has no bare "1d" interval-level override at all. The registry override
        // below touches a DIFFERENT field (cooldown), so the two layers are observably distinct:
        // if the merge fell back to interval-or-default instead of the full
        // symbol:interval-or-interval-or-default chain, XYZ:GOLD's own ADX tuning would silently
        // vanish even though the registry never touched regime-filter at all. A fixture where the
        // registry sets the SAME field to the SAME value as the HOCON symbol override (the
        // previous version of this test) cannot tell "layered over the full chain" apart from
        // "layered over just the interval layer" apart from "registry ignored entirely" -- all
        // three produce ADX. This is the fixture shape that let the fallback defect go unnoticed.
        val resolver = registryResolverWith("XYZ:GOLD:1d" to """{"cooldown":{"cooldown_bars":5}}""")
        val cfg = resolver.emaWaveConfigFor("XYZ:GOLD", "1d")
        assertEquals("ADX", cfg.regimeFilter.mode)                // from XYZ:GOLD's own HOCON override
        assertEquals(5, cfg.cooldown.cooldownBars)                // from the registry, layered on top
        assertEquals(appConfig.emaWave.ribbon, cfg.ribbon)        // untouched
        assertEquals(appConfig.emaWave.stopLoss, cfg.stopLoss)    // untouched
    }

    @Test
    fun `an empty override object yields exactly the hocon result for that symbol`() {
        // BTCUSDT:1d (the previous version of this test) has no HOCON symbol override, so "fell
        // back to the right chain" and "fell back to bare defaults" look identical for it -- this
        // is exactly the fixture coincidence that let the fallback defect go unnoticed. XYZ:GOLD:1d
        // DOES have one (regime-filter.mode=ADX): an empty registry override ("{}", the common
        // case -- 216 of 222 real registry records carry it) must still resolve to THAT, not to
        // bare defaults. Before the fix this returned "NONE".
        val resolver = registryResolverWith("XYZ:GOLD:1d" to "{}")
        assertEquals(appConfig.emaWaveConfigFor("XYZ:GOLD", "1d"), resolver.emaWaveConfigFor("XYZ:GOLD", "1d"))
        assertEquals("ADX", resolver.emaWaveConfigFor("XYZ:GOLD", "1d").regimeFilter.mode)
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

    @Test
    fun `a well-formed but wrong-typed override leaves the instrument on hocon defaults and does not throw`() {
        // Valid JSON, invalid semantically: strategyOverrides is a free-form jsonb column with no
        // schema validation before it reaches here. This parses fine (unlike the test above) but
        // throws ConfigException.WrongType out of EmaWaveConfig.from's getInt call -- OUTSIDE
        // parseOverrides' own try/catch, which only guards the parse step. One row of this shape
        // must not kill the stream thread for every other symbol either.
        val counter = SimpleMeterRegistry().counter("test-malformed-override-counter")
        val resolver = registryResolverWith(
            "BTCUSDT:1d" to """{"cooldown":{"cooldown_bars":"many"}}""",
            malformedOverrideCounter = counter
        )
        assertEquals(appConfig.emaWave, resolver.emaWaveConfigFor("BTCUSDT", "1d"))
        assertEquals(1.0, counter.count())
    }

    @Test
    fun `an unknown symbol is not known when enforceMembership is false, and is still counted`() {
        // isKnown is a pure membership question -- the DROP decision moved to
        // IndicatorProcessor, which gates on appConfig.registry.enforceMembership directly
        // instead of on this return value. Before this fix, isKnown's return value was itself
        // gated by enforceMembership (`!enforceMembership || enabled`), so with the registry
        // enabled but enforcement off -- RegistryConfig's own documented first rollout stage --
        // isKnown reported every unknown symbol as known. That made OverrideKeyValidator
        // vacuous exactly when an operator would most want its warning, right before flipping
        // enforcement on.
        val counter = SimpleMeterRegistry().counter("test-unknown-symbol-counter-off")
        val resolver = registryResolverWith(enforceMembership = false, unknownSymbolCounter = counter)
        assertFalse(resolver.isKnown("DOGEUSDT", "1d")) // truthful: not known, regardless of enforcement
        assertEquals(1.0, counter.count())               // still counted
    }

    @Test
    fun `an unknown symbol is not known when enforceMembership is true, and is still counted`() {
        // Same claim as the false-enforcement test above, with the flag flipped -- isKnown's
        // answer (and the counter) must not depend on enforceMembership either way.
        val counter = SimpleMeterRegistry().counter("test-unknown-symbol-counter-on")
        val resolver = registryResolverWith(enforceMembership = true, unknownSymbolCounter = counter)
        assertFalse(resolver.isKnown("DOGEUSDT", "1d"))
        assertEquals(1.0, counter.count())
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
        disabled: Set<String> = emptySet(),
        enforceMembership: Boolean = true,
        malformedOverrideCounter: Counter? = null,
        unknownSymbolCounter: Counter? = null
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
        val resolver = RegistryConfigResolver(
            hocon = appConfig,
            enforceMembership = enforceMembership,
            malformedOverrideCounter = malformedOverrideCounter,
            unknownSymbolCounter = unknownSymbolCounter
        )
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
