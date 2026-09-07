package com.stitch80.processing.kafka

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.ConfigResolver
import com.stitch80.processing.config.EmaWaveConfig
import com.stitch80.processing.config.RegistryConfigResolver
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.streams.errors.InvalidStateStoreException
import org.apache.kafka.streams.state.KeyValueIterator
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Test

class OverrideKeyValidatorTest {

    private val appConfig = AppConfig.load()

    private val topics = listOf(
        "raw.hyperliquid.klines.xyz_gold.1d",
        "raw.hyperliquid.klines.xyz_gold.4h",
        "raw.hyperliquid.klines.btc.1d",
        "raw.binance.klines.btcusdt.4h",
        "hist.hyperliquid.klines.xyz_nvda.1d"
    )

    @Test
    fun `prefixed HIP-3 key matches its sanitized topic`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:GOLD:1d"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `unprefixed key for a prefixed symbol is flagged as dead`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("GOLD:1d"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single()).contains("'GOLD:1d'").contains(".gold.1d")
    }

    @Test
    fun `key matching only a backtest topic is not flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:NVDA:1d"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `plain interval keys are never flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("1h", "4h", "1d"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `binance composite key resolves against binance topic`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("BTCUSDT:4h"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `wrong interval for an existing symbol is flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:GOLD:1h"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single()).contains(".xyz_gold.1h")
    }

    @Test
    fun `composite key without interval suffix is flagged as malformed`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:GOLD"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single()).contains("no interval suffix")
    }

    @Test
    fun `monthly interval is a valid suffix`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(
            setOf("XYZ:GOLD:1M"),
            listOf("raw.hyperliquid.klines.xyz_gold.1M")
        )
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `wrong-case key is flagged even though its lowercased form matches a topic`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("btcusdt:4h"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single())
            .contains("'btcusdt:4h'")
            .contains("does not match the wire symbol")
            .contains("raw.binance.klines.btcusdt.4h")
            .contains("use \"BTCUSDT:4h\"")
    }

    @Test
    fun `separator-mangled HIP-3 key using underscore instead of colon is flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ_GOLD:1d"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single())
            .contains("'XYZ_GOLD:1d'")
            .contains("does not match the wire symbol")
            .contains("raw.hyperliquid.klines.xyz_gold.1d")
            .contains("use \"XYZ:GOLD:1d\"")
    }

    // ── Registry-backed validation (Phase 4 Task 8) ─────────────────────────────────────────
    //
    // The eleven `ema-wave.overrides` keys in application.conf, and their real registry status
    // as verified this session: six correspond to symbols in the active universe, five were
    // written for Hyperliquid HIP-3 listings that never materialised on-venue and exist only as
    // Yahoo proxies -- dead config today, exactly what this validator exists to catch.

    private val elevenOverrideKeys = setOf(
        "XYZ:GOLD:1d", "XYZ:SILVER:1d", "XYZ:CL:1d", "XYZ:BRENTOIL:1d", "XYZ:COPPER:1d", "XYZ:NVDA:1d",
        "XYZ:NATGAS:1d", "XYZ:EUR:1d", "XYZ:GBP:1d", "XYZ:JPY:1d", "XYZ:DXY:1d"
    )

    private val sixLiveKeys = setOf(
        "XYZ:GOLD:1d", "XYZ:SILVER:1d", "XYZ:CL:1d", "XYZ:BRENTOIL:1d", "XYZ:COPPER:1d", "XYZ:NVDA:1d"
    )

    private val fiveDeadKeys = elevenOverrideKeys - sixLiveKeys

    @Test
    fun `reports the five dead HOCON keys against the seeded registry`() {
        val resolver = registryResolverWith(sixLiveKeys)
        val unmatched = OverrideKeyValidator.unmatchableKeys(
            sections = mapOf("ema-wave" to elevenOverrideKeys), resolver = resolver
        )
        assertThat(unmatched.sorted()).isEqualTo(fiveDeadKeys.sorted())
    }

    @Test
    fun `the six live keys are not reported`() {
        // The negative half -- a test asserting only that the five dead keys are flagged would
        // pass just as well if the implementation flagged all eleven. Assert both halves.
        val resolver = registryResolverWith(sixLiveKeys)
        val unmatched = OverrideKeyValidator.unmatchableKeys(
            sections = mapOf("ema-wave" to elevenOverrideKeys), resolver = resolver
        )
        assertThat(unmatched).noneMatch { it in sixLiveKeys }
    }

    @Test
    fun `plain interval keys are never reported against the registry`() {
        val resolver = registryResolverWith(setOf("BTCUSDT:1d"))
        val unmatched = OverrideKeyValidator.unmatchableKeys(
            sections = mapOf("ema-wave" to setOf("4h", "1d")), resolver = resolver
        )
        assertThat(unmatched).isEmpty()
    }

    @Test
    fun `with enforce-membership false the validator still reports the five dead keys`() {
        // RegistryConfig's own KDoc documents registry-enabled/enforce-membership-off as the
        // intended first rollout stage. Before the Important-2 fix, RegistryConfigResolver.isKnown
        // returned `!enforceMembership || enabled`, so with enforcement off this was true for
        // EVERY symbol -- live or dead -- and unmatchableKeys (which filters on `!isKnown(...)`)
        // reported nothing. That made this validator vacuous exactly at the rollout stage an
        // operator would most want its warning: right before flipping enforcement on. isKnown now
        // returns the truthful `enabled` regardless of enforcement, so this must report the same
        // five dead keys as the enforceMembership=true fixture above.
        val resolver = registryResolverWith(sixLiveKeys, enforceMembership = false)
        val unmatched = OverrideKeyValidator.unmatchableKeys(
            sections = mapOf("ema-wave" to elevenOverrideKeys), resolver = resolver
        )
        assertThat(unmatched.sorted()).isEqualTo(fiveDeadKeys.sorted())
    }

    // ── Important 1: the registry branch must never throw ───────────────────────────────────

    @Test
    fun `a resolver whose isKnown throws does not propagate out of warnOnUnmatchableKeys`() {
        // OverrideKeyValidator's own class KDoc says "this must never throw" -- Main.kt now calls
        // this AFTER streams.start(), so the registry's global store is live, and a real
        // InvalidStateStoreException (or anything else the store throws, e.g. mid-restore) is a
        // real possibility here, not a hypothetical. A dead override key is a tuning gap; an
        // uncaught exception from checking for one would take the whole engine down, which is
        // strictly worse than the problem this validator exists to catch.
        assertDoesNotThrow {
            OverrideKeyValidator.warnOnUnmatchableKeys(
                bootstrapServers = "unused:9092",
                patterns = emptyList(),
                sections = mapOf("ema-wave" to setOf("XYZ:GOLD:1d")),
                resolver = throwingResolver
            )
        }
    }

    private val throwingResolver = object : ConfigResolver {
        override fun emaWaveConfigFor(symbol: String, interval: String): EmaWaveConfig =
            throw UnsupportedOperationException("not used by warnOnUnmatchableKeys")

        override fun isKnown(symbol: String, interval: String): Boolean =
            throw InvalidStateStoreException("store is not yet restored")

        override fun generation(): Long = 0L
    }

    @Test
    fun `falls back to topic matching when no resolver is supplied`() {
        // Registry disabled must keep today's behaviour exactly -- including the subtle branch
        // where a key's folded form matches a topic but the key itself is not the exact wire
        // symbol (case-folded "btcusdt:4h", separator-mangled "XYZ_GOLD:1d"). A rewrite that only
        // reproduced the "matches no topic at all" branch would silently lose this one, and a
        // fixture without it would not catch that loss.
        val sections = mapOf(
            "ema-wave" to setOf("XYZ:GOLD:1d", "GOLD:1d", "btcusdt:4h", "XYZ_GOLD:1d", "BTCUSDT:4h", "4h")
        )
        val unmatched = OverrideKeyValidator.unmatchableKeys(sections = sections, resolver = null, topics = topics)
        assertThat(unmatched.sorted()).isEqualTo(listOf("GOLD:1d", "XYZ_GOLD:1d", "btcusdt:4h").sorted())
    }

    // ── Fixture: a registry resolver backed by a hand-built store, no Kafka Streams needed ──
    //
    // Mirrors RegistryConfigResolverTest's own fixture of the same name (that one is
    // file-private, so it cannot be reused across packages). enforceMembership defaults to true,
    // but isKnown's answer no longer depends on it either way (see RegistryConfigResolver.isKnown's
    // KDoc) -- the parameter is exposed here only so `with enforce-membership false the validator
    // still reports the five dead keys` can prove that explicitly, against the OTHER value.

    private fun registryResolverWith(
        knownMembers: Set<String>,
        enforceMembership: Boolean = true
    ): RegistryConfigResolver {
        val records = knownMembers.associateWith { combinedKey ->
            instrumentConfigRecord(
                storageSymbol = combinedKey.substringBeforeLast(":"),
                interval = combinedKey.substringAfterLast(":")
            )
        }
        return RegistryConfigResolver(hocon = appConfig, enforceMembership = enforceMembership).apply {
            attachStore(FakeRegistryStore(records))
        }
    }

    private fun instrumentConfigRecord(storageSymbol: String, interval: String): GenericRecord =
        GenericData.Record(instrumentConfigSchema).apply {
            put("storageSymbol", storageSymbol)
            put("interval", interval)
            put("strategyOverrides", "{}")
            put("enabled", true)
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
 * Streams -- see `RegistryConfigResolverTest`'s identical fixture for the original; that one is
 * file-private so it cannot be shared across packages.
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
