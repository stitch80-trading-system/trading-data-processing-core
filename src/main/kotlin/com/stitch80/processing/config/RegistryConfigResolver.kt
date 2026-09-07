package com.stitch80.processing.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigException
import com.typesafe.config.ConfigFactory
import com.typesafe.config.ConfigValueFactory
import io.micrometer.core.instrument.Counter
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

private val logger = KotlinLogging.logger {}

/**
 * [ConfigResolver] backed by the `config.instruments` compacted-topic global store (Phase 4
 * Task 6/7). Wraps a [ReadOnlyKeyValueStore] of `"<symbol>:<interval>"` -> `InstrumentConfig`
 * Avro records, and the [AppConfig] those records' overrides are layered onto.
 *
 * ## The store is attached, not constructed with
 *
 * The store does not exist as a live object until Kafka Streams actually restores the global
 * store at startup, which happens strictly after this resolver (and the topology that will
 * reference it) is built. [attachStore] is called exactly once, by `RegistryStoreProcessor.init`
 * -- the one processor Kafka Streams guarantees has a `ProcessorContext` for this exact store --
 * once that store is available. Every lookup treats a not-yet-attached store the same as an
 * empty one: fall back to HOCON, never throw. Until it is attached this resolver behaves like
 * [HoconConfigResolver], which is what keeps startup ordering from being a correctness hazard.
 *
 * ## Registry overrides are snake_case; HOCON is kebab-case
 *
 * `strategyOverrides` is authored in Postgres and published by `registry_publish.py` as plain
 * `json.dumps` of the `universe_member.strategy_overrides` jsonb column -- e.g.
 * `{"regime_filter":{"mode":"ADX"}}`. That module's own docstring is careful to say the LOOKUP
 * KEY (`"<symbol>:<interval>"`) needs no translation; it says nothing about the JSON body,
 * because the body does: `EmaWaveConfig.from` reads kebab-case HOCON paths
 * (`application.conf`'s own convention, e.g. `"regime-filter"`). Parsing the JSON straight into
 * HOCON and merging it would silently no-op -- `regime_filter` and `regime-filter` are unrelated
 * paths, so the override would sit next to the real config rather than shadow it, and every
 * registry-published override would be silently ignored in production. [parseOverrides]
 * rewrites every object key's underscores to hyphens before the merge (values -- including
 * ALL_CAPS_WITH_UNDERSCORES strategy names like `"ATR_OFFSET"` -- are left untouched) so the
 * override lands on exactly the path the HOCON merge already resolves.
 *
 * ## The fallback is the one HOCON overrides already use
 *
 * The registry supplies only the top layer of an existing merge: [AppConfig.hoconFallbackFor]
 * (the (symbol, interval) overload) computes the SAME symbol:interval -> interval -> default
 * fallback chain [AppConfig.emaWaveConfigFor] uses for HOCON overrides, so the registry layers
 * over the FULL three-level chain rather than just the interval layer -- getting this wrong once
 * already cost a Critical here: a registry record with an empty `strategyOverrides` (`"{}"`, the
 * common case) silently discarded a symbol's own HOCON tuning because the fallback used was only
 * interval-or-default, skipping the symbol:interval level entirely. The same rule written twice
 * is this project's most expensive recurring defect -- it has now cost a Critical, four
 * Importants and a Minor across one branch, and `ema_wave/execution.py` in the sibling
 * backtest-analyzer repo exists solely because of it. Do not reimplement this fallback here.
 *
 * ## Why every lookup re-checks the record's own storageSymbol/interval
 *
 * The store key is the concatenation `"<symbol>:<interval>"`, but storage symbols may
 * themselves contain colons (`"XYZ:GOLD"`), which makes that concatenation ambiguous as a bare
 * string: `symbol="XYZ", interval="GOLD:1d"` and `symbol="XYZ:GOLD", interval="1d"` concatenate
 * to the exact same key, `"XYZ:GOLD:1d"`. A lookup that only checked "did some record exist at
 * this key" would treat the first (wrong) split as a hit purely by string coincidence, silently
 * applying `"XYZ:GOLD"`'s tuning to whatever `"XYZ"` is. [matches] guards [isKnown] against this
 * by re-checking the record's own `storageSymbol`/`interval` fields -- populated by
 * `registry_publish.py` straight from separate database columns, never by splitting a combined
 * string, so they are the one unambiguous source of truth here.
 *
 * ## Why overrides are cached here, not read fresh from the store every time
 *
 * [onRecordChanged] is the single point of truth for `strategyOverrides` content, mirrored into
 * [overridesByKey] as each record is processed. [emaWaveConfigFor] reads that map rather than
 * calling `store.get(key)` directly, for two reasons: it is what actually makes a bare
 * `resolver.onRecordChanged(key, json)` call (as the unit tests do, with no separate store write)
 * take effect immediately, and it means a lookup never has to reconcile "the store has a newer
 * value than the generation counter admits yet" -- there is only one place strategyOverrides
 * live. [attachStore] remains the source for [isKnown]'s enabled/storageSymbol/interval checks,
 * which onRecordChanged's two-string signature has no room to carry.
 */
class RegistryConfigResolver(
    private val hocon: AppConfig,
    /**
     * No longer consulted by [isKnown] (see that function's KDoc) -- the drop decision moved to
     * `IndicatorProcessor`, which reads `appConfig.registry.enforceMembership` directly rather
     * than going through this resolver. Kept as a constructor parameter so `Main.kt`'s
     * construction and every existing test fixture need no signature change; it is otherwise
     * inert.
     */
    private val enforceMembership: Boolean = false,
    private val malformedOverrideCounter: Counter? = null,
    /**
     * Counts (symbol, interval) pairs that are absent from the registry, or present but
     * disabled -- incremented every time [isKnown] sees one, unconditionally.
     * `application.conf`'s own comment on `enforce-membership` promises unknown symbols are
     * "processed on HOCON defaults and only counted" when it is false; this is what makes that
     * true instead of aspirational. The DROP decision is made by the caller (`IndicatorProcessor`,
     * gated on its own `appConfig.registry.enforceMembership`), not by [isKnown]'s return value --
     * [isKnown] answers only the membership question its name asks.
     */
    private val unknownSymbolCounter: Counter? = null
) : ConfigResolver {

    @Volatile
    private var store: ReadOnlyKeyValueStore<String, GenericRecord>? = null

    private val generationCounter = AtomicLong(0)

    /** "symbol:interval" -> current strategyOverrides JSON. See class KDoc for why this exists. */
    private val overridesByKey = ConcurrentHashMap<String, String>()

    /** Keyed on (symbol:interval, generation) so a generation bump naturally stops hitting stale entries. */
    private val cache = ConcurrentHashMap<CacheKey, EmaWaveConfig>()

    private data class CacheKey(val key: String, val generation: Long)

    /** Called exactly once, by `RegistryStoreProcessor.init`, once the global store is restored. */
    fun attachStore(store: ReadOnlyKeyValueStore<String, GenericRecord>) {
        this.store = store
    }

    override fun emaWaveConfigFor(symbol: String, interval: String): EmaWaveConfig {
        val key = "$symbol:$interval"
        val overridesJson = overridesByKey[key]
            ?: recordFor(key, symbol, interval)?.get("strategyOverrides")?.toString()
            ?: return hocon.emaWaveConfigFor(symbol, interval)

        return cache.computeIfAbsent(CacheKey(key, generationCounter.get())) {
            buildConfig(key, symbol, interval, overridesJson)
        }
    }

    /**
     * Parses [overridesJson] and merges it over the FULL HOCON chain for (symbol, interval) --
     * see this class's KDoc, "The fallback is the one HOCON overrides already use" -- containing
     * failures from either step. [parseOverrides] already contains malformed JSON; this ALSO
     * contains a well-formed-but-wrong-typed override, e.g. `{"cooldown":{"cooldown_bars":"many"}}`
     * parses fine but throws `ConfigException.WrongType` out of [EmaWaveConfig.from]'s `getInt`
     * call. `strategyOverrides` is a free-form jsonb column with no schema validation before it
     * reaches here, so this must not propagate either: one bad registry row would otherwise kill
     * the stream thread for every other symbol, exactly the failure mode [parseOverrides] already
     * guards against for syntax errors.
     */
    private fun buildConfig(key: String, symbol: String, interval: String, overridesJson: String): EmaWaveConfig {
        val overrideConfig = parseOverrides(overridesJson, key)
        return try {
            EmaWaveConfig.from(overrideConfig.withFallback(hocon.hoconFallbackFor(symbol, interval)))
        } catch (e: ConfigException) {
            logger.warn(e) { "Well-formed but invalid strategyOverrides for $key; using HOCON defaults" }
            malformedOverrideCounter?.increment()
            hocon.emaWaveConfigFor(symbol, interval)
        }
    }

    /**
     * True if (symbol, interval) is a known, enabled member of the registry -- the truthful
     * membership answer this function's name asks, independent of [enforceMembership]. The drop
     * decision this return value used to gate directly now belongs to the caller (see
     * `IndicatorProcessor`, which reads its own `appConfig.registry.enforceMembership`) -- see
     * [ConfigResolver.isKnown]'s KDoc. [unknownSymbolCounter] is incremented whenever the record
     * does not reflect a known, enabled instrument, unconditionally.
     */
    override fun isKnown(symbol: String, interval: String): Boolean {
        val record = recordFor("$symbol:$interval", symbol, interval)
        val enabled = record?.get("enabled") as? Boolean ?: false
        if (!enabled) unknownSymbolCounter?.increment()
        return enabled
    }

    /** Looks up [key] and returns it only if it actually [matches] the queried (symbol, interval). */
    private fun recordFor(key: String, symbol: String, interval: String): GenericRecord? =
        store?.get(key)?.takeIf { matches(it, symbol, interval) }

    /** See this class's KDoc, "Why every lookup re-checks the record's own storageSymbol/interval". */
    private fun matches(record: GenericRecord, symbol: String, interval: String): Boolean =
        record.get("storageSymbol")?.toString() == symbol && record.get("interval")?.toString() == interval

    override fun generation(): Long = generationCounter.get()

    /**
     * Called by `RegistryStoreProcessor` when [key]'s `strategyOverrides` genuinely changed
     * value. Records the new value -- this is the one place strategyOverrides content lives, see
     * class KDoc -- and bumps the generation, which is what invalidates [IndicatorProcessor]'s
     * detector cache (see that class's `detectorsGeneration`).
     */
    fun onRecordChanged(key: String, overridesJson: String) {
        overridesByKey[key] = overridesJson
        generationCounter.incrementAndGet()
        logger.debug { "Registry override changed for $key to $overridesJson, generation is now ${generationCounter.get()}" }
    }

    /**
     * Called by `RegistryStoreProcessor` when [key]'s record was rewritten but `strategyOverrides`
     * did not change. Deliberately a no-op -- generation is NOT bumped: rebuilding on every
     * record, changed or not, would discard warm indicator state on every bar, a correctness bug
     * that looks like a performance one -- see IndicatorProcessor's detector-cache KDoc.
     */
    fun onRecordUnchanged(key: String) {
        logger.debug { "Registry record unchanged for $key, generation stays at ${generationCounter.get()}" }
    }

    /**
     * Called by `RegistryStoreProcessor` for a tombstone: [key] left the active universe.
     * Removes it from [overridesByKey] outright (rather than recording "{}") so a later lookup
     * falls all the way through to HOCON via [emaWaveConfigFor]'s own fallback, exactly like a
     * key that was never in the registry. `isKnown` already reflects this independently once
     * `RegistryStoreProcessor` deletes the key from the store itself.
     */
    fun onRecordRemoved(key: String) {
        overridesByKey.remove(key)
        generationCounter.incrementAndGet()
        logger.debug { "Registry record removed for $key, generation is now ${generationCounter.get()}" }
    }

    /**
     * Parses [overridesJson] as HOCON/JSON and rewrites its keys to kebab-case -- see this
     * class's KDoc, "Registry overrides are snake_case; HOCON is kebab-case". Malformed JSON
     * (or any other parse failure) must not propagate: one bad registry row would otherwise take
     * down the stream thread for every other symbol. Falls back to an empty overlay -- which
     * `withFallback` turns into "just the HOCON defaults" -- and counts the occurrence instead.
     */
    private fun parseOverrides(overridesJson: String, key: String): Config =
        try {
            val unwrapped = ConfigFactory.parseString(overridesJson).root().unwrapped()
            @Suppress("UNCHECKED_CAST")
            ConfigValueFactory.fromMap(kebabizeKeys(unwrapped) as Map<String, Any?>).toConfig()
        } catch (e: ConfigException) {
            logger.warn(e) { "Malformed strategyOverrides for $key; using HOCON defaults" }
            malformedOverrideCounter?.increment()
            ConfigFactory.empty()
        }

    /** Recursively renames object keys only; list elements and scalar values are untouched. */
    @Suppress("UNCHECKED_CAST")
    private fun kebabizeKeys(value: Any?): Any? = when (value) {
        is Map<*, *> -> value.entries.associate { (k, v) -> (k as String).replace('_', '-') to kebabizeKeys(v) }
        is List<*> -> value.map { kebabizeKeys(it) }
        else -> value
    }
}
