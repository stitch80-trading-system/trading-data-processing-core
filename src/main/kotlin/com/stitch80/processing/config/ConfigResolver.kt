package com.stitch80.processing.config

/**
 * Resolves the EMA Wave config for a (symbol, interval), reports whether that pair is a known
 * member of the active universe, and exposes a monotonic generation counter callers use to
 * invalidate their own derived caches when the underlying config changes.
 *
 * [HoconConfigResolver] is the default and the only implementation before Phase 4: it delegates
 * straight to [AppConfig.emaWaveConfigFor], so every existing caller -- including the Phase 3
 * golden-file test -- sees exactly the pre-Phase-4 resolution path. [RegistryConfigResolver]
 * (config/RegistryConfigResolver.kt) is the only other implementation, backed by the
 * `config.instruments` global store.
 */
interface ConfigResolver {
    fun emaWaveConfigFor(symbol: String, interval: String): EmaWaveConfig

    /**
     * True if (symbol, interval) is a known, enabled member of the active universe -- a pure
     * membership question, independent of whether an unknown pair is actually acted on. That
     * policy decision belongs to the caller (e.g. `IndicatorProcessor` gates the candle-drop on
     * its own `appConfig.registry.enforceMembership`, not on this return value). Always true for
     * [HoconConfigResolver]: without a registry there is nothing to be unknown against.
     */
    fun isKnown(symbol: String, interval: String): Boolean

    /** Monotonic; bumped whenever a registry record changes. Used to invalidate caches. */
    fun generation(): Long
}

/**
 * Config resolution before the instrument registry existed: every symbol is "known" -- without a
 * registry there is nothing to be unknown against, so the engine must not start dropping candles
 * the moment this seam is introduced -- and there is exactly one generation, forever. HOCON only
 * changes on a restart, which already rebuilds every cache from scratch.
 */
class HoconConfigResolver(private val appConfig: AppConfig) : ConfigResolver {

    override fun emaWaveConfigFor(symbol: String, interval: String): EmaWaveConfig =
        appConfig.emaWaveConfigFor(symbol, interval)

    override fun isKnown(symbol: String, interval: String): Boolean = true

    override fun generation(): Long = 0L
}
