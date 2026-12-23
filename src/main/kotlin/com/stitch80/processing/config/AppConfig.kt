package com.stitch80.processing.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class AppConfig(
    val kafka: KafkaConfig,
    val indicators: IndicatorConfig,
    val emaWave: EmaWaveConfig,
    val emaWaveOverrides: Map<String, EmaWaveConfig>,
    /**
     * Raw `ema-wave` HOCON section, kept alongside the already-parsed [emaWave]/[emaWaveOverrides]
     * so [hoconFallbackFor] can be computed for an arbitrary (symbol, interval) later --
     * specifically by `RegistryConfigResolver`, which needs the SAME three-level fallback chain
     * (symbol:interval → interval → default) [emaWaveConfigFor] uses for HOCON overrides, for a
     * (symbol, interval) that may not have a HOCON override entry at all.
     */
    val emaWaveSection: Config,
    val health: HealthConfig,
    val metrics: MetricsConfig,
    val registry: RegistryConfig
) {
    /** 3-level override chain for EMA Wave: symbol:interval → interval → default. */
    fun emaWaveConfigFor(symbol: String, interval: String): EmaWaveConfig =
        emaWaveOverrides["$symbol:$interval"]
            ?: emaWaveOverrides[interval]
            ?: emaWave

    /** Instance-level convenience wrapper — see the companion overload for the actual logic. */
    fun hoconFallbackFor(interval: String): Config = hoconFallbackFor(emaWaveSection, interval)

    /**
     * Instance-level convenience wrapper for the (symbol, interval) overload -- see the
     * companion overload for the actual logic. `RegistryConfigResolver` calls this one: it needs
     * the FULL three-level chain (symbol:interval → interval → default) as a [Config] so a
     * registry override can be layered on top of all three levels, not just the interval one.
     */
    fun hoconFallbackFor(symbol: String, interval: String): Config = hoconFallbackFor(emaWaveSection, symbol, interval)

    companion object {
        fun load(): AppConfig = from(ConfigFactory.load().getConfig("app"))

        /** Builds AppConfig from an already-resolved `app` config node. */
        fun from(config: Config): AppConfig {
            val emaWaveSection = config.getConfig("ema-wave")
            val defaultEmaWave = EmaWaveConfig.from(emaWaveSection)

            return AppConfig(
                kafka = KafkaConfig.from(config.getConfig("kafka")),
                indicators = IndicatorConfig.from(config.getConfig("indicators")),
                emaWave = defaultEmaWave,
                emaWaveOverrides = parseEmaWaveOverrides(emaWaveSection),
                emaWaveSection = emaWaveSection,
                health = HealthConfig.from(config.getConfig("health")),
                metrics = MetricsConfig.from(config.getConfig("metrics")),
                registry = RegistryConfig.from(config.getConfig("registry"))
            )
        }

        /**
         * Parses the optional `ema-wave.overrides` section.
         * Same 3-level merge pattern as signal overrides.
         */
        private fun parseEmaWaveOverrides(emaWaveConfig: Config): Map<String, EmaWaveConfig> {
            if (!emaWaveConfig.hasPath("overrides")) return emptyMap()

            val overridesConfig = emaWaveConfig.getConfig("overrides")
            val allKeys: Set<String> = overridesConfig.root().keys.toSet()

            return allKeys.associateWith { key ->
                val rawOverride = overridesConfig.getConfig("\"$key\"")
                // Plain interval keys ("1d") fall back straight to the defaults; composite
                // keys ("XYZ:GOLD:1d") fall back to whatever the LAST-colon interval resolves
                // to via hoconFallbackFor -- exactly the interval-override-or-default choice
                // that function makes, kept here as a single call so it is never duplicated.
                val fallback = if (":" in key) {
                    hoconFallbackFor(emaWaveConfig, key.substringAfterLast(":"))
                } else {
                    emaWaveConfig.withoutPath("overrides")
                }
                EmaWaveConfig.from(rawOverride.withFallback(fallback))
            }
        }

        /**
         * The HOCON fallback for [interval] in the 3-level EMA Wave merge chain
         * (symbol:interval → interval → default): the interval-level override under
         * `ema-wave.overrides` merged over the plain `ema-wave` defaults if one exists, else the
         * defaults alone.
         *
         * Shared by [parseEmaWaveOverrides] (HOCON overrides) and `RegistryConfigResolver`
         * (registry overrides) so the fallback-selection rule is written in exactly ONE place.
         * The same rule written twice is this project's most expensive recurring defect -- see
         * RegistryConfigResolver.kt's KDoc. Do not reimplement this elsewhere.
         */
        fun hoconFallbackFor(emaWaveConfig: Config, interval: String): Config {
            val defaultFallback = if (emaWaveConfig.hasPath("overrides")) {
                emaWaveConfig.withoutPath("overrides")
            } else {
                emaWaveConfig
            }
            if (!emaWaveConfig.hasPath("overrides")) return defaultFallback

            val overridesConfig = emaWaveConfig.getConfig("overrides")
            return if (overridesConfig.hasPath("\"$interval\"")) {
                overridesConfig.getConfig("\"$interval\"").withFallback(defaultFallback)
            } else {
                defaultFallback
            }
        }

        /**
         * The (symbol, interval) sibling of the overload above: the symbol:interval-level
         * override under `ema-wave.overrides`, if one exists, merged over [hoconFallbackFor] for
         * [interval] alone. This is the [Config] counterpart of the [EmaWaveConfig] that
         * [AppConfig.emaWaveConfigFor] resolves for the same (symbol, interval) -- the FULL
         * three-level chain, not just the interval layer -- because `RegistryConfigResolver`
         * needs a [Config] it can layer a registry override on top of via `withFallback`, not a
         * pre-parsed [EmaWaveConfig] it cannot merge into.
         *
         * Reuses the overload above for the interval level so the interval-or-default rule stays
         * written in exactly one place; only the symbol:interval layer is new here. Do NOT
         * reimplement the interval-or-default choice inline -- see this class's own KDoc on why
         * the same rule written twice is this project's most expensive recurring defect.
         */
        fun hoconFallbackFor(emaWaveConfig: Config, symbol: String, interval: String): Config {
            val intervalFallback = hoconFallbackFor(emaWaveConfig, interval)
            if (!emaWaveConfig.hasPath("overrides")) return intervalFallback

            val overridesConfig = emaWaveConfig.getConfig("overrides")
            val symbolIntervalKey = "$symbol:$interval"
            return if (overridesConfig.hasPath("\"$symbolIntervalKey\"")) {
                overridesConfig.getConfig("\"$symbolIntervalKey\"").withFallback(intervalFallback)
            } else {
                intervalFallback
            }
        }
    }
}

data class KafkaConfig(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val applicationId: String,
    val inputTopicPatterns: List<String>,
    val realtimeTopicPatterns: List<String>,
    val backtestTopicPatterns: List<String>,
    val outputTopic: String,
    val signalsTopic: String,
    val backtestOutputTopic: String,
    val outputTopicPartitions: Int,
    val outputTopicReplicationFactor: Short,
    val outputTopicRetentionMs: Long,
    val signalsTopicRetentionMs: Long,
    val maxSignalAgeMs: Long,
    val maxFutureSkewMs: Long,
    val stateRepairSkewMs: Long,
    val backtestBranchEnabled: Boolean,
    val processingGuarantee: String,
    val numStreamThreads: Int,
    val commitIntervalMs: Long,
    val cacheMaxBytes: Long,
    val stateDir: String,
    val metadataMaxAgeMs: Long
) {
    companion object {
        fun from(config: Config): KafkaConfig {
            val realtimePatterns = config.getStringList("realtime-topic-patterns").toList()
            val backtestPatterns = config.getStringList("backtest-topic-patterns").toList()
            val backtestEnabled = config.getBoolean("backtest-branch-enabled")

            return KafkaConfig(
                bootstrapServers = config.getString("bootstrap-servers"),
                schemaRegistryUrl = config.getString("schema-registry-url"),
                applicationId = config.getString("application-id"),
                // Validators walk these; with the backtest branch off the hist.* topics
                // are not consumed and must not be required to exist.
                inputTopicPatterns = if (backtestEnabled) realtimePatterns + backtestPatterns else realtimePatterns,
                realtimeTopicPatterns = realtimePatterns,
                backtestTopicPatterns = backtestPatterns,
                outputTopic = config.getString("output-topic"),
                signalsTopic = config.getString("signals-topic"),
                backtestOutputTopic = config.getString("backtest-output-topic"),
                outputTopicPartitions = config.getInt("output-topic-partitions"),
                outputTopicReplicationFactor = config.getInt("output-topic-replication-factor").toShort(),
                outputTopicRetentionMs = config.getLong("output-topic-retention-ms"),
                signalsTopicRetentionMs = config.getLong("signals-topic-retention-ms"),
                maxSignalAgeMs = config.getLong("max-signal-age-ms"),
                maxFutureSkewMs = config.getLong("max-future-skew-ms"),
                stateRepairSkewMs = config.getLong("state-repair-skew-ms"),
                backtestBranchEnabled = backtestEnabled,
                processingGuarantee = config.getString("processing-guarantee"),
                numStreamThreads = config.getInt("num-stream-threads"),
                commitIntervalMs = config.getLong("commit-interval-ms"),
                cacheMaxBytes = config.getLong("cache-max-bytes"),
                stateDir = config.getString("state-dir"),
                metadataMaxAgeMs = config.getLong("metadata-max-age-ms")
            )
        }
    }
}

data class IndicatorConfig(
    val rsi: RsiConfig,
    val stochastic: StochasticConfig,
    val ao: AoConfig,
    val ema: EmaConfig,
    val atr: AtrConfig
) {
    companion object {
        fun from(config: Config) = IndicatorConfig(
            rsi = RsiConfig(config.getInt("rsi.length")),
            stochastic = StochasticConfig(
                kLength = config.getInt("stochastic.k-length"),
                dLength = config.getInt("stochastic.d-length"),
                smooth = config.getInt("stochastic.smooth")
            ),
            ao = AoConfig(
                fastLength = config.getInt("ao.fast-length"),
                slowLength = config.getInt("ao.slow-length")
            ),
            ema = EmaConfig(
                shortPeriod = config.getInt("ema.short-period"),
                longPeriod = config.getInt("ema.long-period")
            ),
            atr = AtrConfig(config.getInt("atr.length"))
        )
    }
}

data class RsiConfig(val length: Int)
data class StochasticConfig(val kLength: Int, val dLength: Int, val smooth: Int)
data class AoConfig(val fastLength: Int, val slowLength: Int)
data class EmaConfig(val shortPeriod: Int, val longPeriod: Int)
data class AtrConfig(val length: Int)

data class HealthConfig(val port: Int) {
    companion object {
        fun from(config: Config) = HealthConfig(port = config.getInt("port"))
    }
}

data class MetricsConfig(val enabled: Boolean, val port: Int) {
    companion object {
        fun from(config: Config) = MetricsConfig(
            enabled = config.getBoolean("enabled"),
            port = config.getInt("port")
        )
    }
}

/**
 * The `config.instruments` instrument registry (Phase 4). Both flags default false: with
 * [enabled] off the engine resolves config from HOCON alone (pre-Phase-4 behaviour, no global
 * store at all in the topology); with it on but [enforceMembership] off, every candle is still
 * processed (on HOCON defaults for anything absent from the registry) -- membership is only
 * enforced, dropping unregistered candles, once [enforceMembership] is also true.
 */
data class RegistryConfig(val enabled: Boolean, val topic: String, val enforceMembership: Boolean) {
    companion object {
        fun from(config: Config) = RegistryConfig(
            enabled = config.getBoolean("enabled"),
            topic = config.getString("topic"),
            enforceMembership = config.getBoolean("enforce-membership")
        )
    }
}

// ============================================================================
// EMA Wave Strategy Configuration
// ============================================================================

/**
 * Top-level EMA Wave strategy configuration.
 *
 * @param enabled Master switch for the EMA Wave strategy
 * @param forwardSignals Whether to forward EMA Wave signals to the signals topic (and thus Telegram)
 */
data class EmaWaveConfig(
    val enabled: Boolean,
    val forwardSignals: Boolean,
    val ribbon: EmaWaveRibbonConfig,
    val trend: EmaWaveTrendConfig,
    val entry: EmaWaveEntryConfig,
    val stopLoss: EmaWaveStopLossConfig,
    val trailingSl: EmaWaveTrailingSlConfig,
    val exit: EmaWaveExitConfig,
    val regimeFilter: EmaWaveRegimeFilterConfig,
    val pyramiding: EmaWavePyramidingConfig,
    val cooldown: EmaWaveCooldownConfig
) {
    companion object {
        fun from(config: Config) = EmaWaveConfig(
            enabled = config.getBoolean("enabled"),
            forwardSignals = config.getBoolean("forward-signals"),
            ribbon = EmaWaveRibbonConfig.from(config.getConfig("ribbon")),
            trend = EmaWaveTrendConfig.from(config.getConfig("trend")),
            entry = EmaWaveEntryConfig.from(config.getConfig("entry")),
            stopLoss = EmaWaveStopLossConfig.from(config.getConfig("stop-loss")),
            trailingSl = EmaWaveTrailingSlConfig.from(config.getConfig("trailing-sl")),
            exit = EmaWaveExitConfig.from(config.getConfig("exit")),
            regimeFilter = EmaWaveRegimeFilterConfig.from(config.getConfig("regime-filter")),
            pyramiding = EmaWavePyramidingConfig.from(config.getConfig("pyramiding")),
            cooldown = EmaWaveCooldownConfig.from(config.getConfig("cooldown"))
        )
    }
}

/**
 * EMA ribbon and signal line periods.
 *
 * @param ribbonPeriod Period for the 3 ribbon EMAs (on High, Close, Low). Default 34.
 * @param signalFastPeriod Fast signal EMA period (on Close). Default 8.
 * @param signalSlowPeriod Slow signal EMA period (on Close). Default 21.
 */
data class EmaWaveRibbonConfig(
    val ribbonPeriod: Int,
    val signalFastPeriod: Int,
    val signalSlowPeriod: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveRibbonConfig(
            ribbonPeriod = config.getInt("ribbon-period"),
            signalFastPeriod = config.getInt("signal-fast-period"),
            signalSlowPeriod = config.getInt("signal-slow-period")
        )
    }
}

/**
 * Trend detection parameters.
 *
 * @param minBarsAboveBelow Minimum consecutive candles above/below ribbon to confirm trend. Default 5.
 * @param crossoverHoldBars Bars the 8/21 EMA crossover must hold before monitoring pullback. Default 3.
 * @param requireRibbonSlope Optional: require ribbon to be sloping in trend direction. Default false.
 * @param ribbonSlopeLookback Bars back for ribbon slope comparison. Default 5.
 */
data class EmaWaveTrendConfig(
    val minBarsAboveBelow: Int,
    val crossoverHoldBars: Int,
    val requireRibbonSlope: Boolean,
    val ribbonSlopeLookback: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveTrendConfig(
            minBarsAboveBelow = config.getInt("min-bars-above-below"),
            crossoverHoldBars = config.getInt("crossover-hold-bars"),
            requireRibbonSlope = config.getBoolean("require-ribbon-slope"),
            ribbonSlopeLookback = config.getInt("ribbon-slope-lookback")
        )
    }
}

/**
 * Entry signal configuration. Each trigger can be independently enabled/disabled for backtesting.
 *
 * @param reversalCandle Detect bullish engulfing, pin bar (hammer), or inside bar breakout
 * @param ribbonMidpoint Enter at EMA(34 Close) — the ribbon midline
 * @param ema21Confluence Pullback touches EMA(21) AND is in the ribbon zone
 * @param volumeConfirmation Declining volume on pullback, increasing volume on reversal candle
 * @param volumeSmaPeriod Period for volume SMA calculation. Default 20.
 */
data class EmaWaveEntryConfig(
    val reversalCandle: Boolean,
    val ribbonMidpoint: Boolean,
    val ema21Confluence: Boolean,
    val volumeConfirmation: Boolean,
    val volumeSmaPeriod: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveEntryConfig(
            reversalCandle = config.getBoolean("reversal-candle"),
            ribbonMidpoint = config.getBoolean("ribbon-midpoint"),
            ema21Confluence = config.getBoolean("ema21-confluence"),
            volumeConfirmation = config.getBoolean("volume-confirmation"),
            volumeSmaPeriod = config.getInt("volume-sma-period")
        )
    }
}

/**
 * Initial stop-loss configuration for EMA Wave entries.
 *
 * Strategies:
 * - ATR_OFFSET: SL = EMA(34 Low) - atrMultiplier * ATR (BUY), opposite for SELL
 * - RECENT_SWING: Nearest swing low/high beyond ribbon, using pivot detection
 * - RIBBON_OFFSET: SL = EMA(34 Low) - ribbonOffsetMultiplier * ribbon_width
 */
data class EmaWaveStopLossConfig(
    val strategy: String,
    val atrMultiplier: Double,
    val swingLookback: Int,
    val swingConfirmBars: Int,
    val ribbonOffsetMultiplier: Double
) {
    companion object {
        fun from(config: Config) = EmaWaveStopLossConfig(
            strategy = config.getString("strategy"),
            atrMultiplier = config.getDouble("atr-multiplier"),
            swingLookback = config.getInt("swing-lookback"),
            swingConfirmBars = config.getInt("swing-confirm-bars"),
            ribbonOffsetMultiplier = config.getDouble("ribbon-offset-multiplier")
        )
    }
}

/**
 * Trailing stop-loss configuration (Phase 2 implementation).
 *
 * Strategies:
 * - NONE: No trailing (use initial SL only)
 * - RIBBON_TRAIL: Trail at EMA(34 Low) - ribbonAtrMultiplier * ATR
 * - EMA21_TRAIL: Switch to trailing by EMA(21) once profit exceeds ema21ProfitThreshold %
 * - STEP_TRAILING: Only move SL when new swing forms beyond previous level
 * - CHANDELIER: Trail at highest_high - chandelierAtrMultiplier * ATR (for longs)
 */
data class EmaWaveTrailingSlConfig(
    val strategy: String,
    val ribbonAtrMultiplier: Double,
    val ema21ProfitThreshold: Double,
    val chandelierAtrMultiplier: Double,
    val chandelierLookback: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveTrailingSlConfig(
            strategy = config.getString("strategy"),
            ribbonAtrMultiplier = config.getDouble("ribbon-atr-multiplier"),
            ema21ProfitThreshold = config.getDouble("ema21-profit-threshold"),
            chandelierAtrMultiplier = config.getDouble("chandelier-atr-multiplier"),
            chandelierLookback = config.getInt("chandelier-lookback")
        )
    }
}

/**
 * Exit signal configuration. Position is managed by trailing SL and exit signals — whichever triggers first.
 *
 * @param emaCrossoverExit Exit when EMA(8) crosses back below EMA(21) (for longs) or above (for shorts)
 * @param rsiDivergenceWarning RSI divergence warning: tighten trail or exit
 * @param ribbonCloseExit Exit when price closes inside ribbon for ribbonCloseConsecutive bars
 * @param ribbonCloseConsecutive Number of consecutive candles inside ribbon to trigger exit
 */
data class EmaWaveExitConfig(
    val emaCrossoverExit: Boolean,
    val rsiDivergenceWarning: Boolean,
    val ribbonCloseExit: Boolean,
    val ribbonCloseConsecutive: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveExitConfig(
            emaCrossoverExit = config.getBoolean("ema-crossover-exit"),
            rsiDivergenceWarning = config.getBoolean("rsi-divergence-warning"),
            ribbonCloseExit = config.getBoolean("ribbon-close-exit"),
            ribbonCloseConsecutive = config.getInt("ribbon-close-consecutive")
        )
    }
}

/**
 * Regime filter to avoid trading in ranging/choppy markets.
 *
 * Modes:
 * - NONE: No filter (always allow signals)
 * - ADX: Require ADX > adxThreshold to confirm trending environment
 * - ATR: Require ATR > N-period SMA of ATR (above-average volatility)
 */
data class EmaWaveRegimeFilterConfig(
    val mode: String,
    val adxThreshold: Double,
    val adxPeriod: Int,
    val atrPercentilePeriod: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveRegimeFilterConfig(
            mode = config.getString("mode"),
            adxThreshold = config.getDouble("adx-threshold"),
            adxPeriod = config.getInt("adx-period"),
            atrPercentilePeriod = config.getInt("atr-percentile-period")
        )
    }
}

/**
 * Pyramiding (position scaling) configuration.
 *
 * @param enabled Whether to allow adding to positions on subsequent pullbacks
 * @param maxAddons Maximum number of add-on entries (not counting initial entry)
 * @param sizeScaling Size multiplier for each add-on [1.0, 0.5, 0.25] means initial=100%, first add=50%, etc.
 */
data class EmaWavePyramidingConfig(
    val enabled: Boolean,
    val maxAddons: Int,
    val sizeScaling: List<Double>
) {
    companion object {
        fun from(config: Config) = EmaWavePyramidingConfig(
            enabled = config.getBoolean("enabled"),
            maxAddons = config.getInt("max-addons"),
            sizeScaling = config.getDoubleList("size-scaling")
        )
    }
}

/**
 * Cooldown configuration for EMA Wave signals.
 *
 * @param cooldownBars Minimum bars between same-direction signals
 * @param globalCooldownBars Minimum bars between any two signals (BUY or SELL)
 */
data class EmaWaveCooldownConfig(
    val cooldownBars: Int,
    val globalCooldownBars: Int
) {
    companion object {
        fun from(config: Config) = EmaWaveCooldownConfig(
            cooldownBars = config.getInt("cooldown-bars"),
            globalCooldownBars = config.getInt("global-cooldown-bars")
        )
    }
}
