package com.stitch80.processing.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class AppConfig(
    val kafka: KafkaConfig,
    val indicators: IndicatorConfig,
    val signal: SignalConfig,
    val signalOverrides: Map<String, SignalConfig>,
    val emaWave: EmaWaveConfig,
    val emaWaveOverrides: Map<String, EmaWaveConfig>,
    val health: HealthConfig,
    val metrics: MetricsConfig
) {
    /**
     * Returns the fully merged SignalConfig for the given symbol + interval.
     * Lookup chain: "SYMBOL:interval" → "interval" → default.
     * Pre-resolved at startup — zero overhead on a hot path.
     */
    fun signalConfigFor(symbol: String, interval: String): SignalConfig =
        signalOverrides["$symbol:$interval"]
            ?: signalOverrides[interval]
            ?: signal

    /** 3-level override chain for EMA Wave: symbol:interval → interval → default. */
    fun emaWaveConfigFor(symbol: String, interval: String): EmaWaveConfig =
        emaWaveOverrides["$symbol:$interval"]
            ?: emaWaveOverrides[interval]
            ?: emaWave

    companion object {
        fun load(): AppConfig = from(ConfigFactory.load().getConfig("app"))

        /** Builds AppConfig from an already-resolved `app` config node. */
        fun from(config: Config): AppConfig {
            val signalSection = config.getConfig("signal")
            val defaultSignal = SignalConfig.from(signalSection)
            val emaWaveSection = config.getConfig("ema-wave")
            val defaultEmaWave = EmaWaveConfig.from(emaWaveSection)

            return AppConfig(
                kafka = KafkaConfig.from(config.getConfig("kafka")),
                indicators = IndicatorConfig.from(config.getConfig("indicators")),
                signal = defaultSignal,
                signalOverrides = parseSignalOverrides(signalSection),
                emaWave = defaultEmaWave,
                emaWaveOverrides = parseEmaWaveOverrides(emaWaveSection),
                health = HealthConfig.from(config.getConfig("health")),
                metrics = MetricsConfig.from(config.getConfig("metrics"))
            )
        }

        /**
         * Parses the optional `signal.overrides` section.
         *
         * Keys can be plain intervals ("4h") or composite "SYMBOL:interval" ("BTCUSDT:4h").
         * Plain interval keys merge with the default signal config.
         * Composite keys merge with the interval override first (if present),
         * then the default — so "BTCUSDT:4h" inherits from "4h" inherits from default.
         *
         * The interval is the segment after the LAST colon: symbols may themselves
         * contain colons (HIP-3 assets like "XYZ:GOLD", key "XYZ:GOLD:1d").
         */
        private fun parseSignalOverrides(signalConfig: Config): Map<String, SignalConfig> {
            if (!signalConfig.hasPath("overrides")) return emptyMap()

            val overridesConfig = signalConfig.getConfig("overrides")
            val defaultFallback = signalConfig.withoutPath("overrides")
            val allKeys: Set<String> = overridesConfig.root().keys.toSet()

            // First pass: resolve plain interval overrides
            val intervalOverrides = allKeys.filter { ":" !in it }.associateWith { interval ->
                val merged = overridesConfig.getConfig("\"$interval\"")
                    .withFallback(defaultFallback)
                merged
            }

            // Second pass: resolve all keys (plain + composite)
            return allKeys.associateWith { key ->
                val rawOverride = overridesConfig.getConfig("\"$key\"")
                val merged = if (":" in key) {
                    val interval = key.substringAfterLast(":")
                    val intervalFallback = intervalOverrides[interval] ?: defaultFallback
                    rawOverride.withFallback(intervalFallback)
                } else {
                    rawOverride.withFallback(defaultFallback)
                }
                SignalConfig.from(merged)
            }
        }

        /**
         * Parses the optional `ema-wave.overrides` section.
         * Same 3-level merge pattern as signal overrides.
         */
        private fun parseEmaWaveOverrides(emaWaveConfig: Config): Map<String, EmaWaveConfig> {
            if (!emaWaveConfig.hasPath("overrides")) return emptyMap()

            val overridesConfig = emaWaveConfig.getConfig("overrides")
            val defaultFallback = emaWaveConfig.withoutPath("overrides")
            val allKeys: Set<String> = overridesConfig.root().keys.toSet()

            // First pass: resolve plain interval overrides
            val intervalOverrides = allKeys.filter { ":" !in it }.associateWith { interval ->
                val merged = overridesConfig.getConfig("\"$interval\"")
                    .withFallback(defaultFallback)
                merged
            }

            // Second pass: resolve all keys (plain + composite)
            return allKeys.associateWith { key ->
                val rawOverride = overridesConfig.getConfig("\"$key\"")
                val merged = if (":" in key) {
                    val interval = key.substringAfterLast(":")
                    val intervalFallback = intervalOverrides[interval] ?: defaultFallback
                    rawOverride.withFallback(intervalFallback)
                } else {
                    rawOverride.withFallback(defaultFallback)
                }
                EmaWaveConfig.from(merged)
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

data class SignalConfig(
    val mode: String,
    val useHiddenDivergences: Boolean,
    val maxEmaGapPct: Double,
    val divergence: DivergenceConfig,
    val momentum: MomentumConfig,
    val aoConfirmation: AoConfirmationConfig,
    val stochTrigger: StochTriggerConfig,
    val htfVeto: HtfVetoConfig,
    val stopLoss: StopLossConfig,
    val takeProfit: TakeProfitConfig
) {
    companion object {
        fun from(config: Config) = SignalConfig(
            mode = config.getString("mode"),
            useHiddenDivergences = config.getBoolean("use-hidden-divergences"),
            maxEmaGapPct = config.getDouble("max-ema-gap-pct"),
            divergence = DivergenceConfig(
                pivotLeftBars = config.getInt("divergence.pivot-left-bars"),
                pivotRightBars = config.getInt("divergence.pivot-right-bars"),
                maxPivotDistance = config.getInt("divergence.max-pivot-distance"),
                validWindowBars = config.getInt("divergence.valid-window-bars"),
                minPriceDiffPct = config.getDouble("divergence.min-price-diff-pct"),
                minRsiDiffPoints = config.getDouble("divergence.min-rsi-diff-points")
            ),
            momentum = MomentumConfig(
                buyRsiMax = config.getDouble("momentum.buy-rsi-max"),
                sellRsiMin = config.getDouble("momentum.sell-rsi-min"),
                buyRsiRebound = config.getDouble("momentum.buy-rsi-rebound"),
                sellRsiRebound = config.getDouble("momentum.sell-rsi-rebound"),
                reboundLookback = config.getInt("momentum.rebound-lookback")
            ),
            aoConfirmation = AoConfirmationConfig(
                enabled = config.getBoolean("ao-confirmation.enabled"),
                mode = config.getString("ao-confirmation.mode"),
                zeroCrossWindow = config.getInt("ao-confirmation.zero-cross-window")
            ),
            stochTrigger = StochTriggerConfig(
                buyKMax = config.getDouble("stoch-trigger.buy-k-max"),
                sellKMin = config.getDouble("stoch-trigger.sell-k-min"),
                cooldownBars = config.getInt("stoch-trigger.cooldown-bars"),
                globalCooldownBars = config.getInt("stoch-trigger.global-cooldown-bars")
            ),
            htfVeto = HtfVetoConfig.from(config.getConfig("htf-veto")),
            stopLoss = StopLossConfig.from(config.getConfig("stop-loss")),
            takeProfit = TakeProfitConfig.from(config.getConfig("take-profit"))
        )
    }
}

data class DivergenceConfig(
    val pivotLeftBars: Int,
    val pivotRightBars: Int,
    val maxPivotDistance: Int,
    val validWindowBars: Int,
    val minPriceDiffPct: Double,
    val minRsiDiffPoints: Double
)

data class MomentumConfig(
    val buyRsiMax: Double,
    val sellRsiMin: Double,
    val buyRsiRebound: Double,
    val sellRsiRebound: Double,
    val reboundLookback: Int
)

data class AoConfirmationConfig(
    val enabled: Boolean,
    val mode: String,
    val zeroCrossWindow: Int
)

data class StochTriggerConfig(
    val buyKMax: Double,
    val sellKMin: Double,
    val cooldownBars: Int,
    val globalCooldownBars: Int
)

data class HtfVetoConfig(
    val enabled: Boolean,
    val higherInterval: String,
    val buyHtfRsiMin: Double,
    val buyHtfRsiMax: Double,
    val sellHtfStochKMax: Double,
    val sellHtfRsiMax: Double
) {
    companion object {
        fun from(config: Config) = HtfVetoConfig(
            enabled = config.getBoolean("enabled"),
            higherInterval = config.getString("higher-interval"),
            buyHtfRsiMin = config.getDouble("buy-htf-rsi-min"),
            buyHtfRsiMax = config.getDouble("buy-htf-rsi-max"),
            sellHtfStochKMax = config.getDouble("sell-htf-stoch-k-max"),
            sellHtfRsiMax = config.getDouble("sell-htf-rsi-max")
        )
    }
}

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
 * Stop-loss configuration per direction.
 * Strategies: NONE, FIXED_PCT, ATR, TIME_DECAY.
 */
data class StopLossConfig(
    val buy: DirectionalStopLossConfig,
    val sell: DirectionalStopLossConfig
) {
    companion object {
        fun from(config: Config) = StopLossConfig(
            buy = DirectionalStopLossConfig.from(config.getConfig("buy")),
            sell = DirectionalStopLossConfig.from(config.getConfig("sell"))
        )
    }
}

/**
 * Directional stop-loss parameters.
 *
 * @param strategy NONE (no SL), FIXED_PCT (param = %), ATR (param = multiplier),
 *                 TIME_DECAY (param = start multiplier, endParam = end multiplier)
 * @param param Primary parameter: % for FIXED_PCT, multiplier for ATR, start-mult for TIME_DECAY
 * @param endParam End multiplier for TIME_DECAY (SL narrows from param×ATR to endParam×ATR).
 *                 Ignored by other strategies.
 */
data class DirectionalStopLossConfig(
    val strategy: String,
    val param: Double,
    val endParam: Double
) {
    companion object {
        fun from(config: Config) = DirectionalStopLossConfig(
            strategy = config.getString("strategy"),
            param = config.getDouble("param"),
            endParam = config.getDouble("end-param")
        )
    }
}

/**
 * Take-profit configuration with 3 target levels.
 * Each level has an independent strategy: NONE, RR_RATIO, ATR, FIXED_PCT.
 */
data class TakeProfitConfig(
    val tp1: TpLevelConfig,
    val tp2: TpLevelConfig,
    val tp3: TpLevelConfig
) {
    companion object {
        fun from(config: Config) = TakeProfitConfig(
            tp1 = TpLevelConfig.from(config.getConfig("tp1")),
            tp2 = TpLevelConfig.from(config.getConfig("tp2")),
            tp3 = TpLevelConfig.from(config.getConfig("tp3"))
        )
    }
}

/**
 * Single take-profit level configuration.
 *
 * @param strategy NONE (disabled), RR_RATIO (param = R:R multiple of SL distance),
 *                 ATR (param = ATR multiplier), FIXED_PCT (param = %)
 * @param param Strategy parameter
 */
data class TpLevelConfig(
    val strategy: String,
    val param: Double
) {
    companion object {
        fun from(config: Config) = TpLevelConfig(
            strategy = config.getString("strategy"),
            param = config.getDouble("param")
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
