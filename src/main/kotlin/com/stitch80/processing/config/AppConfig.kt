package com.stitch80.processing.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class AppConfig(
    val kafka: KafkaConfig,
    val indicators: IndicatorConfig,
    val signal: SignalConfig,
    val signalOverrides: Map<String, SignalConfig>,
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

    companion object {
        fun load(): AppConfig {
            val config = ConfigFactory.load().getConfig("app")
            val signalSection = config.getConfig("signal")
            val defaultSignal = SignalConfig.from(signalSection)

            return AppConfig(
                kafka = KafkaConfig.from(config.getConfig("kafka")),
                indicators = IndicatorConfig.from(config.getConfig("indicators")),
                signal = defaultSignal,
                signalOverrides = parseSignalOverrides(signalSection),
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
                    val interval = key.substringAfter(":")
                    val intervalFallback = intervalOverrides[interval] ?: defaultFallback
                    rawOverride.withFallback(intervalFallback)
                } else {
                    rawOverride.withFallback(defaultFallback)
                }
                SignalConfig.from(merged)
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

            return KafkaConfig(
                bootstrapServers = config.getString("bootstrap-servers"),
                schemaRegistryUrl = config.getString("schema-registry-url"),
                applicationId = config.getString("application-id"),
                inputTopicPatterns = realtimePatterns + backtestPatterns,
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
