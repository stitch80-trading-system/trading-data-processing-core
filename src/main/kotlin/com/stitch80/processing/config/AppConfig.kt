package com.stitch80.processing.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class AppConfig(
    val kafka: KafkaConfig,
    val indicators: IndicatorConfig,
    val signal: SignalConfig,
    val health: HealthConfig,
    val metrics: MetricsConfig
) {
    companion object {
        fun load(): AppConfig {
            val config = ConfigFactory.load().getConfig("app")
            return AppConfig(
                kafka = KafkaConfig.from(config.getConfig("kafka")),
                indicators = IndicatorConfig.from(config.getConfig("indicators")),
                signal = SignalConfig.from(config.getConfig("signal")),
                health = HealthConfig.from(config.getConfig("health")),
                metrics = MetricsConfig.from(config.getConfig("metrics"))
            )
        }
    }
}

data class KafkaConfig(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val applicationId: String,
    val inputTopicPatterns: List<String>,
    val outputTopic: String,
    val processingGuarantee: String,
    val numStreamThreads: Int,
    val commitIntervalMs: Long,
    val cacheMaxBytes: Long,
    val stateDir: String
) {
    companion object {
        fun from(config: Config) = KafkaConfig(
            bootstrapServers = config.getString("bootstrap-servers"),
            schemaRegistryUrl = config.getString("schema-registry-url"),
            applicationId = config.getString("application-id"),
            inputTopicPatterns = config.getStringList("input-topic-patterns"),
            outputTopic = config.getString("output-topic"),
            processingGuarantee = config.getString("processing-guarantee"),
            numStreamThreads = config.getInt("num-stream-threads"),
            commitIntervalMs = config.getLong("commit-interval-ms"),
            cacheMaxBytes = config.getLong("cache-max-bytes"),
            stateDir = config.getString("state-dir")
        )
    }
}

data class IndicatorConfig(
    val rsi: RsiConfig,
    val stochastic: StochasticConfig,
    val ao: AoConfig,
    val ema: EmaConfig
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
            )
        )
    }
}

data class RsiConfig(val length: Int)
data class StochasticConfig(val kLength: Int, val dLength: Int, val smooth: Int)
data class AoConfig(val fastLength: Int, val slowLength: Int)
data class EmaConfig(val shortPeriod: Int, val longPeriod: Int)

data class SignalConfig(
    val mode: String,
    val useHiddenDivergences: Boolean,
    val divergence: DivergenceConfig,
    val momentum: MomentumConfig,
    val aoConfirmation: AoConfirmationConfig,
    val stochTrigger: StochTriggerConfig
) {
    companion object {
        fun from(config: Config) = SignalConfig(
            mode = config.getString("mode"),
            useHiddenDivergences = config.getBoolean("use-hidden-divergences"),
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
                cooldownBars = config.getInt("stoch-trigger.cooldown-bars")
            )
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
    val cooldownBars: Int
)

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
