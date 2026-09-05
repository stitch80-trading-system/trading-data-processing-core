package com.stitch80.processing

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.HtfVetoConfig
import com.stitch80.processing.config.SignalConfig
import com.stitch80.processing.health.HealthServer
import com.stitch80.processing.kafka.CopartitionValidator
import com.stitch80.processing.kafka.OverrideKeyValidator
import com.stitch80.processing.kafka.TopicManager
import com.stitch80.processing.metrics.MetricsServer
import com.stitch80.processing.serialization.CandleTimestampExtractor
import com.stitch80.processing.state.IndicatorStateSerde
import com.stitch80.processing.topology.IndicatorProcessor
import mu.KotlinLogging
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.processor.api.ProcessorSupplier
import org.apache.kafka.streams.state.Stores
import java.util.*
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

fun main() {
    logger.info { "Starting trading-data-processing-core..." }

    val config = AppConfig.load()
    logger.info { "Configuration loaded. Default signal mode: ${config.signal.mode}" }
    logConfigOverrides(config)

    if (!config.kafka.backtestBranchEnabled) {
        logger.info { "Backtest branch DISABLED — no hist.* consumption, no backtest state store." }
    }

    // Ensure output topics exist before starting Streams
    val enrichedTopics = buildList {
        add(config.kafka.outputTopic)
        if (config.kafka.backtestBranchEnabled) add(config.kafka.backtestOutputTopic)
    }
    TopicManager.ensureTopicsExist(
        bootstrapServers = config.kafka.bootstrapServers,
        requiredTopics = enrichedTopics,
        partitions = config.kafka.outputTopicPartitions,
        replicationFactor = config.kafka.outputTopicReplicationFactor,
        retentionMs = config.kafka.outputTopicRetentionMs
    )
    TopicManager.ensureTopicsExist(
        bootstrapServers = config.kafka.bootstrapServers,
        requiredTopics = listOf(config.kafka.signalsTopic),
        partitions = config.kafka.outputTopicPartitions,
        replicationFactor = config.kafka.outputTopicReplicationFactor,
        retentionMs = config.kafka.signalsTopicRetentionMs
    )

    // The HTF veto reads higher-TF state from the task-local store, which requires all
    // kline topics of a symbol to have equal partition counts. Fail fast if they drifted.
    if (System.getenv("COPARTITION_CHECK").equals("false", ignoreCase = true)) {
        logger.warn { "COPARTITION_CHECK=false — skipping kline co-partitioning validation" }
    } else {
        CopartitionValidator.ensureCopartitioned(
            bootstrapServers = config.kafka.bootstrapServers,
            patterns = config.kafka.inputTopicPatterns
        )
    }

    // Per-symbol override keys are exact-match against on-wire symbols; a stale or
    // typo'd key (e.g. "GOLD:1d" for HIP-3 symbol "XYZ:GOLD") silently deactivates
    // its tuning. Advisory only — warns and continues.
    OverrideKeyValidator.warnOnUnmatchableKeys(
        bootstrapServers = config.kafka.bootstrapServers,
        patterns = config.kafka.inputTopicPatterns,
        sections = mapOf(
            "signal" to config.signalOverrides.keys,
            "ema-wave" to config.emaWaveOverrides.keys
        )
    )

    // Metrics server (registry must exist before the topology so processors can register counters)
    val metricsServer = MetricsServer(config.metrics)

    // Build topology using the Processor API
    val topology = buildTopology(config, metricsServer)
    logger.info { "Topology:\n${topology.describe()}" }

    // Kafka Streams properties
    val props = buildStreamsProperties(config)

    // Create Kafka Streams instance
    val streams = KafkaStreams(topology, props)

    // Uncaught exception handler
    streams.setUncaughtExceptionHandler { exception ->
        logger.error(exception) { "Uncaught exception in Kafka Streams" }
        StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION
    }

    // State listener for logging
    streams.setStateListener { newState, oldState ->
        logger.info { "Kafka Streams state changed: $oldState → $newState" }
    }

    // Health server
    val healthServer = HealthServer(config.health, streams)

    // Shutdown hook
    val latch = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info { "Shutdown signal received..." }
        healthServer.stop()
        metricsServer.stop()
        streams.close()
        logger.info { "Shutdown complete." }
        latch.countDown()
    })

    // Start
    metricsServer.start()
    streams.start()
    healthServer.start()

    logger.info { "trading-data-processing-core is running." }
    latch.await()
}

private fun logConfigOverrides(config: AppConfig) {
    if (config.signalOverrides.isEmpty()) {
        logger.info { "No signal overrides configured." }
        return
    }
    config.signalOverrides.forEach { (key, cfg) ->
        val extras = buildOverrideExtras(cfg)
        val extraStr = if (extras.isNotEmpty()) ", ${extras.joinToString(", ")}" else ""
        logger.info {
            "Signal override [$key]: stochK=${cfg.stochTrigger.buyKMax}/${cfg.stochTrigger.sellKMin}, " +
                    "rsi=${cfg.momentum.buyRsiMax}/${cfg.momentum.sellRsiMin}, " +
                    "cooldown=${cfg.stochTrigger.cooldownBars}, " +
                    "globalCD=${cfg.stochTrigger.globalCooldownBars}$extraStr"
        }
    }
}

private fun buildOverrideExtras(cfg: SignalConfig): List<String> = buildList {
    if (cfg.maxEmaGapPct > 0) add("emaGap=${cfg.maxEmaGapPct}%")
    if (cfg.htfVeto.enabled) add(formatHtfVetoExtra(cfg.htfVeto))
}

private fun formatHtfVetoExtra(veto: HtfVetoConfig): String {
    val sellParts = buildList {
        if (veto.sellHtfStochKMax < 100) add("stochK≤${veto.sellHtfStochKMax}")
        if (veto.sellHtfRsiMax < 100) add("RSI≤${veto.sellHtfRsiMax}")
    }
    return "htfVeto=${veto.higherInterval}" +
            "[BUY:RSI ${veto.buyHtfRsiMin}-${veto.buyHtfRsiMax}, " +
            "SELL:${sellParts.joinToString("/")}]"
}

private const val REALTIME_PROCESSOR_NAME = "realtime-processor"
private const val BACKTEST_PROCESSOR_NAME = "backtest-processor"

/**
 * Build the Kafka Streams topology using the low-level Processor API.
 *
 * Two parallel branches with isolated state stores:
 *
 * REAL-TIME BRANCH (raw.binance.klines.*):
 *   realtime-source → realtime-processor (indicator-state)
 *     → enriched-sink (enriched.klines)
 *     → signals-sink  (signals, with age guard)
 *
 * BACKTEST BRANCH (hist.binance.klines.*):
 *   backtest-source → backtest-processor (indicator-state-backtest)
 *     → enriched-backtest-sink (enriched.klines.backtest)
 *     [no signals — backtest data never generates live trading signals]
 */
private fun buildTopology(config: AppConfig, metricsServer: MetricsServer? = null): Topology {
    val topology = Topology()

    val timestampExtractor = CandleTimestampExtractor()

    // Changelog config shared by both state stores:
    // Use broker append-time for changelog records. With CandleTimestampExtractor,
    // record timestamps are historical candle close times (potentially years in the past).
    // Kafka 4.0 rejects CreateTime records outside the configured tolerance window.
    // The changelog doesn't need event-time semantics — LogAppendTime avoids validation
    // issues while preserving correct compaction behavior.
    val changelogConfig = mapOf("message.timestamp.type" to "LogAppendTime")

    // ══════════════════════════════════════════════
    // REAL-TIME BRANCH
    // ══════════════════════════════════════════════

    val realtimeStore = Stores.keyValueStoreBuilder(
        Stores.persistentKeyValueStore(IndicatorProcessor.STATE_STORE_NAME),
        Serdes.String(),
        IndicatorStateSerde()
    ).withLoggingEnabled(changelogConfig)

    topology.addStateStore(realtimeStore)

    topology.addSource(
        Topology.AutoOffsetReset.EARLIEST,
        timestampExtractor,
        "realtime-source",
        CopartitionValidator.topicPattern(config.kafka.realtimeTopicPatterns)
    )

    topology.addProcessor(
        REALTIME_PROCESSOR_NAME,
        ProcessorSupplier {
            IndicatorProcessor(
                appConfig = config,
                stateStoreName = IndicatorProcessor.STATE_STORE_NAME,
                enrichedSinkName = IndicatorProcessor.ENRICHED_SINK_NAME,
                signalsSinkName = IndicatorProcessor.SIGNALS_SINK_NAME,
                maxSignalAgeMs = config.kafka.maxSignalAgeMs,
                htfStateMissingCounter = metricsServer?.htfVetoMissingState
            )
        },
        "realtime-source"
    )

    topology.connectProcessorAndStateStores(
        REALTIME_PROCESSOR_NAME,
        IndicatorProcessor.STATE_STORE_NAME
    )

    // Sink: enriched klines from real-time flow (all candles)
    topology.addSink(
        IndicatorProcessor.ENRICHED_SINK_NAME,
        config.kafka.outputTopic,
        REALTIME_PROCESSOR_NAME
    )

    // Sink: signals from real-time flow only (BUY/SELL events, with age guard)
    topology.addSink(
        IndicatorProcessor.SIGNALS_SINK_NAME,
        config.kafka.signalsTopic,
        REALTIME_PROCESSOR_NAME
    )

    // ══════════════════════════════════════════════
    // BACKTEST BRANCH
    // ══════════════════════════════════════════════

    // Skipped entirely on live-only deployments (production): no source, no processor,
    // no RocksDB store, no changelog topic.
    if (!config.kafka.backtestBranchEnabled) {
        return topology
    }

    val backtestStore = Stores.keyValueStoreBuilder(
        Stores.persistentKeyValueStore(IndicatorProcessor.BACKTEST_STATE_STORE_NAME),
        Serdes.String(),
        IndicatorStateSerde()
    ).withLoggingEnabled(changelogConfig)

    topology.addStateStore(backtestStore)

    topology.addSource(
        Topology.AutoOffsetReset.EARLIEST,
        timestampExtractor,
        "backtest-source",
        CopartitionValidator.topicPattern(config.kafka.backtestTopicPatterns)
    )

    topology.addProcessor(
        BACKTEST_PROCESSOR_NAME,
        ProcessorSupplier {
            IndicatorProcessor(
                appConfig = config,
                stateStoreName = IndicatorProcessor.BACKTEST_STATE_STORE_NAME,
                enrichedSinkName = IndicatorProcessor.ENRICHED_BACKTEST_SINK_NAME,
                signalsSinkName = null,  // no signals from backtest
                maxSignalAgeMs = Long.MAX_VALUE,
                resetOnWarmup = true,    // backtest: reset state on warmup replay for idempotent rebuilds
                htfStateMissingCounter = metricsServer?.htfVetoMissingState
            )
        },
        "backtest-source"
    )

    topology.connectProcessorAndStateStores(
        BACKTEST_PROCESSOR_NAME,
        IndicatorProcessor.BACKTEST_STATE_STORE_NAME
    )

    // Sink: enriched klines from backtest flow (no signals sink connected)
    topology.addSink(
        IndicatorProcessor.ENRICHED_BACKTEST_SINK_NAME,
        config.kafka.backtestOutputTopic,
        BACKTEST_PROCESSOR_NAME
    )

    return topology
}

private fun buildStreamsProperties(config: AppConfig): Properties {
    val props = Properties()
    props[StreamsConfig.APPLICATION_ID_CONFIG] = config.kafka.applicationId
    props[StreamsConfig.BOOTSTRAP_SERVERS_CONFIG] = config.kafka.bootstrapServers
    props[StreamsConfig.PROCESSING_GUARANTEE_CONFIG] = config.kafka.processingGuarantee
    props[StreamsConfig.NUM_STREAM_THREADS_CONFIG] = config.kafka.numStreamThreads
    props[StreamsConfig.COMMIT_INTERVAL_MS_CONFIG] = config.kafka.commitIntervalMs
    props[StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG] = config.kafka.cacheMaxBytes
    props[StreamsConfig.STATE_DIR_CONFIG] = config.kafka.stateDir
    props["metadata.max.age.ms"] = config.kafka.metadataMaxAgeMs

    // Avro SerDes with Schema Registry
    props["schema.registry.url"] = config.kafka.schemaRegistryUrl
    props[StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG] = "org.apache.kafka.common.serialization.Serdes\$StringSerde"
    props[StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG] = "io.confluent.kafka.streams.serdes.avro.GenericAvroSerde"

    return props
}
