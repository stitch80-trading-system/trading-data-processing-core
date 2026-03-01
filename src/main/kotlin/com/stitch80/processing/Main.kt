package com.stitch80.processing

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.HtfVetoConfig
import com.stitch80.processing.config.SignalConfig
import com.stitch80.processing.health.HealthServer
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
import java.util.regex.Pattern

private val logger = KotlinLogging.logger {}

fun main() {
    logger.info { "Starting trading-data-processing-core..." }

    val config = AppConfig.load()
    logger.info { "Configuration loaded. Default signal mode: ${config.signal.mode}" }
    logConfigOverrides(config)

    // Ensure output topics exist before starting Streams
    TopicManager.ensureTopicsExist(
        bootstrapServers = config.kafka.bootstrapServers,
        requiredTopics = listOf(config.kafka.outputTopic),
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

    // Build topology using the Processor API
    val topology = buildTopology(config)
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

    // Metrics server
    val metricsServer = MetricsServer(config.metrics)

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

private const val INDICATOR_PROCESSOR_NAME = "indicator-processor"

/**
 * Build the Kafka Streams topology using the low-level Processor API.
 *
 * Source → IndicatorProcessor (with state store) → enriched-sink (enriched.klines)
 *                                                → signals-sink  (signals, conditional)
 *
 * Uses regex pattern subscription to consume from multiple input topics
 * matching "raw.binance.klines.*" and "hist.binance.klines.*".
 */
private fun buildTopology(config: AppConfig): Topology {
    val topology = Topology()

    // State store for indicator state (per symbol:interval key)
    val stateStoreBuilder = Stores.keyValueStoreBuilder(
        Stores.persistentKeyValueStore(IndicatorProcessor.STATE_STORE_NAME),
        Serdes.String(),
        IndicatorStateSerde()
    ).withLoggingEnabled(mapOf(
        // Use broker append-time for changelog records. With CandleTimestampExtractor,
        // record timestamps are historical candle close times (potentially years in the past).
        // Kafka 4.0 rejects CreateTime records outside the configured tolerance window.
        // The changelog doesn't need event-time semantics — LogAppendTime avoids validation
        // issues while preserving correct compaction behavior.
        "message.timestamp.type" to "LogAppendTime"
    ))

    topology.addStateStore(stateStoreBuilder)

    // Source: subscribe to topics matching the input patterns via regex
    // Combine patterns: "raw\.binance\.klines\..*|hist\.binance\.klines\..*"
    val regexPattern = config.kafka.inputTopicPatterns
        .joinToString("|") { pattern ->
            pattern.replace(".", "\\.").replace("*", ".*")
        }

    // Use candle closeTime as record timestamp so records are processed in
    // chronological order across intervals — critical for HTF veto state lookups.
    topology.addSource(
        Topology.AutoOffsetReset.EARLIEST,
        CandleTimestampExtractor(),
        "kline-source",
        Pattern.compile(regexPattern)
    )

    // Processor
    topology.addProcessor(
        INDICATOR_PROCESSOR_NAME,
        ProcessorSupplier { IndicatorProcessor(config) },
        "kline-source"
    )

    topology.connectProcessorAndStateStores(
        INDICATOR_PROCESSOR_NAME,
        IndicatorProcessor.STATE_STORE_NAME
    )

    // Sink: enriched klines (all candles)
    topology.addSink(
        IndicatorProcessor.ENRICHED_SINK_NAME,
        config.kafka.outputTopic,
        INDICATOR_PROCESSOR_NAME
    )

    // Sink: signals only (BUY/SELL events, forwarded conditionally by the processor)
    topology.addSink(
        IndicatorProcessor.SIGNALS_SINK_NAME,
        config.kafka.signalsTopic,
        INDICATOR_PROCESSOR_NAME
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
