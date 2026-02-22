package com.stitch80.processing

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.health.HealthServer
import com.stitch80.processing.metrics.MetricsServer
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
    logger.info { "Configuration loaded. Signal mode: ${config.signal.mode}" }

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

private const val INDICATOR_PROCESSOR_NAME = "indicator-processor"

/**
 * Build the Kafka Streams topology using the low-level Processor API.
 *
 * Source → IndicatorProcessor (with state store) → Sink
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
    ).withLoggingEnabled(emptyMap())  // changelog topic for fault tolerance

    topology.addStateStore(stateStoreBuilder)

    // Source: subscribe to topics matching the input patterns via regex
    // Combine patterns: "raw\.binance\.klines\..*|hist\.binance\.klines\..*"
    val regexPattern = config.kafka.inputTopicPatterns
        .joinToString("|") { pattern ->
            pattern.replace(".", "\\.").replace("*", ".*")
        }

    topology.addSource(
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

    // Sink
    topology.addSink(
        "enriched-sink",
        config.kafka.outputTopic,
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

    // Avro SerDes with Schema Registry
    props["schema.registry.url"] = config.kafka.schemaRegistryUrl
    props[StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG] = "org.apache.kafka.common.serialization.Serdes\$StringSerde"
    props[StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG] = "io.confluent.kafka.streams.serdes.avro.GenericAvroSerde"

    return props
}
