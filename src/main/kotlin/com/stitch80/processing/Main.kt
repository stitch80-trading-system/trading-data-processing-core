package com.stitch80.processing

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.ConfigResolver
import com.stitch80.processing.config.HoconConfigResolver
import com.stitch80.processing.config.RegistryConfigResolver
import com.stitch80.processing.health.HealthServer
import com.stitch80.processing.kafka.CopartitionValidator
import com.stitch80.processing.kafka.OverrideKeyValidator
import com.stitch80.processing.kafka.RegistryStoreProcessor
import com.stitch80.processing.kafka.TopicManager
import com.stitch80.processing.metrics.MetricsServer
import com.stitch80.processing.serialization.CandleTimestampExtractor
import com.stitch80.processing.state.IndicatorStateSerde
import com.stitch80.processing.topology.IndicatorProcessor
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde
import mu.KotlinLogging
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.processor.api.ProcessorSupplier
import org.apache.kafka.streams.state.Stores
import java.time.Clock
import java.util.*
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

fun main() {
    logger.info { "Starting trading-data-processing-core..." }

    val config = AppConfig.load()
    logger.info { "Configuration loaded." }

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

    // Require equal partition counts across all kline topics of a symbol, and fail fast if they
    // drifted. Left over from a removed higher-timeframe veto that read across intervals.
    if (System.getenv("COPARTITION_CHECK").equals("false", ignoreCase = true)) {
        logger.warn { "COPARTITION_CHECK=false — skipping kline co-partitioning validation" }
    } else {
        CopartitionValidator.ensureCopartitioned(
            bootstrapServers = config.kafka.bootstrapServers,
            patterns = config.kafka.inputTopicPatterns
        )
    }

    // Metrics server (registry must exist before the topology so processors can register counters)
    val metricsServer = MetricsServer(config.metrics)

    // Build topology using the Processor API. configResolver is captured via the callback below
    // so the override-key validator (after streams.start(), see there for why) can check
    // registry membership through the SAME resolver instance the topology attaches to its
    // global store, rather than a second, never-attached one.
    var configResolver: ConfigResolver? = null
    val topology = buildTopology(config, metricsServer) { configResolver = it }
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

    // Per-symbol override keys are exact-match against on-wire symbols; a stale or
    // typo'd key (e.g. "GOLD:1d" for HIP-3 symbol "XYZ:GOLD") silently deactivates
    // its tuning. Runs here, after streams.start(), rather than at the top of main(): with
    // the registry enabled this checks membership through configResolver, and that resolver's
    // backing global store is only populated once Kafka Streams restores it — which start()
    // blocks on for global stores — so by this point the check reflects real registry
    // membership rather than an empty, just-constructed resolver. Advisory only — warns and
    // continues.
    OverrideKeyValidator.warnOnUnmatchableKeys(
        bootstrapServers = config.kafka.bootstrapServers,
        patterns = config.kafka.inputTopicPatterns,
        sections = mapOf(
            "ema-wave" to config.emaWaveOverrides.keys
        ),
        resolver = if (config.registry.enabled) configResolver else null
    )

    logger.info { "trading-data-processing-core is running." }
    latch.await()
}

private const val REALTIME_PROCESSOR_NAME = "realtime-processor"
private const val BACKTEST_PROCESSOR_NAME = "backtest-processor"

/**
 * Build the Kafka Streams topology using the low-level Processor API.
 *
 * Two parallel branches with isolated state stores:
 *
 * REAL-TIME BRANCH (raw.binance.klines.*, raw.hyperliquid.klines.*):
 *   realtime-source → realtime-processor (indicator-state)
 *     → enriched-sink (enriched.klines)
 *     → signals-sink  (signals, with age guard)
 *
 * BACKTEST BRANCH (hist.binance.klines.*, hist.hyperliquid.klines.*, proxy.yahoo.klines.*):
 *   backtest-source → backtest-processor (indicator-state-backtest)
 *     → enriched-backtest-sink (enriched.klines.backtest)
 *     [no signals — backtest data never generates live trading signals]
 *
 * Internal (not private) rather than `main()`-only so [com.stitch80.processing.topology.RegistryTopologyTest]
 * can build a real topology with [org.apache.kafka.streams.TopologyTestDriver] -- testing this
 * through `main()` would need a live broker.
 *
 * [onConfigResolverCreated] is invoked exactly once, synchronously, with whichever
 * [ConfigResolver] this call builds (Hocon- or Registry-backed) -- `main()` uses it to get a
 * handle it can hand to `OverrideKeyValidator` once `streams.start()` returns. A no-op by
 * default, so every existing caller (including RegistryTopologyTest) is unaffected.
 */
internal fun buildTopology(
    config: AppConfig,
    metricsServer: MetricsServer? = null,
    clock: Clock = Clock.systemUTC(),
    onConfigResolverCreated: (ConfigResolver) -> Unit = {}
): Topology {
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
    // INSTRUMENT REGISTRY (Phase 4) — optional global store
    // ══════════════════════════════════════════════
    // Off by default: with the registry disabled the topology gets no global store at all, and
    // configResolver is the same HoconConfigResolver every IndicatorProcessor defaulted to
    // before this seam existed. One resolver instance is shared by every IndicatorProcessor
    // (realtime and backtest) AND RegistryStoreProcessor below via closure capture, so every
    // task sees the same registry state and generation counter.
    val configResolver: ConfigResolver = if (config.registry.enabled) {
        val registryConfigResolver = RegistryConfigResolver(
            hocon = config,
            // Inert -- see RegistryConfigResolver's enforceMembership KDoc; IndicatorProcessor reads appConfig.registry.enforceMembership.
            enforceMembership = config.registry.enforceMembership,
            malformedOverrideCounter = metricsServer?.malformedOverrideCounter,
            unknownSymbolCounter = metricsServer?.unknownSymbolCounter
        )
        val serdeConfig = mapOf("schema.registry.url" to config.kafka.schemaRegistryUrl)
        topology.addGlobalStore(
            Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(RegistryStoreProcessor.STORE_NAME),
                Serdes.String(),
                GenericAvroSerde().apply { configure(serdeConfig, false) }
            ).withLoggingDisabled(), // the compacted source topic IS the changelog for a global store
            "registry-source",
            Serdes.String().deserializer(),
            GenericAvroSerde().apply { configure(serdeConfig, false) }.deserializer(),
            config.registry.topic,
            "registry-processor",
            ProcessorSupplier { RegistryStoreProcessor(RegistryStoreProcessor.STORE_NAME, registryConfigResolver) }
        )
        registryConfigResolver
    } else {
        HoconConfigResolver(config)
    }
    onConfigResolverCreated(configResolver)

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
                configResolver = configResolver,
                metrics = metricsServer?.processing,
                clock = clock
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
                configResolver = configResolver,
                metrics = metricsServer?.processing,
                clock = clock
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
