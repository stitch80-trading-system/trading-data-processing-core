package com.stitch80.processing.topology

import com.stitch80.processing.buildTopology
import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.metrics.MetricsServer
import com.stitch80.processing.state.IndicatorState
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.TopologyTestDriver
import org.apache.kafka.streams.state.KeyValueStore
import org.apache.kafka.streams.test.TestRecord
import java.nio.file.Files
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.Properties
import java.util.UUID

/**
 * The real topology ([buildTopology]) under a [TopologyTestDriver], with helpers to seed and read
 * the indicator state store and to pipe candles. Feeds the realtime branch, or the backtest branch
 * when [backtest] is set.
 */
internal class TopologyHarness(
    base: AppConfig = AppConfig.load(),
    backtest: Boolean = false,
    metricsServer: MetricsServer? = null,
    clock: Clock = CLOCK
) : AutoCloseable {

    private val registryUrl = "mock://topology-harness-${UUID.randomUUID()}"

    private val config = base.copy(
        kafka = base.kafka.copy(schemaRegistryUrl = registryUrl, backtestBranchEnabled = backtest),
        registry = base.registry.copy(enabled = false)
    )

    private val serde = GenericAvroSerde().apply { configure(mapOf("schema.registry.url" to registryUrl), false) }

    private val driver = TopologyTestDriver(
        buildTopology(config, metricsServer, clock),
        Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "topology-harness-${UUID.randomUUID()}")
            put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("topology-harness").toString())
            put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, "org.apache.kafka.common.serialization.Serdes\$StringSerde")
            put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, "io.confluent.kafka.streams.serdes.avro.GenericAvroSerde")
            put("schema.registry.url", registryUrl)
        }
    )

    val store: KeyValueStore<String, IndicatorState> = driver.getKeyValueStore(
        if (backtest) IndicatorProcessor.BACKTEST_STATE_STORE_NAME else IndicatorProcessor.STATE_STORE_NAME
    )

    private val input = driver.createInputTopic(
        if (backtest) "hist.binance.klines.test" else "raw.hyperliquid.klines.test",
        Serdes.String().serializer(),
        serde.serializer()
    )

    private val enriched = driver.createOutputTopic(
        if (backtest) config.kafka.backtestOutputTopic else config.kafka.outputTopic,
        Serdes.String().deserializer(),
        serde.deserializer()
    )

    private val signalsTopic by lazy {
        driver.createOutputTopic(config.kafka.signalsTopic, Serdes.String().deserializer(), serde.deserializer())
    }

    /** Signals forwarded to the signals topic since the last call. */
    fun signals(): List<GenericRecord> = signalsTopic.readValuesToList()

    /** Pipes bar number [bar] of the test series. [headers] are warmup marker header names. */
    fun pipe(
        bar: Int,
        high: Double,
        low: Double,
        close: Double,
        open: Double = close,
        isClosed: Boolean = true,
        headers: List<String> = emptyList()
    ) {
        val value = candle(bar, high, low, close, open, isClosed)
        val recordHeaders = RecordHeaders()
        headers.forEach { recordHeaders.add(it, byteArrayOf(1)) }
        input.pipeInput(TestRecord(SYMBOL, value, recordHeaders))
    }

    /** Pipes a closed or open candle with arbitrary times. */
    fun pipeTimes(openTime: Long, closeTime: Long, isClosed: Boolean = true, headers: List<String> = emptyList()) {
        val value = candle(0, high = 101.0, low = 99.0, close = 100.0, isClosed = isClosed)
        value.put("openTime", openTime)
        value.put("closeTime", closeTime)
        val recordHeaders = RecordHeaders()
        headers.forEach { recordHeaders.add(it, byteArrayOf(1)) }
        input.pipeInput(TestRecord(SYMBOL, value, recordHeaders))
    }

    /** Enriched records forwarded since the last call, with their record timestamps. */
    fun output(): List<TestRecord<String, GenericRecord>> = enriched.readRecordsToList()

    fun rows(): List<GenericRecord> = output().map { it.value() }

    override fun close() = driver.close()

    companion object {
        const val SYMBOL = "TESTUSDT"
        const val INTERVAL = "4h"
        const val STATE_KEY = "$SYMBOL:$INTERVAL"
        private const val BAR_MS = 4 * 60 * 60 * 1000L
        private const val BASE_OPEN_TIME = 1_800_000_000_000L

        fun openTime(bar: Int): Long = BASE_OPEN_TIME + bar * BAR_MS

        fun closeTime(bar: Int): Long = openTime(bar) + BAR_MS - 1

        /**
         * Fixed wall-clock time later than every fixture candle in this package, so that the check
         * against future open times does not depend on the date the suite runs on.
         */
        val CLOCK: Clock = Clock.fixed(Instant.ofEpochMilli(closeTime(1000)), ZoneOffset.UTC)

        fun candle(
            bar: Int,
            high: Double,
            low: Double,
            close: Double,
            open: Double = close,
            isClosed: Boolean = true
        ): GenericRecord = GenericData.Record(klineSchema).apply {
            put("symbol", SYMBOL)
            put("interval", INTERVAL)
            put("openTime", openTime(bar))
            put("closeTime", closeTime(bar))
            put("open", open)
            put("high", high)
            put("low", low)
            put("close", close)
            put("baseVolume", "10")
            put("quoteVolume", "1000")
            put("numberOfTrades", 5L)
            put("isClosed", isClosed)
        }

        private val klineSchema: Schema = SchemaBuilder.record("KlineEvent").fields()
            .requiredString("symbol")
            .requiredString("interval")
            .requiredLong("openTime")
            .requiredLong("closeTime")
            .requiredDouble("open")
            .requiredDouble("high")
            .requiredDouble("low")
            .requiredDouble("close")
            .requiredString("baseVolume")
            .requiredString("quoteVolume")
            .requiredLong("numberOfTrades")
            .requiredBoolean("isClosed")
            .endRecord()
    }
}

/** A warmed-up series that is about to meet the SELL conditions, with ATR(14) equal to 1. */
internal fun sellReadyState() = IndicatorState(
    barIndex = 100,
    atrTrBuffer = MutableList(14) { 1.0 },
    atrValue = 1.0,
    prevClose = 100.0,
    emaWaveWarmupCount = 100,
    emaWave34High = 110.0,
    emaWave34Close = 100.0,
    emaWave34Low = 90.0,
    emaWave8 = 97.0,
    emaWave21 = 99.0,
    emaWaveTrend = "BEARISH",
    emaWaveCrossoverDirection = "BEARISH",
    emaWaveBarsSinceCrossover = 5
)

/** Pipes a candle that makes [sellReadyState] emit a SELL. */
internal fun TopologyHarness.pipeSellBar(bar: Int = 0) =
    pipe(bar, high = 101.0, low = 99.5, close = 99.8, open = 100.0)
