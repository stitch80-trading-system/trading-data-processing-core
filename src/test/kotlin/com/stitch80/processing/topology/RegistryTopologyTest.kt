package com.stitch80.processing.topology

import com.stitch80.processing.buildTopology
import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.kafka.RegistryStoreProcessor
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.TopologyTestDriver
import org.apache.kafka.streams.state.KeyValueStore
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.util.Properties
import java.util.UUID

/**
 * End-to-end coverage of the Phase 4 registry seam through the REAL topology
 * ([buildTopology], `internal` specifically so this test can call it -- see its own KDoc),
 * driven with [TopologyTestDriver] rather than [org.apache.kafka.streams.processor.api.MockProcessorContext]
 * like the other `topology` package tests: this is the one place that must prove the global
 * store [RegistryStoreProcessor] writes into is the SAME store [IndicatorProcessor] reads
 * through, which a hand-fed `MockProcessorContext` cannot exercise because it never runs
 * `Topology.addGlobalStore`'s own wiring.
 *
 * Each test gets its own random `mock://` Schema Registry scope (see [configWith]) so that
 * registering the InstrumentConfig/KlineEvent schemas here never collides with another test's
 * mock registry state in the same JVM.
 */
class RegistryTopologyTest {

    private val appConfig = AppConfig.load()

    @Test
    fun `topology has no global store when the registry is disabled`() {
        val topology = buildTopology(configWith(registryEnabled = false))
        assertThat(topology.describe().globalStores()).isEmpty()
    }

    @Test
    fun `a registry record published before a candle changes how that candle is processed`() {
        val config = configWith(registryEnabled = true)

        TopologyTestDriver(buildTopology(config, clock = TopologyHarness.CLOCK), streamsProps(config)).use { driver ->
            val avroSerializer = avroSerde(config).serializer()

            // BTCUSDT:1d carries NO HOCON override at all (regime-filter.mode defaults to NONE).
            // The previous version of this test used XYZ:GOLD:1d, which application.conf ALREADY
            // sets to ADX via its own HOCON symbol override -- so the assertion below would pass
            // identically whether or not the registry record was consulted at all. BTCUSDT
            // guarantees any ADX output can only be explained by the registry override actually
            // reaching config resolution.
            driver.createInputTopic(config.registry.topic, Serdes.String().serializer(), avroSerializer)
                .pipeInput(
                    "BTCUSDT:1d",
                    instrumentConfigRecord(
                        storageSymbol = "BTCUSDT",
                        interval = "1d",
                        overridesJson = """{"regime_filter":{"mode":"ADX"}}"""
                    )
                )

            val candleTopic = driver.createInputTopic(CANDLE_TOPIC, Serdes.String().serializer(), avroSerializer)
            var openTime = BASE_OPEN_TIME
            repeat(BAR_COUNT) { i ->
                candleTopic.pipeInput("BTCUSDT", candleRecord("BTCUSDT", "1d", openTime, i))
                openTime += BAR_DURATION_MS
            }

            val outputs = driver.createOutputTopic(
                config.kafka.outputTopic, Serdes.String().deserializer(), avroSerde(config).deserializer()
            ).readValuesToList()

            assertThat(outputs).hasSize(BAR_COUNT)
            assertThat(outputs.any { it.get("adx") != null })
                .describedAs(
                    "ADX must have been computed on at least one bar -- AdxCalculator is only " +
                        "constructed when regime-filter.mode=ADX (IndicatorProcessor.detectorsFor), " +
                        "and BTCUSDT:1d has no HOCON override at all, so a non-null adx column can " +
                        "only be explained by the registry override published above actually " +
                        "reaching config resolution before these candles were processed"
                )
                .isTrue()
        }
    }

    @Test
    fun `a tombstone removes an instrument from the store`() {
        val config = configWith(registryEnabled = true)

        TopologyTestDriver(buildTopology(config, clock = TopologyHarness.CLOCK), streamsProps(config)).use { driver ->
            val registryTopic = driver.createInputTopic(
                config.registry.topic, Serdes.String().serializer(), avroSerde(config).serializer()
            )
            registryTopic.pipeInput(
                "XYZ:GOLD:1d",
                instrumentConfigRecord(storageSymbol = "XYZ:GOLD", interval = "1d", overridesJson = "{}")
            )
            registryTopic.pipeInput("XYZ:GOLD:1d", null)

            val store: KeyValueStore<String, GenericRecord> = driver.getKeyValueStore(RegistryStoreProcessor.STORE_NAME)
            assertThat(store.get("XYZ:GOLD:1d")).isNull()
        }
    }

    // ── Fixtures ─────────────────────────────────────────────────────────────────────────

    /**
     * A private mock:// Schema Registry scope per config, so each test's schema registrations
     * are isolated from every other test in this JVM. backtestBranchEnabled is off because
     * these tests only ever feed the realtime topic -- the backtest branch's own source/store
     * would just be unused overhead here.
     */
    private fun configWith(registryEnabled: Boolean): AppConfig {
        val mockRegistryUrl = "mock://registry-topology-test-${UUID.randomUUID()}"
        return appConfig.copy(
            kafka = appConfig.kafka.copy(schemaRegistryUrl = mockRegistryUrl, backtestBranchEnabled = false),
            registry = appConfig.registry.copy(enabled = registryEnabled)
        )
    }

    private fun streamsProps(config: AppConfig): Properties = Properties().apply {
        put(StreamsConfig.APPLICATION_ID_CONFIG, "registry-topology-test-${UUID.randomUUID()}")
        put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("registry-topology-test").toString())
        put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, "org.apache.kafka.common.serialization.Serdes\$StringSerde")
        put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, "io.confluent.kafka.streams.serdes.avro.GenericAvroSerde")
        put("schema.registry.url", config.kafka.schemaRegistryUrl)
    }

    private fun avroSerde(config: AppConfig): GenericAvroSerde =
        GenericAvroSerde().apply { configure(mapOf("schema.registry.url" to config.kafka.schemaRegistryUrl), false) }

    private fun instrumentConfigRecord(storageSymbol: String, interval: String, overridesJson: String): GenericRecord =
        GenericData.Record(instrumentConfigSchema).apply {
            put("storageSymbol", storageSymbol)
            put("interval", interval)
            put("strategyOverrides", overridesJson)
            put("enabled", true)
        }

    private val instrumentConfigSchema: Schema = SchemaBuilder.record("InstrumentConfig").fields()
        .requiredString("storageSymbol")
        .requiredString("interval")
        .requiredString("strategyOverrides")
        .requiredBoolean("enabled")
        .endRecord()

    /**
     * A steady synthetic uptrend: high/low/close all move in lockstep with open, so every bar
     * has real (non-zero) true range and directional movement -- what AdxCalculator actually
     * needs to warm up. AdxCalculator needs ~2x adx-period (14) bars before it emits a value
     * (see its own KDoc); BAR_COUNT gives it comfortable headroom.
     */
    private fun candleRecord(symbol: String, interval: String, openTime: Long, index: Int): GenericRecord {
        val open = 100.0 + index * 0.5
        return GenericData.Record(klineSchema).apply {
            put("symbol", symbol)
            put("interval", interval)
            put("openTime", openTime)
            put("closeTime", openTime + BAR_DURATION_MS - 1)
            put("open", open)
            put("high", open + 1.0)
            put("low", open - 0.5)
            put("close", open + 0.7)
            put("baseVolume", "10")
            put("quoteVolume", "1000")
            put("numberOfTrades", 5L)
            put("isClosed", true)
        }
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

    companion object {
        private const val CANDLE_TOPIC = "raw.hyperliquid.klines.test"
        private const val BASE_OPEN_TIME = 1_800_000_000_000L
        private const val BAR_DURATION_MS = 24 * 60 * 60 * 1000L
        private const val BAR_COUNT = 40
    }
}
