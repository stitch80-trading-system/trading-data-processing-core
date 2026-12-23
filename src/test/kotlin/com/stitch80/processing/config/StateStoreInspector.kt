package com.stitch80.processing.config

import com.stitch80.processing.state.IndicatorState
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Test
import org.rocksdb.Options
import org.rocksdb.RocksDB
import java.io.File

/**
 * Reads the RocksDB state store directly to inspect indicator values.
 * Only works when the Kafka Streams processor is NOT running.
 * A manual debugging aid, not a test: remove `@Disabled` to run it locally.
 */
@Disabled("manual debugging aid, not a test")
class StateStoreInspector {

    private val stateDir = "/tmp/kafka-streams/trading-data-processing-core/0_0/rocksdb/indicator-state"

    @Test
    fun `inspect state store for all symbol-interval keys`() {
        val dir = File(stateDir)
        if (!dir.exists()) {
            println("State store not found at $stateDir")
            return
        }

        RocksDB.loadLibrary()
        val options = Options().setCreateIfMissing(false)
        val mapper = jacksonObjectMapper()

        try {
            val db = RocksDB.openReadOnly(options, stateDir)

            val keys = listOf(
                "SOLUSDT:1h", "SOLUSDT:4h", "SOLUSDT:1d", "SOLUSDT:1w",
                "BTCUSDT:1h", "BTCUSDT:4h", "BTCUSDT:1d", "BTCUSDT:1w",
                "ETHUSDT:1h", "ETHUSDT:4h", "ETHUSDT:1d", "ETHUSDT:1w"
            )

            println("\n=== STATE STORE INSPECTION ===")
            for (key in keys) {
                val bytes = db.get(key.toByteArray(Charsets.UTF_8))
                if (bytes != null) {
                    try {
                        val state = mapper.readValue(bytes, IndicatorState::class.java)
                        println("\n[$key]")
                        println("  barIndex=${state.barIndex}")
                        println("  atrValue=${state.atrValue}")
                        println("  emaWaveLastBuyBar=${state.emaWaveLastBuyBar}, emaWaveLastSellBar=${state.emaWaveLastSellBar}")
                        println("  emaWaveLastSignalBar=${state.emaWaveLastSignalBar}")
                    } catch (e: Exception) {
                        println("\n[$key] DESERIALIZATION ERROR: ${e.message}")
                        println("  Raw JSON: ${String(bytes, Charsets.UTF_8).take(500)}")
                    }
                } else {
                    println("\n[$key] NOT FOUND in state store")
                }
            }

            db.close()
            println("\n=== END INSPECTION ===\n")
        } catch (e: Exception) {
            println("Failed to open state store: ${e.message}")
            e.printStackTrace()
        }
    }
}
