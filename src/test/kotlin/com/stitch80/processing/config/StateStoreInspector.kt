package com.stitch80.processing.config

import com.stitch80.processing.state.IndicatorState
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.junit.jupiter.api.Test
import org.rocksdb.Options
import org.rocksdb.RocksDB
import java.io.File

/**
 * Reads the RocksDB state store directly to inspect indicator values.
 * Only works when the Kafka Streams processor is NOT running.
 */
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
                        println("  rsiValue=${state.rsiValue}")
                        println("  stochK=${state.stochK}, stochD=${state.stochD}")
                        println("  stochPrevK=${state.stochPrevK}, stochPrevD=${state.stochPrevD}")
                        println("  ema20=${state.ema20}, ema50=${state.ema50}")
                        println("  aoValue=${state.aoValue}")
                        println("  pendingVetoSignal=${state.pendingVetoSignal}")
                        println("  pendingVetoSignalType=${state.pendingVetoSignalType}")
                        println("  pendingVetoExpiry=${state.pendingVetoExpiry}")
                        println("  lastBuyBar=${state.lastBuyBar}, lastSellBar=${state.lastSellBar}")
                        println("  lastSignalBar=${state.lastSignalBar}")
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
