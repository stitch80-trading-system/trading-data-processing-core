package com.stitch80.processing.topology

import com.stitch80.processing.serialization.CandleInput
import com.stitch80.processing.signal.SignalResult
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import java.util.UUID

/**
 * Builds an Avro GenericRecord for the SignalEvent output schema.
 * Only invoked when a signal (BUY/SELL) is detected — not on every candle.
 */
object SignalRecordBuilder {

    val avroSchema: Schema by lazy {
        val stream = SignalRecordBuilder::class.java
            .getResourceAsStream("/avro/SignalEvent.avsc")
            ?: throw IllegalStateException("SignalEvent.avsc not found on classpath")
        Schema.Parser().parse(stream)
    }

    fun build(candle: CandleInput, signal: SignalResult): GenericRecord {
        val record = GenericData.Record(avroSchema)

        record.put("eventId", UUID.randomUUID().toString())
        record.put("timestamp", candle.closeTime)
        record.put("symbol", candle.symbol)
        record.put("interval", candle.interval)
        record.put("signal", signal.signal)
        record.put("signalType", signal.signalType)
        record.put("closePrice", candle.close)

        // Stop-loss parameters
        record.put("slStrategy", signal.slStrategy)
        record.put("slPrice", signal.slPrice)
        record.put("slPct", signal.slPct)

        // Take-profit levels
        record.put("tp1Price", signal.tp1Price)
        record.put("tp2Price", signal.tp2Price)
        record.put("tp3Price", signal.tp3Price)

        // Signal source (strategy identifier)
        record.put("signalSource", signal.signalSource)

        return record
    }
}
