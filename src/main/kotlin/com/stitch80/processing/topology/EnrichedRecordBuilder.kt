package com.stitch80.processing.topology

import com.stitch80.processing.divergence.DivergenceResult
import com.stitch80.processing.serialization.CandleInput
import com.stitch80.processing.signal.SignalResult
import com.stitch80.processing.state.IndicatorState
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord

/**
 * Builds an Avro GenericRecord for the enriched kline output schema.
 */
object EnrichedRecordBuilder {

    // Load schema from classpath
    val avroSchema: Schema by lazy {
        val stream = EnrichedRecordBuilder::class.java
            .getResourceAsStream("/avro/EnrichedKlineEvent.avsc")
            ?: throw IllegalStateException("EnrichedKlineEvent.avsc not found on classpath")
        Schema.Parser().parse(stream)
    }

    fun build(
        candle: CandleInput,
        state: IndicatorState,
        divergence: DivergenceResult,
        signal: SignalResult
    ): GenericRecord {
        val record = GenericData.Record(avroSchema)

        // OHLCV fields
        record.put("symbol", candle.symbol)
        record.put("interval", candle.interval)
        record.put("openTime", candle.openTime)
        record.put("closeTime", candle.closeTime)
        record.put("open", candle.open.toString())
        record.put("high", candle.high.toString())
        record.put("low", candle.low.toString())
        record.put("close", candle.close.toString())
        record.put("baseVolume", candle.baseVolume)
        record.put("quoteVolume", candle.quoteVolume)
        record.put("numberOfTrades", candle.numberOfTrades)

        // Indicators (null if not yet warmed up)
        record.put("rsi", if (state.rsiValue.isNaN()) null else state.rsiValue)
        record.put("stochK", if (state.stochK.isNaN()) null else state.stochK)
        record.put("stochD", if (state.stochD.isNaN()) null else state.stochD)
        record.put("ao", if (state.aoValue.isNaN()) null else state.aoValue)
        record.put("ema20", if (state.ema20.isNaN()) null else state.ema20)
        record.put("ema50", if (state.ema50.isNaN()) null else state.ema50)

        // Signals
        record.put("signal", signal.signal)
        record.put("signalType", signal.signalType)

        // Divergences
        record.put("bullishDivergence", divergence.bullishDivergence)
        record.put("bearishDivergence", divergence.bearishDivergence)
        record.put("hiddenBullishDivergence", divergence.hiddenBullishDivergence)
        record.put("hiddenBearishDivergence", divergence.hiddenBearishDivergence)

        // Processing metadata
        record.put("processingTime", System.currentTimeMillis())

        return record
    }

    fun getOutputSchema(): Schema = avroSchema
}
