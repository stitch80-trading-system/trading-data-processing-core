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
        signal: SignalResult,
        emaWaveSignal: SignalResult = SignalResult()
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
        record.put("atr", if (state.atrValue.isNaN()) null else state.atrValue)

        // EMA Wave indicators (null if not yet warmed up)
        record.put("ema34High", if (state.emaWave34High.isNaN()) null else state.emaWave34High)
        record.put("ema34Close", if (state.emaWave34Close.isNaN()) null else state.emaWave34Close)
        record.put("ema34Low", if (state.emaWave34Low.isNaN()) null else state.emaWave34Low)
        record.put("ema8", if (state.emaWave8.isNaN()) null else state.emaWave8)
        record.put("ema21", if (state.emaWave21.isNaN()) null else state.emaWave21)
        record.put("adx", if (state.adxValue.isNaN()) null else state.adxValue)

        // Divergence+Momentum signals
        record.put("signal", signal.signal)
        record.put("signalType", signal.signalType)

        // Stop-loss parameters (only populated when signal is present)
        record.put("slStrategy", signal.slStrategy)
        record.put("slPct", signal.slPct)
        record.put("slPrice", signal.slPrice)

        // Take-profit target levels (only populated when signal is present)
        record.put("tp1Price", signal.tp1Price)
        record.put("tp2Price", signal.tp2Price)
        record.put("tp3Price", signal.tp3Price)

        // EMA Wave signals (separate from Divergence+Momentum)
        record.put("ewSignal", emaWaveSignal.signal)
        record.put("ewSignalType", emaWaveSignal.signalType)
        record.put("ewSlStrategy", emaWaveSignal.slStrategy)
        record.put("ewSlPct", emaWaveSignal.slPct)
        record.put("ewSlPrice", emaWaveSignal.slPrice)

        // What each EMA Wave SL strategy would independently place (multi-strategy backtest prep)
        record.put("ewSlAtrPrice", emaWaveSignal.ewSlAtrPrice)
        record.put("ewSlAtrPct", emaWaveSignal.ewSlAtrPct)
        record.put("ewSlSwingPrice", emaWaveSignal.ewSlSwingPrice)
        record.put("ewSlSwingPct", emaWaveSignal.ewSlSwingPct)
        record.put("ewSlRibbonPrice", emaWaveSignal.ewSlRibbonPrice)
        record.put("ewSlRibbonPct", emaWaveSignal.ewSlRibbonPct)

        record.put("ewTp1Price", emaWaveSignal.tp1Price)
        record.put("ewTp2Price", emaWaveSignal.tp2Price)
        record.put("ewTp3Price", emaWaveSignal.tp3Price)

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
