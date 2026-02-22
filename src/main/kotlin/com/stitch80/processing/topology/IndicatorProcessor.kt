package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.divergence.DivergenceDetector
import com.stitch80.processing.divergence.PivotDetector
import com.stitch80.processing.indicator.AoCalculator
import com.stitch80.processing.indicator.EmaCalculator
import com.stitch80.processing.indicator.RsiCalculator
import com.stitch80.processing.indicator.StochasticCalculator
import com.stitch80.processing.serialization.CandleInput
import com.stitch80.processing.serialization.KlineMapper
import com.stitch80.processing.signal.SignalDetector
import com.stitch80.processing.state.CandleSnapshot
import com.stitch80.processing.state.IndicatorState
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.KeyValueStore

private val logger = KotlinLogging.logger {}

/**
 * Main Kafka Streams Processor that:
 * 1. Receives closed kline candles (GenericRecord from Avro)
 * 2. Loads indicator state from the state store (keyed by symbol:interval)
 * 3. Computes all indicators (RSI, EMA, Stochastic, AO)
 * 4. Detects pivots and divergences
 * 5. Generates trading signals
 * 6. Forwards enriched records downstream
 */
class IndicatorProcessor(
    private val appConfig: AppConfig
) : Processor<String, GenericRecord, String, GenericRecord> {

    private lateinit var context: ProcessorContext<String, GenericRecord>
    private lateinit var stateStore: KeyValueStore<String, IndicatorState>

    // Calculators (stateless — configuration only)
    private val rsiCalc = RsiCalculator(appConfig.indicators.rsi)
    private val emaCalc = EmaCalculator(appConfig.indicators.ema)
    private val stochCalc = StochasticCalculator(appConfig.indicators.stochastic)
    private val aoCalc = AoCalculator(appConfig.indicators.ao)
    private val pivotDetector = PivotDetector(appConfig.signal.divergence)
    private val divergenceDetector = DivergenceDetector(appConfig.signal)
    private val signalDetector = SignalDetector(appConfig.signal)

    companion object {
        const val STATE_STORE_NAME = "indicator-state"
    }

    override fun init(context: ProcessorContext<String, GenericRecord>) {
        this.context = context
        this.stateStore = context.getStateStore(STATE_STORE_NAME)
        logger.info { "IndicatorProcessor initialized" }
    }

    override fun process(record: Record<String, GenericRecord>) {
        val candle: CandleInput
        try {
            candle = KlineMapper.fromGenericRecord(record.value())
        } catch (e: Exception) {
            logger.error(e) { "Failed to parse candle record: ${record.value()}" }
            return
        }

        // Only process closed candles
        if (!candle.isClosed) return

        // State key: "BTCUSDT:1h"
        val stateKey = "${candle.symbol}:${candle.interval}"

        // Load or create state
        val state = stateStore[stateKey] ?: IndicatorState()
        state.barIndex++

        // === COMPUTE INDICATORS ===

        // RSI
        rsiCalc.calculate(candle.close, state)

        // EMA
        emaCalc.calculate(candle.close, state)

        // Stochastic
        stochCalc.calculate(candle.high, candle.low, candle.close, state)

        // AO
        aoCalc.calculate(candle.high, candle.low, state)

        // RSI rebound buffer (rolling window of RSI for momentum detection)
        if (!state.rsiValue.isNaN()) {
            state.rsiReboundBuffer.add(state.rsiValue)
            if (state.rsiReboundBuffer.size > appConfig.signal.momentum.reboundLookback) {
                state.rsiReboundBuffer.removeAt(0)
            }
        }

        // === PIVOT DETECTION ===
        val snapshot = CandleSnapshot(
            barIndex = state.barIndex,
            high = candle.high,
            low = candle.low,
            close = candle.close,
            rsi = state.rsiValue
        )
        pivotDetector.detect(snapshot, state)

        // === DIVERGENCE DETECTION ===
        val divergence = divergenceDetector.detect(state)

        // === SIGNAL DETECTION ===
        val signal = signalDetector.detect(
            state = state,
            divergence = divergence,
            open = candle.open,
            close = candle.close,
            high = candle.high,
            low = candle.low
        )

        // === UPDATE PREVIOUS CANDLE STATE (for next iteration's confirmation filters) ===
        state.prevPrevRsi = state.prevRsi
        state.prevRsi = state.rsiValue
        state.prevOpen = candle.open
        state.prevClose = candle.close
        state.prevHigh = candle.high
        state.prevLow = candle.low

        // === PERSIST STATE ===
        stateStore.put(stateKey, state)

        // === BUILD ENRICHED OUTPUT ===
        val enriched = EnrichedRecordBuilder.build(candle, state, divergence, signal)

        // Forward downstream
        context.forward(Record(record.key(), enriched, record.timestamp()))

        if (signal.signal != null) {
            logger.info {
                "Signal ${signal.signal} (${signal.signalType}) for ${candle.symbol}:${candle.interval} " +
                        "at bar ${state.barIndex}, close=${candle.close}, RSI=${String.format("%.2f", state.rsiValue)}"
            }
        }
    }
}
