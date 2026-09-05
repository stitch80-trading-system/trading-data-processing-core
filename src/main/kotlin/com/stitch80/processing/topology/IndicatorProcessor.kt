package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.DirectionalStopLossConfig
import com.stitch80.processing.config.EmaWaveConfig
import com.stitch80.processing.config.SignalConfig
import com.stitch80.processing.config.TpLevelConfig
import com.stitch80.processing.divergence.DivergenceDetector
import com.stitch80.processing.divergence.DivergenceResult
import com.stitch80.processing.divergence.PivotDetector
import com.stitch80.processing.indicator.*
import com.stitch80.processing.serialization.CandleInput
import com.stitch80.processing.serialization.KlineMapper
import com.stitch80.processing.signal.EmaWaveSignalDetector
import com.stitch80.processing.signal.SignalDetector
import com.stitch80.processing.signal.SignalResult
import com.stitch80.processing.state.CandleSnapshot
import com.stitch80.processing.state.IndicatorState
import io.micrometer.core.instrument.Counter
import java.time.Instant
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.KeyValueStore
import kotlin.math.abs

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
    private val appConfig: AppConfig,
    private val stateStoreName: String = STATE_STORE_NAME,
    private val enrichedSinkName: String = ENRICHED_SINK_NAME,
    private val signalsSinkName: String? = SIGNALS_SINK_NAME,
    private val maxSignalAgeMs: Long = Long.MAX_VALUE,
    private val resetOnWarmup: Boolean = false,
    private val htfStateMissingCounter: Counter? = null
) : Processor<String, GenericRecord, String, GenericRecord> {

    private lateinit var context: ProcessorContext<String, GenericRecord>
    private lateinit var stateStore: KeyValueStore<String, IndicatorState>

    // Calculators (stateless — configuration only, shared across all intervals)
    private val rsiCalc = RsiCalculator(appConfig.indicators.rsi)
    private val emaCalc = EmaCalculator(appConfig.indicators.ema)
    private val stochCalc = StochasticCalculator(appConfig.indicators.stochastic)
    private val aoCalc = AoCalculator(appConfig.indicators.ao)
    private val atrCalc = AtrCalculator(appConfig.indicators.atr)

    /**
     * Per-interval signal detectors. Each interval may have its own SignalConfig
     * (via HOCON overrides), so we lazily create detector instances per interval.
     */
    private data class IntervalDetectors(
        val signalConfig: SignalConfig,
        val pivotDetector: PivotDetector,
        val divergenceDetector: DivergenceDetector,
        val signalDetector: SignalDetector,
        val emaWaveConfig: EmaWaveConfig,
        val emaWaveCalc: EmaWaveCalculator,
        val emaWaveDetector: EmaWaveSignalDetector,
        val adxCalc: AdxCalculator?
    )

    private val detectorsByKey = mutableMapOf<String, IntervalDetectors>()

    /**
     * Tracks keys where warmup candles should be skipped (real-time mode only).
     * When warmup runs but the state store already has state for a key,
     * subsequent warmup candles for that key are skipped to preserve
     * the long-accumulated indicator state.
     */
    private val warmupSkipKeys = mutableSetOf<String>()

    /**
     * HTF keys already warned about missing state — first miss per key logs WARN,
     * repeats log DEBUG. Cleared when the state appears so a later regression warns again.
     */
    private val warnedHtfKeys = mutableSetOf<String>()

    private fun detectorsFor(symbol: String, interval: String): IntervalDetectors =
        detectorsByKey.computeIfAbsent("$symbol:$interval") {
            val cfg = appConfig.signalConfigFor(symbol, interval)
            val ewCfg = appConfig.emaWaveConfigFor(symbol, interval)
            IntervalDetectors(
                signalConfig = cfg,
                pivotDetector = PivotDetector(cfg.divergence),
                divergenceDetector = DivergenceDetector(cfg),
                signalDetector = SignalDetector(cfg),
                emaWaveConfig = ewCfg,
                emaWaveCalc = EmaWaveCalculator(ewCfg.ribbon),
                emaWaveDetector = EmaWaveSignalDetector(ewCfg),
                adxCalc = if (ewCfg.enabled && ewCfg.regimeFilter.mode == "ADX")
                    AdxCalculator(ewCfg.regimeFilter.adxPeriod) else null
            )
        }

    companion object {
        const val STATE_STORE_NAME = "indicator-state"
        const val ENRICHED_SINK_NAME = "enriched-sink"
        const val SIGNALS_SINK_NAME = "signals-sink"
        const val ENRICHED_BACKTEST_SINK_NAME = "enriched-backtest-sink"
        const val BACKTEST_STATE_STORE_NAME = "indicator-state-backtest"

        /** Kafka header present on ALL warmup candles — lets the processor identify warmup data. */
        const val WARMUP_HEADER = "X-Warmup"

        /** Kafka header on the FIRST warmup candle per (symbol, interval) — triggers state reset. */
        const val RESET_STATE_HEADER = "X-Warmup-Reset"
    }

    override fun init(context: ProcessorContext<String, GenericRecord>) {
        this.context = context
        this.stateStore = context.getStateStore(stateStoreName)
        logger.info { "IndicatorProcessor initialized (store=$stateStoreName, signals=${signalsSinkName != null}, resetOnWarmup=$resetOnWarmup)" }
    }

    /**
     * Determines whether a warmup candle should be skipped.
     *
     * Warmup candles carry X-Warmup header; the first candle per key also has X-Warmup-Reset.
     * Behavior depends on resetOnWarmup flag:
     *   resetOnWarmup=true  (backtest): clear state on X-Warmup-Reset, process all warmup candles
     *   resetOnWarmup=false (realtime): skip warmup candles if state already exists (preserve accumulated state)
     *
     * @return true if the candle should be skipped (not processed)
     */
    private fun shouldSkipForWarmup(record: Record<String, GenericRecord>, stateKey: String): Boolean {
        val isWarmup = record.headers().lastHeader(WARMUP_HEADER) != null
        val isWarmupReset = record.headers().lastHeader(RESET_STATE_HEADER) != null

        if (!isWarmup) {
            warmupSkipKeys.remove(stateKey)
            return false
        }

        if (resetOnWarmup) {
            // Backtest mode: reset state on first warmup candle, process all
            if (isWarmupReset) {
                stateStore.delete(stateKey)
                detectorsByKey.remove(stateKey)
                logger.info { "Warmup reset: clearing state for $stateKey" }
            }
            return false
        }

        // Real-time mode: skip warmup if state already exists
        if (isWarmupReset) {
            if (stateStore[stateKey] != null) {
                warmupSkipKeys.add(stateKey)
                logger.info { "Warmup skip: state already seeded for $stateKey, skipping warmup candles" }
                return true
            }
            warmupSkipKeys.remove(stateKey)
            logger.info { "Warmup seed: no existing state for $stateKey, processing warmup candles" }
            return false
        }

        // Skip non-first warmup candles for already-seeded keys
        return stateKey in warmupSkipKeys
    }

    override fun process(record: Record<String, GenericRecord>) {
        val candle: CandleInput
        try {
            candle = KlineMapper.fromGenericRecord(record.value())
        } catch (e: Exception) {
            logger.error(e) { "Failed to parse candle record: ${record.value()}" }
            return
        }

        val stateKey = "${candle.symbol}:${candle.interval}"

        if (candle.isClosed) {
            // Direct path: Binance closed candles, historical data, backtest warmup
            processClosedCandle(candle, stateKey, record)
        } else {
            // Buffered path: Hyperliquid live updates (no isClosed from API)
            bufferAndDetectClose(candle, stateKey, record)
        }
    }

    /**
     * Buffers the latest unclosed candle update per (symbol:interval) in the state store.
     * When a candle arrives with a new openTime, the previously buffered candle is now
     * closed and gets processed through the full indicator pipeline.
     */
    private fun bufferAndDetectClose(candle: CandleInput, stateKey: String, record: Record<String, GenericRecord>) {
        val state = stateStore[stateKey] ?: IndicatorState()

        // Detect close: new openTime means previous candle is finalized
        if (state.bufferedCandleOpenTime != -1L && state.bufferedCandleOpenTime != candle.openTime) {
            val closedCandle = CandleInput(
                symbol = candle.symbol,
                interval = candle.interval,
                openTime = state.bufferedCandleOpenTime,
                closeTime = state.bufferedCandleCloseTime,
                open = state.bufferedCandleOpen,
                high = state.bufferedCandleHigh,
                low = state.bufferedCandleLow,
                close = state.bufferedCandleClose,
                baseVolume = state.bufferedCandleBaseVolume,
                quoteVolume = state.bufferedCandleQuoteVolume,
                numberOfTrades = state.bufferedCandleNumberOfTrades,
                isClosed = true,
            )
            // Process the now-closed candle through the full indicator pipeline
            processClosedCandle(closedCandle, stateKey, record, existingState = state)
        }

        // Buffer current candle (overwrite with latest values)
        state.bufferedCandleOpenTime = candle.openTime
        state.bufferedCandleCloseTime = candle.closeTime
        state.bufferedCandleOpen = candle.open
        state.bufferedCandleHigh = candle.high
        state.bufferedCandleLow = candle.low
        state.bufferedCandleClose = candle.close
        state.bufferedCandleBaseVolume = candle.baseVolume
        state.bufferedCandleQuoteVolume = candle.quoteVolume
        state.bufferedCandleNumberOfTrades = candle.numberOfTrades

        stateStore.put(stateKey, state)
    }

    /**
     * Processes a closed candle through the full indicator + signal pipeline.
     * This is the main processing path for both Binance (direct) and Hyperliquid (buffered).
     *
     * @param existingState pre-loaded state when called from bufferAndDetectClose to avoid double read
     */
    private fun processClosedCandle(
        candle: CandleInput,
        stateKey: String,
        record: Record<String, GenericRecord>,
        existingState: IndicatorState? = null,
    ) {
        // === WARMUP HANDLING ===
        if (shouldSkipForWarmup(record, stateKey)) return

        // Load or create state
        val state = existingState ?: stateStore[stateKey] ?: IndicatorState()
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

        // ATR (uses state.prevClose, updated at end-of-bar below — see AtrCalculator)
        atrCalc.calculate(candle.high, candle.low, state)

        // Resolve per-symbol:interval detectors (lazily created, uses config overrides)
        val detectors = detectorsFor(candle.symbol, candle.interval)

        // === EMA WAVE INDICATORS ===
        // Store prev EMA 8/21 for crossover detection (must happen before update)
        state.emaWavePrevEma8 = state.emaWave8
        state.emaWavePrevEma21 = state.emaWave21

        // EMA Wave ribbon (5 EMAs: 34 on High/Close/Low + 8/21 on Close)
        detectors.emaWaveCalc.calculate(candle.high, candle.close, candle.low, state)

        // ADX (only when EMA Wave enabled with ADX regime filter)
        detectors.adxCalc?.calculate(candle.high, candle.low, state)

        // ATR SMA buffer for EMA Wave ATR regime filter
        if (!state.atrValue.isNaN() && detectors.emaWaveConfig.enabled) {
            state.emaWaveAtrSmaBuffer.add(state.atrValue)
            if (state.emaWaveAtrSmaBuffer.size > detectors.emaWaveConfig.regimeFilter.atrPercentilePeriod) {
                state.emaWaveAtrSmaBuffer.removeAt(0)
            }
        }

        // RSI rebound buffer (rolling window of RSI for momentum detection)
        if (!state.rsiValue.isNaN()) {
            state.rsiReboundBuffer.add(state.rsiValue)
            if (state.rsiReboundBuffer.size > detectors.signalConfig.momentum.reboundLookback) {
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
        detectors.pivotDetector.detect(snapshot, state)

        // === DIVERGENCE DETECTION ===
        val divergence = detectors.divergenceDetector.detect(state)

        // === SIGNAL DETECTION (pending veto re-check → fresh detection → HTF veto) ===
        var signal = detectSignal(state, candle, divergence, detectors)

        // === ATTACH STOP-LOSS AND TAKE-PROFIT PARAMETERS ===
        if (signal.signal != null) {
            signal = computeStopLoss(signal, candle.close, state.atrValue, detectors.signalConfig)
            signal = computeTakeProfit(signal, candle.close, state.atrValue, detectors.signalConfig)
        }

        // === EMA WAVE SIGNAL DETECTION ===
        val volume = candle.baseVolume.toDoubleOrNull() ?: 0.0
        var emaWaveSignal = detectors.emaWaveDetector.detect(
            state, candle.open, candle.close, candle.high, candle.low, volume
        )

        // Attach SL for EMA Wave signal
        if (emaWaveSignal.signal != null) {
            emaWaveSignal = computeEmaWaveStopLoss(
                emaWaveSignal, candle.close, state, detectors.emaWaveConfig
            )
        }

        // === EMA WAVE TRAILING SL & POSITION MANAGEMENT ===
        emaWaveSignal = updateEmaWavePosition(emaWaveSignal, candle, state, detectors.emaWaveConfig)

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
        val enriched = EnrichedRecordBuilder.build(candle, state, divergence, signal, emaWaveSignal)

        // Forward enriched record to the configured enriched sink (all candles)
        context.forward(Record(record.key(), enriched, record.timestamp()), enrichedSinkName)

        // Forward Divergence+Momentum signal to signals-sink
        forwardSignal(signal, candle, record)

        // Forward EMA Wave signal to signals-sink (only when forward-signals is enabled)
        if (detectors.emaWaveConfig.forwardSignals) {
            forwardSignal(emaWaveSignal, candle, record)
        }

        logSignal(signal, candle, state)
        logSignal(emaWaveSignal, candle, state)
    }

    /**
     * Applies higher-timeframe veto filter. If a signal was detected but the
     * higher-TF state indicates unfavorable conditions, the signal is suppressed.
     *
     * BUY vetoed when higher-TF RSI is outside the neutral zone [min, max].
     * SELL vetoed when higher-TF stochastic K exceeds threshold OR higher-TF RSI exceeds threshold.
     * Either SELL condition triggers the veto (OR logic); set threshold to 100 to disable one.
     *
     * Gracefully passes through if HTF state is missing or indicators are NaN.
     */
    private fun applyHtfVeto(
        signal: SignalResult,
        symbol: String,
        config: SignalConfig
    ): SignalResult {
        if (signal.signal == null) return signal
        val veto = config.htfVeto
        if (!veto.enabled || veto.higherInterval.isEmpty()) return signal

        val htfKey = "$symbol:${veto.higherInterval}"
        val htfState = stateStore[htfKey] ?: run {
            htfStateMissingCounter?.increment()
            if (warnedHtfKeys.add(htfKey)) {
                logger.warn {
                    "HTF veto enabled but no state for $htfKey — passing ${signal.signal} through " +
                            "unvetoed. Expected only until the first $htfKey candle is processed; " +
                            "if it persists, the $htfKey candles are likely landing on another task " +
                            "(co-partitioning drift). Further occurrences logged at DEBUG."
                }
            } else {
                logger.debug { "HTF veto: no state for $htfKey, passing ${signal.signal} through" }
            }
            return signal
        }
        warnedHtfKeys.remove(htfKey)

        val vetoed = when (signal.signal) {
            "BUY" -> {
                val htfRsi = htfState.rsiValue
                !htfRsi.isNaN() && (htfRsi < veto.buyHtfRsiMin || htfRsi > veto.buyHtfRsiMax)
            }

            "SELL" -> {
                val htfStochK = htfState.stochK
                val htfRsi = htfState.rsiValue
                val stochVeto = !htfStochK.isNaN() && htfStochK > veto.sellHtfStochKMax
                val rsiVeto = !htfRsi.isNaN() && htfRsi > veto.sellHtfRsiMax
                logger.debug {
                    "HTF SELL veto check for $symbol: " +
                            "htf=${veto.higherInterval} stochK=${String.format("%.2f", htfStochK)} " +
                            "(threshold=${veto.sellHtfStochKMax}, veto=${stochVeto}), " +
                            "RSI=${String.format("%.2f", htfRsi)} " +
                            "(threshold=${veto.sellHtfRsiMax}, veto=${rsiVeto}), " +
                            "result=${stochVeto || rsiVeto}"
                }
                stochVeto || rsiVeto
            }

            else -> false
        }

        if (vetoed) {
            logger.info {
                "HTF veto: ${signal.signal} suppressed for $symbol " +
                        "(${veto.higherInterval} RSI=${String.format("%.1f", htfState.rsiValue)}, " +
                        "stochK=${String.format("%.1f", htfState.stochK)})"
            }
            return SignalResult()
        }
        return signal
    }

    /**
     * Checks if a previously vetoed signal can now be emitted.
     *
     * When a signal fires but gets vetoed by the HTF filter, the stochastic
     * crossover condition (a one-time event) has already been consumed. Rather
     * than losing the signal entirely, we defer it and re-check HTF conditions
     * on each subsequent bar until either:
     *   - the HTF veto clears → emit the deferred signal
     *   - the original setup window expires → discard it
     *   - a new signal fires from normal detection → replace it
     */
    private fun checkPendingVeto(
        state: IndicatorState,
        symbol: String,
        config: SignalConfig,
        candleCloseTime: Long
    ): SignalResult {
        val pendingSignal = state.pendingVetoSignal ?: return SignalResult()

        // Expire if past the original setup window
        if (state.pendingVetoExpiry >= 0 && state.barIndex > state.pendingVetoExpiry) {
            logger.debug { "Pending veto expired for $symbol: $pendingSignal at bar ${state.barIndex} (${Instant.ofEpochMilli(candleCloseTime)})" }
            clearPendingVeto(state)
            return SignalResult()
        }

        // Re-check HTF veto with current higher-TF state
        val pendingResult = SignalResult(pendingSignal, state.pendingVetoSignalType, state.pendingVetoSignalSource)
        val vetoCheck = applyHtfVeto(pendingResult, symbol, config)

        if (vetoCheck.signal != null) {
            // HTF condition cleared — emit the deferred signal
            when (vetoCheck.signal) {
                "BUY" -> state.lastBuyBar = state.barIndex
                "SELL" -> state.lastSellBar = state.barIndex
            }
            state.lastSignalBar = state.barIndex
            clearPendingVeto(state)
            logger.debug {
                "Pending veto cleared: emitting deferred ${vetoCheck.signal} " +
                        "(${vetoCheck.signalType}) for $symbol at bar ${state.barIndex} (${Instant.ofEpochMilli(candleCloseTime)})"
            }
            return vetoCheck
        }

        return SignalResult()
    }

    private fun clearPendingVeto(state: IndicatorState) {
        state.pendingVetoSignal = null
        state.pendingVetoSignalType = null
        state.pendingVetoSignalSource = null
        state.pendingVetoExpiry = -1
    }

    /**
     * Detects a signal for the current bar by combining:
     *  1. Pending veto re-check (deferred signals from previous bars)
     *  2. Fresh signal detection via divergence + momentum
     *  3. Higher-timeframe veto filter (may defer the signal for later)
     */
    private fun detectSignal(
        state: IndicatorState,
        candle: CandleInput,
        divergence: DivergenceResult,
        detectors: IntervalDetectors
    ): SignalResult {
        // First, check if a previously vetoed signal can now be emitted
        val pendingSignal = checkPendingVeto(state, candle.symbol, detectors.signalConfig, candle.closeTime)
        if (pendingSignal.signal != null) return pendingSignal

        // Save setup window expiry before detection — the detector clears it
        // when a signal fires, but we need it for the pending veto deadline.
        val savedSetupBuyExpiry = state.setupBuyExpiry
        val savedSetupSellExpiry = state.setupSellExpiry

        val rawSignal = detectors.signalDetector.detect(
            state = state,
            divergence = divergence,
            open = candle.open,
            close = candle.close,
            high = candle.high,
            low = candle.low
        )

        if (rawSignal.signal != null) {
            logger.debug {
                "Pre-veto signal: ${rawSignal.signal} (${rawSignal.signalType}) for " +
                        "${candle.symbol}:${candle.interval} at bar ${state.barIndex} (${Instant.ofEpochMilli(candle.closeTime)}), " +
                        "htfVeto.enabled=${detectors.signalConfig.htfVeto.enabled}"
            }
        }

        val vetoResult = applyHtfVeto(rawSignal, candle.symbol, detectors.signalConfig)

        // Signal was vetoed — defer it for re-checking on subsequent bars
        if (rawSignal.signal != null && vetoResult.signal == null) {
            deferVetoedSignal(state, rawSignal, candle, savedSetupBuyExpiry, savedSetupSellExpiry)
            return SignalResult()
        }

        // Clear any pending veto if a new signal fired normally
        if (vetoResult.signal != null) {
            clearPendingVeto(state)
        }
        return vetoResult
    }

    /**
     * Defers a vetoed signal for re-checking on subsequent bars.
     * The detector already consumed the setup window and set cooldown;
     * we keep those changes and rely on the pending mechanism to emit later
     * when HTF conditions improve.
     */
    private fun deferVetoedSignal(
        state: IndicatorState,
        rawSignal: SignalResult,
        candle: CandleInput,
        savedSetupBuyExpiry: Long,
        savedSetupSellExpiry: Long
    ) {
        state.pendingVetoSignal = rawSignal.signal
        state.pendingVetoSignalType = rawSignal.signalType
        state.pendingVetoSignalSource = rawSignal.signalSource
        state.pendingVetoExpiry = when (rawSignal.signal) {
            "BUY" -> savedSetupBuyExpiry
            "SELL" -> savedSetupSellExpiry
            else -> -1
        }
        logger.debug {
            "HTF veto deferred: ${rawSignal.signal} (${rawSignal.signalType}) for " +
                    "${candle.symbol}:${candle.interval}, pending until bar ${state.pendingVetoExpiry} " +
                    "(deferred at ${Instant.ofEpochMilli(candle.closeTime)})"
        }
    }

    /** Forwards signal to signals-sink when BUY/SELL detected, sink configured, and candle is recent. */
    private fun forwardSignal(signal: SignalResult, candle: CandleInput, record: Record<String, GenericRecord>) {
        if (signal.signal == null || signalsSinkName == null) return

        val signalAge = System.currentTimeMillis() - candle.closeTime
        if (signalAge > maxSignalAgeMs) {
            logger.debug {
                "Signal suppressed (age ${signalAge}ms > max ${maxSignalAgeMs}ms): " +
                        "${signal.signal} for ${candle.symbol}:${candle.interval}"
            }
            return
        }

        val signalRecord = SignalRecordBuilder.build(candle, signal)
        context.forward(Record(record.key(), signalRecord, record.timestamp()), signalsSinkName)
    }

    /** Logs a signal with SL/TP details when present. */
    private fun logSignal(signal: SignalResult, candle: CandleInput, state: IndicatorState) {
        if (signal.signal == null) return
        val source = signal.signalSource ?: "UNKNOWN"
        logger.info {
            buildString {
                append(
                    "[$source] Signal ${signal.signal} (${signal.signalType}) for ${candle.symbol}:${candle.interval} " +
                            "at bar ${state.barIndex} (${Instant.ofEpochMilli(candle.closeTime)}), close=${candle.close}, RSI=${String.format("%.2f", state.rsiValue)}"
                )
                if (signal.slStrategy != null && signal.slStrategy != "NONE") {
                    append(
                        ", SL=${signal.slStrategy} ${String.format("%.2f", signal.slPct)}% @ ${
                            String.format("%.2f", signal.slPrice)
                        }"
                    )
                }
                if (signal.tp1Price != null) {
                    append(
                        ", TP1=${String.format("%.2f", signal.tp1Price)} " +
                                "TP2=${String.format("%.2f", signal.tp2Price)} " +
                                "TP3=${String.format("%.2f", signal.tp3Price)}"
                    )
                }
            }
        }
    }

    /**
     * Computes stop-loss for an EMA Wave signal.
     *
     * Strategies:
     * - ATR_OFFSET: SL = EMA(34 Low) - atrMultiplier * ATR (BUY), EMA(34 High) + atrMultiplier * ATR (SELL)
     * - RECENT_SWING: Nearest swing low/high beyond ribbon (uses pivot candle buffer)
     * - RIBBON_OFFSET: SL = EMA(34 Low) - ribbonOffsetMultiplier * ribbon_width (BUY), opposite for SELL
     */
    private fun computeEmaWaveStopLoss(
        signal: SignalResult,
        entryPrice: Double,
        state: IndicatorState,
        config: EmaWaveConfig
    ): SignalResult {
        val slConfig = config.stopLoss
        val atr = state.atrValue
        val ribbonWidth = state.emaWave34High - state.emaWave34Low

        val slPrice: Double = when (slConfig.strategy) {
            "ATR_OFFSET" -> {
                if (atr.isNaN()) return signal.copy(slStrategy = "ATR_OFFSET")
                when (signal.signal) {
                    "BUY" -> state.emaWave34Low - slConfig.atrMultiplier * atr
                    "SELL" -> state.emaWave34High + slConfig.atrMultiplier * atr
                    else -> return signal
                }
            }

            "RECENT_SWING" -> {
                // Scan pivot candle buffer for nearest swing beyond ribbon
                val pivots = state.pivotCandleBuffer
                val lookback = slConfig.swingLookback
                val startIdx = (pivots.size - lookback).coerceAtLeast(0)
                val candidates = pivots.subList(startIdx, pivots.size)

                when (signal.signal) {
                    "BUY" -> {
                        // Find lowest low below ribbon
                        val swingLow = candidates
                            .filter { it.low < state.emaWave34Low }
                            .minByOrNull { it.low }
                            ?.low
                        swingLow ?: run {
                            // Fallback to ATR_OFFSET if no swing found
                            if (atr.isNaN()) return signal.copy(slStrategy = "RECENT_SWING")
                            state.emaWave34Low - slConfig.atrMultiplier * atr
                        }
                    }

                    "SELL" -> {
                        val swingHigh = candidates
                            .filter { it.high > state.emaWave34High }
                            .maxByOrNull { it.high }
                            ?.high
                        swingHigh ?: run {
                            if (atr.isNaN()) return signal.copy(slStrategy = "RECENT_SWING")
                            state.emaWave34High + slConfig.atrMultiplier * atr
                        }
                    }

                    else -> return signal
                }
            }

            "RIBBON_OFFSET" -> {
                when (signal.signal) {
                    "BUY" -> state.emaWave34Low - slConfig.ribbonOffsetMultiplier * ribbonWidth
                    "SELL" -> state.emaWave34High + slConfig.ribbonOffsetMultiplier * ribbonWidth
                    else -> return signal
                }
            }

            else -> return signal.copy(slStrategy = slConfig.strategy)
        }

        val slPct = abs(entryPrice - slPrice) / entryPrice * 100.0

        return signal.copy(
            slStrategy = slConfig.strategy,
            slPct = slPct,
            slPrice = slPrice
        )
    }

    /**
     * Manages EMA Wave position tracking and trailing stop-loss.
     *
     * Called on EVERY bar (not just signal bars). Handles:
     * 1. Opening new positions when entry signals fire
     * 2. Updating highest-high / lowest-low since entry
     * 3. Computing and updating trailing SL based on configured strategy
     * 4. Emitting EXIT signals when trailing SL is hit
     */
    private fun updateEmaWavePosition(
        emaWaveSignal: SignalResult,
        candle: CandleInput,
        state: IndicatorState,
        config: EmaWaveConfig
    ): SignalResult {
        val trailConfig = config.trailingSl

        // --- Handle new entry signal: open/update position ---
        if (emaWaveSignal.signal == "BUY" || emaWaveSignal.signal == "SELL") {
            state.emaWaveActivePosition = if (emaWaveSignal.signal == "BUY") "LONG" else "SHORT"
            state.emaWaveEntryPrice = candle.close
            state.emaWaveHighestHighSinceEntry = candle.high
            state.emaWaveLowestLowSinceEntry = candle.low
            state.emaWaveInitialSlPrice = emaWaveSignal.slPrice ?: Double.NaN
            state.emaWaveCurrentTrailSl = emaWaveSignal.slPrice ?: Double.NaN
            return emaWaveSignal // Return the original BUY/SELL signal
        }

        // --- No active position → nothing to trail ---
        if (state.emaWaveActivePosition == "NONE") return emaWaveSignal
        if (state.emaWaveEntryPrice.isNaN()) return emaWaveSignal

        // --- Update price extremes since entry ---
        if (!state.emaWaveHighestHighSinceEntry.isNaN()) {
            state.emaWaveHighestHighSinceEntry = maxOf(state.emaWaveHighestHighSinceEntry, candle.high)
        }
        if (!state.emaWaveLowestLowSinceEntry.isNaN()) {
            state.emaWaveLowestLowSinceEntry = minOf(state.emaWaveLowestLowSinceEntry, candle.low)
        }

        // --- Skip trailing SL computation if strategy is NONE ---
        if (trailConfig.strategy == "NONE") return emaWaveSignal

        // --- Compute candidate trailing SL ---
        val candidateSl = computeTrailingSl(state, config)
        if (!candidateSl.isNaN() && !state.emaWaveCurrentTrailSl.isNaN()) {
            // Only move SL in favorable direction (never widen the stop)
            when (state.emaWaveActivePosition) {
                "LONG" -> if (candidateSl > state.emaWaveCurrentTrailSl) {
                    state.emaWaveCurrentTrailSl = candidateSl
                }
                "SHORT" -> if (candidateSl < state.emaWaveCurrentTrailSl) {
                    state.emaWaveCurrentTrailSl = candidateSl
                }
            }
        } else if (!candidateSl.isNaN() && state.emaWaveCurrentTrailSl.isNaN()) {
            // Initialize trailing SL if not set yet
            state.emaWaveCurrentTrailSl = candidateSl
        }

        // --- Check if trailing SL is hit ---
        if (state.emaWaveCurrentTrailSl.isNaN()) return emaWaveSignal

        val slHit = when (state.emaWaveActivePosition) {
            "LONG" -> candle.low <= state.emaWaveCurrentTrailSl
            "SHORT" -> candle.high >= state.emaWaveCurrentTrailSl
            else -> false
        }

        if (slHit) {
            val exitSignal = if (state.emaWaveActivePosition == "LONG") "EXIT_LONG" else "EXIT_SHORT"
            val exitType = "TRAILING_SL_${trailConfig.strategy}"
            val exitSlPrice = state.emaWaveCurrentTrailSl

            // Reset position state
            resetEmaWavePosition(state)

            return SignalResult(
                signal = exitSignal,
                signalType = exitType,
                signalSource = "EMA_WAVE",
                slPrice = exitSlPrice
            )
        }

        return emaWaveSignal
    }

    /**
     * Computes the candidate trailing SL price based on the configured strategy.
     * Returns NaN if the strategy cannot compute a value (missing data).
     */
    private fun computeTrailingSl(state: IndicatorState, config: EmaWaveConfig): Double {
        val trailConfig = config.trailingSl
        val atr = state.atrValue

        return when (trailConfig.strategy) {
            "RIBBON_TRAIL" -> {
                if (atr.isNaN()) Double.NaN
                else when (state.emaWaveActivePosition) {
                    "LONG" -> state.emaWave34Low - trailConfig.ribbonAtrMultiplier * atr
                    "SHORT" -> state.emaWave34High + trailConfig.ribbonAtrMultiplier * atr
                    else -> Double.NaN
                }
            }

            "EMA21_TRAIL" -> {
                // Only activate trailing after reaching profit threshold
                val profitPct = when (state.emaWaveActivePosition) {
                    "LONG" -> (state.emaWaveHighestHighSinceEntry - state.emaWaveEntryPrice) /
                            state.emaWaveEntryPrice * 100.0
                    "SHORT" -> (state.emaWaveEntryPrice - state.emaWaveLowestLowSinceEntry) /
                            state.emaWaveEntryPrice * 100.0
                    else -> 0.0
                }
                if (profitPct >= trailConfig.ema21ProfitThreshold && !state.emaWave21.isNaN()) {
                    state.emaWave21
                } else {
                    Double.NaN // Keep initial SL until profit threshold reached
                }
            }

            "STEP_TRAILING" -> {
                // Move SL in R-multiple steps: at 1R profit → breakeven, at 2R → +1R, etc.
                if (state.emaWaveInitialSlPrice.isNaN()) return Double.NaN
                val r = abs(state.emaWaveEntryPrice - state.emaWaveInitialSlPrice)
                if (r < 0.001) return Double.NaN

                val profitInR = when (state.emaWaveActivePosition) {
                    "LONG" -> (state.emaWaveHighestHighSinceEntry - state.emaWaveEntryPrice) / r
                    "SHORT" -> (state.emaWaveEntryPrice - state.emaWaveLowestLowSinceEntry) / r
                    else -> 0.0
                }
                val steps = profitInR.toInt() // floor: 1R→1, 2R→2, etc.
                if (steps < 1) Double.NaN
                else when (state.emaWaveActivePosition) {
                    // At 1R profit: SL → entry (breakeven). At 2R: SL → entry + 1R, etc.
                    "LONG" -> state.emaWaveEntryPrice + (steps - 1) * r
                    "SHORT" -> state.emaWaveEntryPrice - (steps - 1) * r
                    else -> Double.NaN
                }
            }

            "CHANDELIER" -> {
                // Classic chandelier trailing: highest high - N×ATR (for longs)
                if (atr.isNaN()) Double.NaN
                else when (state.emaWaveActivePosition) {
                    "LONG" -> state.emaWaveHighestHighSinceEntry - trailConfig.chandelierAtrMultiplier * atr
                    "SHORT" -> state.emaWaveLowestLowSinceEntry + trailConfig.chandelierAtrMultiplier * atr
                    else -> Double.NaN
                }
            }

            else -> Double.NaN
        }
    }

    /**
     * Resets all EMA Wave position tracking state.
     */
    private fun resetEmaWavePosition(state: IndicatorState) {
        state.emaWaveActivePosition = "NONE"
        state.emaWaveEntryPrice = Double.NaN
        state.emaWaveHighestHighSinceEntry = Double.NaN
        state.emaWaveLowestLowSinceEntry = Double.NaN
        state.emaWaveCurrentTrailSl = Double.NaN
        state.emaWaveInitialSlPrice = Double.NaN
    }

    /**
     * Computes stop-loss parameters for a confirmed signal based on direction-specific config.
     *
     * Returns a new SignalResult with slStrategy, slPct, and slPrice populated.
     * For ATR-based strategies, if ATR is not yet available (warmup), falls back to NONE.
     */
    private fun computeStopLoss(
        signal: SignalResult,
        entryPrice: Double,
        atr: Double,
        config: SignalConfig
    ): SignalResult {
        val slConfig: DirectionalStopLossConfig = when (signal.signal) {
            "BUY" -> config.stopLoss.buy
            "SELL" -> config.stopLoss.sell
            else -> return signal
        }

        if (slConfig.strategy == "NONE") {
            return signal.copy(slStrategy = "NONE")
        }

        // For ATR-based strategies, check that ATR is available
        val needsAtr = slConfig.strategy in listOf("ATR", "TIME_DECAY")
        if (needsAtr && atr.isNaN()) {
            logger.debug { "ATR not available for SL computation, falling back to NONE" }
            return signal.copy(slStrategy = "NONE")
        }

        val slDistance: Double = when (slConfig.strategy) {
            "FIXED_PCT" -> entryPrice * slConfig.param / 100.0
            "ATR" -> slConfig.param * atr
            "TIME_DECAY" -> slConfig.param * atr  // initial (widest) SL at start multiplier
            else -> {
                logger.warn { "Unknown SL strategy: ${slConfig.strategy}, falling back to NONE" }
                return signal.copy(slStrategy = "NONE")
            }
        }

        val slPrice = when (signal.signal) {
            "BUY" -> entryPrice - slDistance
            "SELL" -> entryPrice + slDistance
            else -> return signal
        }

        val slPct = slDistance / entryPrice * 100.0

        return signal.copy(
            slStrategy = slConfig.strategy,
            slPct = slPct,
            slPrice = slPrice
        )
    }

    /**
     * Computes 3 take-profit target levels for a confirmed signal.
     *
     * Must be called AFTER computeStopLoss() because RR_RATIO strategy
     * uses the SL distance as its base. When SL is NONE, RR_RATIO falls
     * back to 1×ATR as the risk unit.
     */
    private fun computeTakeProfit(
        signal: SignalResult,
        entryPrice: Double,
        atr: Double,
        config: SignalConfig
    ): SignalResult {
        if (signal.signal == null) return signal

        val tpConfig = config.takeProfit
        val direction = signal.signal

        val tp1 = computeTpLevel(direction, entryPrice, atr, signal.slPrice, tpConfig.tp1)
        val tp2 = computeTpLevel(direction, entryPrice, atr, signal.slPrice, tpConfig.tp2)
        val tp3 = computeTpLevel(direction, entryPrice, atr, signal.slPrice, tpConfig.tp3)

        return signal.copy(tp1Price = tp1, tp2Price = tp2, tp3Price = tp3)
    }

    /**
     * Computes a single take-profit price level.
     *
     * For RR_RATIO: distance = SL_distance × param. Falls back to ATR × param if SL is NONE.
     * For ATR: distance = ATR × param.
     * For FIXED_PCT: distance = entryPrice × param / 100.
     * Direction: BUY targets are above entry, SELL targets are below.
     */
    private fun computeTpLevel(
        direction: String,
        entryPrice: Double,
        atr: Double,
        slPrice: Double?,
        levelConfig: TpLevelConfig
    ): Double? {
        val distance = when (levelConfig.strategy) {
            "NONE" -> return null
            "RR_RATIO" -> {
                val slDistance = if (slPrice != null) {
                    abs(entryPrice - slPrice)
                } else if (!atr.isNaN()) {
                    atr  // fallback: use 1× ATR as the risk unit when SL is NONE
                } else {
                    return null
                }
                slDistance * levelConfig.param
            }

            "ATR" -> {
                if (atr.isNaN()) return null
                atr * levelConfig.param
            }

            "FIXED_PCT" -> entryPrice * levelConfig.param / 100.0
            else -> {
                logger.warn { "Unknown TP strategy: ${levelConfig.strategy}" }
                return null
            }
        }

        return when (direction) {
            "BUY" -> entryPrice + distance
            "SELL" -> entryPrice - distance
            else -> null
        }
    }
}
