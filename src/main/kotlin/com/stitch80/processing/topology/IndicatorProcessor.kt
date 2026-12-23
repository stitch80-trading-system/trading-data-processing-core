package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.ConfigResolver
import com.stitch80.processing.config.EmaWaveConfig
import com.stitch80.processing.config.HoconConfigResolver
import com.stitch80.processing.indicator.*
import com.stitch80.processing.metrics.ProcessingMetrics
import com.stitch80.processing.metrics.SkipReason
import com.stitch80.processing.serialization.CandleInput
import com.stitch80.processing.serialization.KlineMapper
import com.stitch80.processing.signal.EmaWaveSignalDetector
import com.stitch80.processing.signal.SignalResult
import com.stitch80.processing.state.EmaWaveSwingCandle
import com.stitch80.processing.state.IndicatorState
import java.time.Clock
import java.time.Instant
import java.util.concurrent.TimeUnit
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
 * 3. Computes indicators (ATR, ADX, EMA Wave ribbon/crossover)
 * 4. Generates EMA Wave trading signals
 * 5. Forwards enriched records downstream
 */
class IndicatorProcessor(
    private val appConfig: AppConfig,
    private val stateStoreName: String = STATE_STORE_NAME,
    private val enrichedSinkName: String = ENRICHED_SINK_NAME,
    private val signalsSinkName: String? = SIGNALS_SINK_NAME,
    private val maxSignalAgeMs: Long = Long.MAX_VALUE,
    private val resetOnWarmup: Boolean = false,
    /**
     * Where EMA Wave config comes from. Defaulted to the pre-Phase-4 [HoconConfigResolver] over
     * this SAME [appConfig] -- which still supplies [atrCalc] and [appConfig.indicators]
     * regardless of which resolver is active -- so every existing caller (including the golden-
     * file test) constructs this processor and exercises the identical resolution path.
     */
    private val configResolver: ConfigResolver = HoconConfigResolver(appConfig),
    private val metrics: ProcessingMetrics? = null,
    /** Wall-clock time, against which candle open times are checked. */
    private val clock: Clock = Clock.systemUTC()
) : Processor<String, GenericRecord, String, GenericRecord> {

    private lateinit var context: ProcessorContext<String, GenericRecord>
    private lateinit var stateStore: KeyValueStore<String, IndicatorState>

    // Calculators (stateless — configuration only, shared across all intervals)
    private val atrCalc = AtrCalculator(appConfig.indicators.atr)

    /**
     * Per-interval signal detectors. Each interval may have its own EmaWaveConfig
     * (via HOCON or registry overrides), so we lazily create detector instances per interval.
     * Internal (not private) so [detectorsForTest] can expose it to tests in this module.
     */
    internal data class IntervalDetectors(
        val emaWaveConfig: EmaWaveConfig,
        val emaWaveCalc: EmaWaveCalculator,
        val emaWaveDetector: EmaWaveSignalDetector,
        val emaWaveSwingPivotDetector: EmaWaveSwingPivotDetector,
        val adxCalc: AdxCalculator?
    )

    private val detectorsByKey = mutableMapOf<String, IntervalDetectors>()

    /**
     * The [configResolver] generation [detectorsByKey] was last built against. `computeIfAbsent`
     * alone would never notice a registry record changing an ALREADY-cached (symbol, interval)
     * -- this is what "hot reload without a restart" actually has to overcome. -1L is never a
     * real generation (both resolvers start theirs at 0L), so the first bar always sees a
     * mismatch and "clears" -- harmlessly, since the map is still empty at that point.
     */
    private var detectorsGeneration = -1L

    private val staleWarnings = WarningThrottle()
    private val gapWarnings = WarningThrottle()
    private val invalidTimeWarnings = WarningThrottle()

    /** Lets one warning through per interval and counts the occurrences it stands for. */
    private class WarningThrottle {
        private var lastAtMs = 0L
        private var pending = 0L

        /** Records one occurrence. Returns how many to report now, or null to stay quiet. */
        fun record(): Long? {
            pending++
            val now = System.currentTimeMillis()
            if (now - lastAtMs < WARNING_INTERVAL_MS) return null
            lastAtMs = now
            return pending.also { pending = 0 }
        }
    }

    private fun detectorsFor(symbol: String, interval: String): IntervalDetectors {
        val currentGeneration = configResolver.generation()
        if (currentGeneration != detectorsGeneration) {
            // A registry record changed since these were built -- discard every cached bundle
            // (not just this key's) so the next lookup for any key rebuilds against current
            // config. Must NOT run when the generation is unchanged: rebuilding every bar would
            // discard warm indicator state, a correctness bug that looks like a performance one.
            detectorsByKey.clear()
            detectorsGeneration = currentGeneration
        }

        return detectorsByKey.computeIfAbsent("$symbol:$interval") {
            val ewCfg = configResolver.emaWaveConfigFor(symbol, interval)
            IntervalDetectors(
                emaWaveConfig = ewCfg,
                emaWaveCalc = EmaWaveCalculator(ewCfg.ribbon),
                emaWaveDetector = EmaWaveSignalDetector(ewCfg),
                emaWaveSwingPivotDetector = EmaWaveSwingPivotDetector(ewCfg.stopLoss),
                adxCalc = if (ewCfg.enabled && ewCfg.regimeFilter.mode == "ADX")
                    AdxCalculator(ewCfg.regimeFilter.adxPeriod) else null
            )
        }
    }

    /** Test-only window into the memoised detector cache -- see [IntervalDetectors]. */
    internal fun detectorsForTest(symbol: String, interval: String): IntervalDetectors =
        detectorsFor(symbol, interval)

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

        private const val WARNING_INTERVAL_MS = 60_000L
    }

    override fun init(context: ProcessorContext<String, GenericRecord>) {
        this.context = context
        this.stateStore = context.getStateStore(stateStoreName)
        logger.info { "IndicatorProcessor initialized (store=$stateStoreName, signals=${signalsSinkName != null}, resetOnWarmup=$resetOnWarmup)" }
    }

    /**
     * Backtest mode: clears the series when [record] is the first candle of a warmup replay, so
     * the replay rebuilds it from scratch.
     *
     * The real-time branch keeps accumulated state. Its warmup candles are ordinary candles there:
     * those already processed are dropped as stale, and any the series missed are caught up.
     */
    private fun resetIfRequested(record: Record<String, GenericRecord>, stateKey: String) {
        if (!resetOnWarmup || record.headers().lastHeader(WARMUP_HEADER) == null) return
        if (record.headers().lastHeader(RESET_STATE_HEADER) == null) return

        stateStore.delete(stateKey)
        detectorsByKey.remove(stateKey)
        logger.info { "Warmup reset: clearing state for $stateKey" }
    }

    /**
     * Open time of the last candle processed as closed, or -1 if unknown. State saved without it
     * still holds the time in the swing pivot window, unless EMA Wave was disabled.
     */
    private fun lastClosedOpenTime(state: IndicatorState): Long =
        if (state.lastClosedOpenTime != -1L) state.lastClosedOpenTime
        else state.emaWaveSwingCandleWindow.maxOfOrNull { it.openTime } ?: -1L

    /**
     * Counts a candle record dropped because it is a repeat or arrived out of order. A producer
     * replays already processed warmup candles on every restart, so those do not warn.
     */
    private fun dropStale(candle: CandleInput, stateKey: String, record: Record<String, GenericRecord>) {
        metrics?.skipped(SkipReason.STALE)?.increment()
        logger.debug { "Dropping stale candle for $stateKey, openTime=${candle.openTime}, isClosed=${candle.isClosed}" }
        if (record.headers().lastHeader(WARMUP_HEADER) != null) return

        val dropped = staleWarnings.record() ?: return
        logger.warn {
            "Dropped $dropped repeated or out-of-order candle record(s) since the last warning, " +
                "latest for $stateKey at openTime=${candle.openTime}"
        }
    }

    /** Reports candles missing between the last processed one and [candle]. Changes nothing else. */
    private fun observeGap(candle: CandleInput, stateKey: String, lastClosed: Long) {
        val intervalMs = intervalMillis(candle.interval) ?: return
        if (lastClosed == -1L || candle.openTime - lastClosed <= intervalMs) return

        metrics?.candleGaps?.increment()
        val gaps = gapWarnings.record() ?: return
        logger.warn {
            "Candles missing for $stateKey between openTime=$lastClosed and openTime=${candle.openTime} " +
                "($gaps gap(s) since the last warning)"
        }
    }

    /** Length of a fixed-length interval such as "5m" or "4h", or null if it cannot be determined. */
    private fun intervalMillis(interval: String): Long? {
        val unitMs = when (interval.lastOrNull()) {
            'm' -> 60_000L
            'h' -> 3_600_000L
            'd' -> 86_400_000L
            'w' -> 604_800_000L
            else -> return null // months vary in length
        }
        return interval.dropLast(1).toLongOrNull()?.takeIf { it > 0 }?.times(unitMs)
    }

    /** The latest open time a candle can plausibly have now. */
    private fun latestOpenTime(): Long = clock.millis() + appConfig.kafka.maxFutureSkewMs

    /**
     * A series only moves forward in time, so one record dated far ahead would make every real
     * candle after it look stale. Such records, and ones with no usable times, are rejected.
     */
    private fun hasPlausibleTimes(candle: CandleInput): Boolean =
        candle.openTime > 0 && candle.closeTime > candle.openTime && candle.openTime <= latestOpenTime()

    private fun dropInvalidTime(candle: CandleInput, stateKey: String) {
        metrics?.skipped(SkipReason.INVALID_TIME)?.increment()
        logger.debug { "Dropping $stateKey candle, openTime=${candle.openTime}, closeTime=${candle.closeTime}" }

        val dropped = invalidTimeWarnings.record() ?: return
        logger.warn {
            "Dropped $dropped candle record(s) with implausible times since the last warning, latest for " +
                "$stateKey with openTime=${candle.openTime}, closeTime=${candle.closeTime}"
        }
    }

    /**
     * Loads a series' state, repairing positions in time that lie far in the future: left in
     * place, they would block the series until its state was deleted. The margin is the wide
     * `state-repair-skew-ms`, not the one for incoming records, because a host clock that runs
     * behind makes recent, correct state look ahead, and discarding that would replay history.
     */
    private fun loadState(stateKey: String): IndicatorState? {
        val state = stateStore[stateKey] ?: return null
        val latest = clock.millis() + appConfig.kafka.stateRepairSkewMs
        val lastClosed = lastClosedOpenTime(state)
        val buffered = state.bufferedCandleOpenTime
        if (lastClosed <= latest && buffered <= latest) return state

        logger.warn {
            "Ignoring stored times far in the future for $stateKey: last processed openTime=$lastClosed, " +
                "buffered openTime=$buffered"
        }
        if (lastClosed > latest) {
            state.lastClosedOpenTime = -1
            state.emaWaveSwingCandleWindow.removeAll { it.openTime > latest }
        }
        if (buffered > latest) state.bufferedCandleOpenTime = -1
        // Saved at once: the record being processed may not write the state.
        stateStore.put(stateKey, state)
        return state
    }

    override fun process(record: Record<String, GenericRecord>) {
        val candle: CandleInput
        try {
            candle = KlineMapper.fromGenericRecord(record.value())
        } catch (e: Exception) {
            logger.error(e) { "Failed to parse candle record: ${record.value()}" }
            metrics?.skipped(SkipReason.UNPARSEABLE)?.increment()
            return
        }

        val stateKey = "${candle.symbol}:${candle.interval}"

        // Before either path, so that a rejected record touches neither the state nor the buffer.
        if (!hasPlausibleTimes(candle)) {
            // A warmup reset is a property of the replay, not of this candle: losing it would make
            // every following candle of the replay stale.
            resetIfRequested(record, stateKey)
            dropInvalidTime(candle, stateKey)
            return
        }

        // === REGISTRY MEMBERSHIP (Phase 4) ===
        // Checked here, before either path below, so an unregistered symbol never even enters
        // the buffered-candle state store. isKnown() is called UNCONDITIONALLY -- not only when
        // enforcement is on -- because RegistryConfigResolver.isKnown counts every unknown
        // (symbol, interval) it sees regardless of enforcement (see its own KDoc); short-
        // circuiting this call behind `appConfig.registry.enforceMembership &&` would silently
        // stop the count too, not just the drop. The DROP decision belongs HERE, not inside
        // isKnown -- isKnown is a pure membership answer (see ConfigResolver.isKnown's KDoc);
        // this processor already holds appConfig, so no new plumbing is needed to gate on it
        // directly. HoconConfigResolver.isKnown is always true and touches no counter, so this
        // whole check is a no-op with the registry disabled.
        val isKnownMember = configResolver.isKnown(candle.symbol, candle.interval)
        if (appConfig.registry.enforceMembership && !isKnownMember) {
            logger.debug { "Dropping candle for unregistered $stateKey (registry membership enforced)" }
            metrics?.skipped(SkipReason.UNREGISTERED)?.increment()
            return
        }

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
        // Before the state is loaded: this method writes the loaded object back, which would
        // otherwise restore everything the reset cleared.
        resetIfRequested(record, stateKey)
        val state = loadState(stateKey) ?: IndicatorState()

        // An update for a candle already processed, or older than the buffered one, must neither
        // replace the buffer nor count as the close of it.
        val olderThanBuffer = state.bufferedCandleOpenTime != -1L && candle.openTime < state.bufferedCandleOpenTime
        if (olderThanBuffer || candle.openTime <= lastClosedOpenTime(state)) {
            dropStale(candle, stateKey, record)
            return
        }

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
                // The buffered candle's own label, NOT the incoming candle's. These are
                // the same today only because no two producers publish the same
                // symbol:interval, which is a naming coincidence rather than a guarantee.
                dataSource = state.bufferedCandleDataSource,
            )
            // Process the now-closed candle through the full indicator pipeline
            // The incoming record is stamped with the next candle's time, so restamp it.
            // State saved by an earlier version can buffer a close time that would now be rejected.
            val closedAt = closedCandle.closeTime.takeIf { it > closedCandle.openTime } ?: record.timestamp()
            processClosedCandle(closedCandle, stateKey, record.withTimestamp(closedAt), existingState = state)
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
        state.bufferedCandleDataSource = candle.dataSource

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
        resetIfRequested(record, stateKey)

        val startedAt = System.nanoTime()

        // Load or create state
        val state = existingState ?: loadState(stateKey) ?: IndicatorState()

        // Each candle is processed once and in order.
        val lastClosed = lastClosedOpenTime(state)
        if (lastClosed != -1L && candle.openTime <= lastClosed) {
            dropStale(candle, stateKey, record)
            return
        }
        observeGap(candle, stateKey, lastClosed)
        state.lastClosedOpenTime = candle.openTime
        // A closed candle supersedes a buffered partial of itself or of an earlier one.
        if (state.bufferedCandleOpenTime != -1L && candle.openTime >= state.bufferedCandleOpenTime) {
            state.bufferedCandleOpenTime = -1
        }

        state.barIndex++

        // === COMPUTE INDICATORS ===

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

        // === EMA WAVE SWING PIVOT TRACKING (F11 fix) ===
        if (detectors.emaWaveConfig.enabled) {
            detectors.emaWaveSwingPivotDetector.detect(
                EmaWaveSwingCandle(openTime = candle.openTime, high = candle.high, low = candle.low),
                state
            )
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
        // A reversal bar can yield two signals: the old position's exit, then the new entry.
        val signals = updateEmaWavePosition(emaWaveSignal, candle, state, detectors.emaWaveConfig)

        // === UPDATE PREVIOUS CANDLE STATE (for next iteration's confirmation filters) ===
        state.prevOpen = candle.open
        state.prevClose = candle.close
        state.prevHigh = candle.high
        state.prevLow = candle.low

        // === PERSIST STATE ===
        stateStore.put(stateKey, state)

        // === BUILD ENRICHED OUTPUT ===
        // One enriched record per candle, plus a preceding one for an exit on a reversal bar.
        for (signal in signals) {
            val enriched = EnrichedRecordBuilder.build(candle, state, signal)

            // Forward enriched record to the configured enriched sink (all candles)
            context.forward(Record(record.key(), enriched, record.timestamp()), enrichedSinkName)

            // Forward EMA Wave signal to signals-sink (only when forward-signals is enabled)
            if (detectors.emaWaveConfig.forwardSignals) {
                forwardSignal(signal, candle, record)
            }

            logSignal(signal, candle, state)
            recordSignal(signal)
        }

        metrics?.candlesProcessed?.increment()
        metrics?.processingTime?.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
    }

    private fun recordSignal(signal: SignalResult) {
        val meters = metrics ?: return
        if (signal.signal == null) return
        meters.signalsGenerated.increment()
        when (signal.signal) {
            "BUY" -> meters.buySignals.increment()
            "SELL" -> meters.sellSignals.increment()
        }
    }

    /** Forwards signal to signals-sink when BUY/SELL detected, sink configured, and candle is recent. */
    private fun forwardSignal(signal: SignalResult, candle: CandleInput, record: Record<String, GenericRecord>) {
        if (signal.signal == null || signalsSinkName == null) return

        val signalAge = clock.millis() - candle.closeTime
        // A close time ahead of the clock is not a recent candle, so the age limit must not pass it.
        val closesAhead = maxSignalAgeMs != Long.MAX_VALUE && signalAge < -appConfig.kafka.maxFutureSkewMs
        if (signalAge > maxSignalAgeMs || closesAhead) {
            logger.debug {
                "Signal suppressed (age ${signalAge}ms, max ${maxSignalAgeMs}ms): " +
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
                            "at bar ${state.barIndex} (${Instant.ofEpochMilli(candle.closeTime)}), close=${candle.close}"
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
     * All three strategies are computed independently via [EmaWaveStopLossCalculator] on every
     * signal bar — regardless of which one is actually configured — so a coming multi-strategy
     * backtest can compare ATR_OFFSET vs RECENT_SWING vs RIBBON_OFFSET across the whole universe
     * from a single engine run (see `ewSlAtrPrice`/`ewSlSwingPrice`/`ewSlRibbonPrice`).
     * `slStrategy`/`slPct`/`slPrice` keep their original meaning — whatever the CONFIGURED
     * strategy produced (or null when unavailable) — which is what live trading and the
     * golden-file regression test read.
     *
     * Strategies:
     * - ATR_OFFSET: SL = EMA(34 Low) - atrMultiplier * ATR (BUY), EMA(34 High) + atrMultiplier * ATR (SELL)
     * - RECENT_SWING: nearest CONFIRMED swing low/high beyond ribbon (F11 fix — see [EmaWaveSwingPivotDetector])
     * - RIBBON_OFFSET: SL = EMA(34 Low) - ribbonOffsetMultiplier * ribbon_width (BUY), opposite for SELL
     */
    private fun computeEmaWaveStopLoss(
        signal: SignalResult,
        entryPrice: Double,
        state: IndicatorState,
        config: EmaWaveConfig
    ): SignalResult {
        val slConfig = config.stopLoss
        val direction = signal.signal

        val atrPrice = EmaWaveStopLossCalculator.atrOffset(direction, entryPrice, state, slConfig)
        val swingPrice = EmaWaveStopLossCalculator.recentSwing(direction, entryPrice, state, slConfig)
        val ribbonPrice = EmaWaveStopLossCalculator.ribbonOffset(direction, entryPrice, state, slConfig)

        val configuredPrice = when (slConfig.strategy) {
            "ATR_OFFSET" -> atrPrice
            "RECENT_SWING" -> swingPrice
            "RIBBON_OFFSET" -> ribbonPrice
            else -> null
        }

        return signal.copy(
            slStrategy = slConfig.strategy,
            slPct = emaWaveSlPct(entryPrice, configuredPrice),
            slPrice = configuredPrice,
            ewSlAtrPrice = atrPrice,
            ewSlAtrPct = emaWaveSlPct(entryPrice, atrPrice),
            ewSlSwingPrice = swingPrice,
            ewSlSwingPct = emaWaveSlPct(entryPrice, swingPrice),
            ewSlRibbonPrice = ribbonPrice,
            ewSlRibbonPct = emaWaveSlPct(entryPrice, ribbonPrice)
        )
    }

    /** Stop-loss distance as a percentage of entry price, or null when there is no price. */
    private fun emaWaveSlPct(entryPrice: Double, slPrice: Double?): Double? =
        slPrice?.let { abs(entryPrice - it) / entryPrice * 100.0 }

    /**
     * Manages EMA Wave position tracking. Called on EVERY bar (not just signal bars).
     *
     * An entry signal first evaluates the open position on this bar like any other, whatever
     * its direction, and only then replaces it. An opposite signal closes a surviving position.
     *
     * @return the signals to emit for this bar, in order: normally just one, which may carry no
     *   signal at all; an exit followed by the entry when the bar both closes and opens a position
     */
    private fun updateEmaWavePosition(
        emaWaveSignal: SignalResult,
        candle: CandleInput,
        state: IndicatorState,
        config: EmaWaveConfig
    ): List<SignalResult> {
        val entrySide = when (emaWaveSignal.signal) {
            "BUY" -> "LONG"
            "SELL" -> "SHORT"
            else -> return listOf(trailEmaWavePosition(candle, state, config) ?: emaWaveSignal)
        }

        var exit = trailEmaWavePosition(candle, state, config)
        // Exits are only emitted while a trailing stop is configured.
        val reversed = state.emaWaveActivePosition != "NONE" && state.emaWaveActivePosition != entrySide
        if (exit == null && reversed && config.trailingSl.strategy != "NONE") {
            exit = SignalResult(
                signal = "EXIT_${state.emaWaveActivePosition}",
                signalType = "REVERSAL",
                signalSource = "EMA_WAVE"
            )
        }

        // --- Open the new position (replaces every field of the previous one) ---
        state.emaWaveActivePosition = entrySide
        state.emaWaveEntryPrice = candle.close
        // Entry is at the close: the rest of this bar's range happened before the position existed.
        state.emaWaveHighestHighSinceEntry = candle.close
        state.emaWaveLowestLowSinceEntry = candle.close
        state.emaWaveInitialSlPrice = emaWaveSignal.slPrice ?: Double.NaN
        state.emaWaveCurrentTrailSl = emaWaveSignal.slPrice ?: Double.NaN

        return listOfNotNull(exit, emaWaveSignal)
    }

    /**
     * Evaluates the open position against one bar, in this order:
     * 1. Exit if the stop carried over from the previous bar is hit
     * 2. Otherwise update highest-high / lowest-low since entry
     * 3. Compute the trailing SL for the next bar based on the configured strategy
     *
     * @return the exit signal, or null if the position survived or there is none
     */
    private fun trailEmaWavePosition(
        candle: CandleInput,
        state: IndicatorState,
        config: EmaWaveConfig
    ): SignalResult? {
        val trailConfig = config.trailingSl

        // --- No active position → nothing to trail ---
        if (state.emaWaveActivePosition == "NONE") return null
        if (state.emaWaveEntryPrice.isNaN()) return null

        // --- Test this bar against the stop carried over from the previous bar ---
        // The stop must not be moved first: that would use this bar's high/low to place a stop
        // which the same bar is then tested against (intrabar look-ahead).
        if (trailConfig.strategy != "NONE" && !state.emaWaveCurrentTrailSl.isNaN()) {
            val slHit = when (state.emaWaveActivePosition) {
                "LONG" -> candle.low <= state.emaWaveCurrentTrailSl
                "SHORT" -> candle.high >= state.emaWaveCurrentTrailSl
                else -> false
            }

            if (slHit) {
                val exitSignal = if (state.emaWaveActivePosition == "LONG") "EXIT_LONG" else "EXIT_SHORT"
                val exitType = "TRAILING_SL_${trailConfig.strategy}"
                // A bar that opens beyond the stop fills at the open, the first price available.
                val stop = state.emaWaveCurrentTrailSl
                val fillPrice = if (state.emaWaveActivePosition == "LONG") minOf(candle.open, stop)
                else maxOf(candle.open, stop)

                // Reset position state
                resetEmaWavePosition(state)

                return SignalResult(
                    signal = exitSignal,
                    signalType = exitType,
                    signalSource = "EMA_WAVE",
                    slPrice = fillPrice
                )
            }
        }

        // --- The position survived: update price extremes since entry ---
        if (!state.emaWaveHighestHighSinceEntry.isNaN()) {
            state.emaWaveHighestHighSinceEntry = maxOf(state.emaWaveHighestHighSinceEntry, candle.high)
        }
        if (!state.emaWaveLowestLowSinceEntry.isNaN()) {
            state.emaWaveLowestLowSinceEntry = minOf(state.emaWaveLowestLowSinceEntry, candle.low)
        }

        // --- Skip trailing SL computation if strategy is NONE ---
        if (trailConfig.strategy == "NONE") return null

        // --- Compute the trailing SL for the NEXT bar ---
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

        return null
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
}
