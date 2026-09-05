package com.stitch80.processing.state

import com.fasterxml.jackson.annotation.JsonIgnoreProperties

/**
 * Unified state for all indicators, stored per symbol-interval key.
 * Serialized to JSON in a Kafka Streams state store.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class IndicatorState(
    // Bar counter (monotonically increasing per symbol-interval)
    var barIndex: Long = 0,

    // RSI state
    var rsiAvgGain: Double = 0.0,
    var rsiAvgLoss: Double = 0.0,
    var rsiPrevClose: Double = Double.NaN,
    var rsiWarmupCount: Int = 0,
    var rsiValue: Double = Double.NaN,

    // EMA state
    var ema20: Double = Double.NaN,
    var ema50: Double = Double.NaN,
    var emaWarmupCount: Int = 0,
    var emaSumShort: Double = 0.0,  // sum for initial SMA seed
    var emaSumLong: Double = 0.0,

    // Stochastic state — bounded buffers for highs, lows, closes, kRaw values, and K values
    var stochHighs: MutableList<Double> = mutableListOf(),
    var stochLows: MutableList<Double> = mutableListOf(),
    var stochCloses: MutableList<Double> = mutableListOf(),
    var stochKRawBuffer: MutableList<Double> = mutableListOf(),  // for SMA smoothing of kRaw → K
    var stochKBuffer: MutableList<Double> = mutableListOf(),     // for SMA of K → D
    var stochK: Double = Double.NaN,
    var stochD: Double = Double.NaN,
    var stochPrevK: Double = Double.NaN,
    var stochPrevD: Double = Double.NaN,

    // AO state — bounded buffers for hl2 midpoints
    var aoHl2Buffer: MutableList<Double> = mutableListOf(),
    var aoValue: Double = Double.NaN,
    var aoPrevValue: Double = Double.NaN,

    // ATR state — rolling window of True Range values for SMA-based ATR
    var atrTrBuffer: MutableList<Double> = mutableListOf(),
    var atrValue: Double = Double.NaN,

    // Pivot tracking state
    // Buffer of recent candles for pivot detection (size = pivotLeft + pivotRight + 1)
    var pivotCandleBuffer: MutableList<CandleSnapshot> = mutableListOf(),
    var prevLowPrice: Double = Double.NaN,
    var prevLowRsi: Double = Double.NaN,
    var prevLowIdx: Long = -1,
    var lastLowPrice: Double = Double.NaN,
    var lastLowRsi: Double = Double.NaN,
    var lastLowIdx: Long = -1,
    var prevHighPrice: Double = Double.NaN,
    var prevHighRsi: Double = Double.NaN,
    var prevHighIdx: Long = -1,
    var lastHighPrice: Double = Double.NaN,
    var lastHighRsi: Double = Double.NaN,
    var lastHighIdx: Long = -1,

    // RSI buffer for pivot detection on RSI values
    var rsiBuffer: MutableList<Double> = mutableListOf(),

    // Signal state
    var setupBuyStart: Long = -1,
    var setupBuyExpiry: Long = -1,
    var aoSeenBuy: Boolean = false,
    var setupBuyTrigger: String = "",   // "DIVERGENCE", "HIDDEN_DIVERGENCE", or "MOMENTUM"
    var setupSellStart: Long = -1,
    var setupSellExpiry: Long = -1,
    var aoSeenSell: Boolean = false,
    var setupSellTrigger: String = "",  // "DIVERGENCE", "HIDDEN_DIVERGENCE", or "MOMENTUM"
    var lastBuyBar: Long = -1,
    var lastSellBar: Long = -1,
    var lastSignalBar: Long = -1,      // any signal (BUY or SELL) — for cross-direction cooldown

    // Pending HTF veto: when a signal fires but gets vetoed by the higher-timeframe
    // filter, we defer it here and re-check on each subsequent bar until the HTF
    // condition clears or the original setup window expires.
    var pendingVetoSignal: String? = null,       // "BUY" or "SELL"
    var pendingVetoSignalType: String? = null,   // "DIVERGENCE", "HIDDEN_DIVERGENCE", "MOMENTUM"
    var pendingVetoSignalSource: String? = null, // "DIVERGENCE_MOMENTUM" or "EMA_WAVE"
    var pendingVetoExpiry: Long = -1,            // barIndex at which the deferred signal expires

    // Momentum rebound tracking — rolling min/max of RSI over lookback
    var rsiReboundBuffer: MutableList<Double> = mutableListOf(),

    // Previous candle data for confirmation filters
    var prevOpen: Double = Double.NaN,
    var prevClose: Double = Double.NaN,
    var prevHigh: Double = Double.NaN,
    var prevLow: Double = Double.NaN,
    var prevRsi: Double = Double.NaN,
    var prevPrevRsi: Double = Double.NaN,

    // === EMA Wave indicator values ===
    var emaWave34High: Double = Double.NaN,
    var emaWave34Close: Double = Double.NaN,
    var emaWave34Low: Double = Double.NaN,
    var emaWave8: Double = Double.NaN,
    var emaWave21: Double = Double.NaN,

    // EMA Wave warmup counters (separate from existing EMA warmup)
    var emaWaveWarmupCount: Int = 0,
    var emaWaveSum34High: Double = 0.0,
    var emaWaveSum34Close: Double = 0.0,
    var emaWaveSum34Low: Double = 0.0,
    var emaWaveSum8: Double = 0.0,
    var emaWaveSum21: Double = 0.0,

    // === EMA Wave trend tracking ===
    var emaWaveBarsAboveRibbon: Int = 0,         // consecutive closes above EMA(34 High)
    var emaWaveBarsBelowRibbon: Int = 0,         // consecutive closes below EMA(34 Low)
    var emaWaveTrend: String = "NONE",            // "BULLISH", "BEARISH", "NONE"

    // === EMA 8/21 crossover state ===
    var emaWavePrevEma8: Double = Double.NaN,
    var emaWavePrevEma21: Double = Double.NaN,
    var emaWaveCrossoverBar: Long = -1,           // barIndex when crossover occurred
    var emaWaveCrossoverDirection: String = "NONE", // "BULLISH", "BEARISH", "NONE"
    var emaWaveBarsSinceCrossover: Int = 0,

    // === Pullback detection state ===
    var emaWaveInPullback: Boolean = false,
    var emaWavePullbackBar: Long = -1,

    // === Volume tracking (for volume SMA) ===
    var emaWaveVolumeBuffer: MutableList<Double> = mutableListOf(),

    // === ADX calculation state ===
    // ADX: smoothed +DM, -DM, TR → +DI, -DI → DX → ADX (Wilder's smoothing)
    var adxPrevHigh: Double = Double.NaN,
    var adxPrevLow: Double = Double.NaN,
    var adxPlusDmSmoothed: Double = Double.NaN,
    var adxMinusDmSmoothed: Double = Double.NaN,
    var adxTrSmoothed: Double = Double.NaN,
    var adxDxBuffer: MutableList<Double> = mutableListOf(),
    var adxValue: Double = Double.NaN,
    var adxWarmupCount: Int = 0,

    // === ATR SMA buffer for ATR regime filter ===
    var emaWaveAtrSmaBuffer: MutableList<Double> = mutableListOf(),

    // === EMA Wave ribbon history (for slope check) ===
    var emaWaveRibbon34HighHistory: MutableList<Double> = mutableListOf(),

    // === EMA Wave signal state ===
    var emaWaveLastBuyBar: Long = -1,
    var emaWaveLastSellBar: Long = -1,
    var emaWaveLastSignalBar: Long = -1,

    // === Inside bar tracking (for inside bar breakout entry) ===
    var emaWavePrevInsideBar: Boolean = false,

    // === Position tracking for pyramiding ===
    var emaWaveActivePosition: String = "NONE",   // "LONG", "SHORT", "NONE"
    var emaWavePositionCount: Int = 0,
    var emaWaveEntryPrice: Double = Double.NaN,

    // === Swing pivot tracking for the RECENT_SWING stop-loss (F11 fix) ===
    // Owned by EMA Wave, maintained by EmaWaveSwingPivotDetector — independent of
    // Divergence+Momentum's PivotDetector/pivotCandleBuffer above.
    // Rolling raw-candle window, sized (2 * swingConfirmBars + 1), used only to confirm pivots.
    var emaWaveSwingCandleWindow: MutableList<EmaWaveSwingCandle> = mutableListOf(),
    // Confirmed swing lows/highs, oldest first, capped at a small multiple of swing-lookback.
    var emaWaveConfirmedSwingLows: MutableList<EmaWaveSwingPivot> = mutableListOf(),
    var emaWaveConfirmedSwingHighs: MutableList<EmaWaveSwingPivot> = mutableListOf(),

    // === Trailing SL state ===
    var emaWaveHighestHighSinceEntry: Double = Double.NaN,
    var emaWaveLowestLowSinceEntry: Double = Double.NaN,
    var emaWaveCurrentTrailSl: Double = Double.NaN,
    var emaWavePrevSwingSl: Double = Double.NaN,
    var emaWaveInitialSlPrice: Double = Double.NaN,    // Initial SL for R-multiple calculations

    // === Exit signal state ===
    var emaWaveBarsInsideRibbon: Int = 0,          // consecutive candles with close inside ribbon

    // === Buffered candle for close detection ===
    // Hyperliquid sends isClosed=false on every update; the processing core
    // buffers the latest update and processes it when a new openTime arrives
    // (meaning the previous candle is now closed).
    var bufferedCandleOpenTime: Long = -1,
    var bufferedCandleCloseTime: Long = -1,
    var bufferedCandleOpen: Double = Double.NaN,
    var bufferedCandleHigh: Double = Double.NaN,
    var bufferedCandleLow: Double = Double.NaN,
    var bufferedCandleClose: Double = Double.NaN,
    var bufferedCandleBaseVolume: String = "0",
    var bufferedCandleQuoteVolume: String = "0",
    var bufferedCandleNumberOfTrades: Long = 0,
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CandleSnapshot(
    val barIndex: Long = 0,
    val high: Double = 0.0,
    val low: Double = 0.0,
    val close: Double = 0.0,
    val rsi: Double = Double.NaN
)

/** Raw candle kept in [IndicatorState.emaWaveSwingCandleWindow] while a pivot awaits confirmation. */
@JsonIgnoreProperties(ignoreUnknown = true)
data class EmaWaveSwingCandle(
    val openTime: Long = 0,
    val high: Double = 0.0,
    val low: Double = 0.0
)

/** A confirmed EMA Wave swing pivot (low or high), as stored in [IndicatorState.emaWaveConfirmedSwingLows] / [IndicatorState.emaWaveConfirmedSwingHighs]. */
@JsonIgnoreProperties(ignoreUnknown = true)
data class EmaWaveSwingPivot(
    val openTime: Long = 0,
    val price: Double = 0.0
)
