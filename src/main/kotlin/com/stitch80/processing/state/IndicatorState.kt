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

    // ATR state — rolling window of True Range values for SMA-based ATR
    var atrTrBuffer: MutableList<Double> = mutableListOf(),
    var atrValue: Double = Double.NaN,

    // Previous candle data for confirmation filters
    var prevOpen: Double = Double.NaN,
    var prevClose: Double = Double.NaN,
    var prevHigh: Double = Double.NaN,
    var prevLow: Double = Double.NaN,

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
    // The periods the EMAs above were built with (0 = not recorded), and the warmup count at which
    // each started warming up. A start other than 0 means the EMA was re-seeded.
    var emaWaveRibbonPeriod: Int = 0,
    var emaWaveFastPeriod: Int = 0,
    var emaWaveSlowPeriod: Int = 0,
    var emaWaveRibbonSeedStart: Int = 0,
    var emaWaveFastSeedStart: Int = 0,
    var emaWaveSlowSeedStart: Int = 0,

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
    // Owned by EMA Wave, maintained by EmaWaveSwingPivotDetector.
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

    // Open time of the last candle processed as closed; -1 if none was recorded.
    var lastClosedOpenTime: Long = -1,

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
    // The buffered candle's OWN provenance label, not the label of whichever update
    // happens to close it. Defaults to "unknown" so an unlabelled buffer can never be
    // promoted to "venue" — see 005-add-data-source.sql for why that direction matters.
    var bufferedCandleDataSource: String = "unknown",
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
