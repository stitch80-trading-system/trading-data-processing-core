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
    var setupSellStart: Long = -1,
    var setupSellExpiry: Long = -1,
    var aoSeenSell: Boolean = false,
    var lastBuyBar: Long = -1,
    var lastSellBar: Long = -1,

    // Momentum rebound tracking — rolling min/max of RSI over lookback
    var rsiReboundBuffer: MutableList<Double> = mutableListOf(),

    // Previous candle data for confirmation filters
    var prevOpen: Double = Double.NaN,
    var prevClose: Double = Double.NaN,
    var prevHigh: Double = Double.NaN,
    var prevLow: Double = Double.NaN,
    var prevRsi: Double = Double.NaN,
    var prevPrevRsi: Double = Double.NaN
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CandleSnapshot(
    val barIndex: Long = 0,
    val high: Double = 0.0,
    val low: Double = 0.0,
    val close: Double = 0.0,
    val rsi: Double = Double.NaN
)
