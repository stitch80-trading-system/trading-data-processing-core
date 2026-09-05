package com.stitch80.processing.signal

data class SignalResult(
    val signal: String? = null,        // "BUY", "SELL", or null
    val signalType: String? = null,    // "DIVERGENCE", "MOMENTUM", "HIDDEN_DIVERGENCE", "REVERSAL_CANDLE", etc.
    val signalSource: String? = null,  // "DIVERGENCE_MOMENTUM" or "EMA_WAVE"
    val slStrategy: String? = null,    // "NONE", "FIXED_PCT", "ATR", "TIME_DECAY", "ATR_OFFSET", etc.
    val slPct: Double? = null,         // Stop-loss distance as percentage
    val slPrice: Double? = null,       // Initial stop-loss price level
    val tp1Price: Double? = null,      // Take-profit level 1 (conservative)
    val tp2Price: Double? = null,      // Take-profit level 2 (standard)
    val tp3Price: Double? = null,      // Take-profit level 3 (extended)
    // EMA Wave only: what each of the three initial-SL strategies would place, computed
    // independently on every signal bar (regardless of which strategy is actually configured —
    // see EmaWaveStopLossCalculator) so a backtest can compare them without three engine runs.
    // Null when that strategy cannot produce a price for this bar.
    val ewSlAtrPrice: Double? = null,    // What ATR_OFFSET would place
    val ewSlAtrPct: Double? = null,
    val ewSlSwingPrice: Double? = null,  // What RECENT_SWING would place (post-F11-fix)
    val ewSlSwingPct: Double? = null,
    val ewSlRibbonPrice: Double? = null, // What RIBBON_OFFSET would place
    val ewSlRibbonPct: Double? = null
)
