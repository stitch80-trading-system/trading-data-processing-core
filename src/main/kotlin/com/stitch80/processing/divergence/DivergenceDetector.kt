package com.stitch80.processing.divergence

import com.stitch80.processing.config.SignalConfig
import com.stitch80.processing.state.IndicatorState
import kotlin.math.abs

/**
 * Detects regular and hidden divergences between price and RSI.
 *
 * Regular bullish divergence:  price makes lower low, RSI makes higher low
 * Regular bearish divergence:  price makes higher high, RSI makes lower high
 * Hidden bullish divergence:   price makes higher low, RSI makes lower low (trend continuation)
 * Hidden bearish divergence:   price makes lower high, RSI makes higher high (trend continuation)
 */
data class DivergenceResult(
    val bullishDivergence: Boolean = false,
    val bearishDivergence: Boolean = false,
    val hiddenBullishDivergence: Boolean = false,
    val hiddenBearishDivergence: Boolean = false
)

class DivergenceDetector(private val config: SignalConfig) {

    private val divConfig = config.divergence

    fun detect(state: IndicatorState): DivergenceResult {
        // Check if we have two pivot lows to compare
        val haveLow2 = !state.prevLowPrice.isNaN() &&
                state.lastLowIdx >= 0 &&
                state.lastLowIdx > state.prevLowIdx

        val haveHigh2 = !state.prevHighPrice.isNaN() &&
                state.lastHighIdx >= 0 &&
                state.lastHighIdx > state.prevHighIdx

        // Distance checks
        val lowDistOk = haveLow2 &&
                (state.lastLowIdx - state.prevLowIdx <= divConfig.maxPivotDistance)

        val highDistOk = haveHigh2 &&
                (state.lastHighIdx - state.prevHighIdx <= divConfig.maxPivotDistance)

        // Price and RSI differences for lows
        val priceDownPct = if (lowDistOk) {
            abs(state.lastLowPrice - state.prevLowPrice) / state.prevLowPrice * 100
        } else 0.0

        val rsiUpDiff = if (lowDistOk) {
            state.lastLowRsi - state.prevLowRsi
        } else 0.0

        // Price and RSI differences for highs
        val priceUpPct = if (highDistOk) {
            abs(state.lastHighPrice - state.prevHighPrice) / state.prevHighPrice * 100
        } else 0.0

        val rsiDownDiff = if (highDistOk) {
            state.prevHighRsi - state.lastHighRsi
        } else 0.0

        // Regular bullish divergence: price lower low, RSI higher low
        val bullDiv = lowDistOk &&
                state.lastLowPrice < state.prevLowPrice &&
                state.lastLowRsi > state.prevLowRsi &&
                priceDownPct >= divConfig.minPriceDiffPct &&
                rsiUpDiff >= divConfig.minRsiDiffPoints &&
                state.lastLowRsi <= config.momentum.buyRsiMax

        // Regular bearish divergence: price higher high, RSI lower high
        val bearDiv = highDistOk &&
                state.lastHighPrice > state.prevHighPrice &&
                state.lastHighRsi < state.prevHighRsi &&
                priceUpPct >= divConfig.minPriceDiffPct &&
                rsiDownDiff >= divConfig.minRsiDiffPoints &&
                state.lastHighRsi >= config.momentum.sellRsiMin

        // Hidden bullish divergence: price higher low, RSI lower low (trend continuation)
        val hiddenBullDiv = lowDistOk &&
                state.lastLowPrice > state.prevLowPrice &&
                state.lastLowRsi < state.prevLowRsi &&
                priceDownPct >= divConfig.minPriceDiffPct &&
                abs(rsiUpDiff) >= divConfig.minRsiDiffPoints

        // Hidden bearish divergence: price lower high, RSI higher high (trend continuation)
        val hiddenBearDiv = highDistOk &&
                state.lastHighPrice < state.prevHighPrice &&
                state.lastHighRsi > state.prevHighRsi &&
                priceUpPct >= divConfig.minPriceDiffPct &&
                abs(rsiDownDiff) >= divConfig.minRsiDiffPoints

        return DivergenceResult(
            bullishDivergence = bullDiv,
            bearishDivergence = bearDiv,
            hiddenBullishDivergence = hiddenBullDiv,
            hiddenBearishDivergence = hiddenBearDiv
        )
    }
}
