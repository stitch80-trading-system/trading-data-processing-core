package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveStopLossConfig
import com.stitch80.processing.state.EmaWaveSwingPivot
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test

/**
 * Each EMA Wave SL strategy is a pure function of (signal, entryPrice, state, config). The old
 * `computeEmaWaveStopLoss` early-returned the whole function when one strategy's inputs were
 * unavailable (e.g. NaN ATR), which silently suppressed the other two. These tests pin the fix:
 * every strategy is independently null-or-priced, and one being unavailable never affects another.
 */
class EmaWaveStopLossCalculatorTest {

    private val config = EmaWaveStopLossConfig(
        strategy = "ATR_OFFSET",
        atrMultiplier = 1.0,
        swingLookback = 10,
        swingConfirmBars = 2,
        ribbonOffsetMultiplier = 1.0
    )

    @Test
    fun `atrOffset is null when ATR has not warmed up`() {
        val state = IndicatorState(emaWave34High = 110.0, emaWave34Low = 90.0, atrValue = Double.NaN)

        assertThat(EmaWaveStopLossCalculator.atrOffset("BUY", 100.0, state, config)).isNull()
        assertThat(EmaWaveStopLossCalculator.atrOffset("SELL", 100.0, state, config)).isNull()
    }

    @Test
    fun `atrOffset places BUY below EMA34Low and SELL above EMA34High by atrMultiplier times ATR`() {
        val state = IndicatorState(emaWave34High = 110.0, emaWave34Low = 90.0, atrValue = 2.0)
        val cfg = config.copy(atrMultiplier = 1.5)

        assertThat(EmaWaveStopLossCalculator.atrOffset("BUY", 100.0, state, cfg))
            .isCloseTo(90.0 - 1.5 * 2.0, within(1e-9))
        assertThat(EmaWaveStopLossCalculator.atrOffset("SELL", 100.0, state, cfg))
            .isCloseTo(110.0 + 1.5 * 2.0, within(1e-9))
    }

    @Test
    fun `ribbonOffset does not depend on ATR - still produces a price when ATR is NaN`() {
        val state = IndicatorState(emaWave34High = 110.0, emaWave34Low = 90.0, atrValue = Double.NaN)
        val cfg = config.copy(ribbonOffsetMultiplier = 0.5)

        val ribbonWidth = 110.0 - 90.0
        assertThat(EmaWaveStopLossCalculator.ribbonOffset("BUY", 100.0, state, cfg))
            .isCloseTo(90.0 - 0.5 * ribbonWidth, within(1e-9))
        assertThat(EmaWaveStopLossCalculator.ribbonOffset("SELL", 100.0, state, cfg))
            .isCloseTo(110.0 + 0.5 * ribbonWidth, within(1e-9))
    }

    @Test
    fun `all three strategies are computed independently on the same bar - an unavailable ATR does not suppress the others`() {
        val state = IndicatorState(
            emaWave34High = 110.0,
            emaWave34Low = 90.0,
            atrValue = Double.NaN, // ATR not warmed up
            emaWaveConfirmedSwingLows = mutableListOf() // and no confirmed swing pivot either
        )

        val atrPrice = EmaWaveStopLossCalculator.atrOffset("BUY", 100.0, state, config)
        val swingPrice = EmaWaveStopLossCalculator.recentSwing("BUY", 100.0, state, config)
        val ribbonPrice = EmaWaveStopLossCalculator.ribbonOffset("BUY", 100.0, state, config)

        assertThat(atrPrice).describedAs("ATR_OFFSET: no ATR yet").isNull()
        assertThat(swingPrice).describedAs("RECENT_SWING: no confirmed pivot AND its ATR fallback is also unavailable").isNull()
        assertThat(ribbonPrice).describedAs("RIBBON_OFFSET: needs neither ATR nor a confirmed pivot").isNotNull()
    }

    @Test
    fun `recentSwing falls back to atrOffset when no confirmed pivot lies beyond the ribbon`() {
        val state = IndicatorState(
            emaWave34High = 110.0,
            emaWave34Low = 90.0,
            atrValue = 2.0,
            // Confirmed, but inside the ribbon (95 is not < 90) — does not qualify as "beyond".
            emaWaveConfirmedSwingLows = mutableListOf(EmaWaveSwingPivot(openTime = 1, price = 95.0))
        )

        val expectedFallback = EmaWaveStopLossCalculator.atrOffset("BUY", 100.0, state, config)
        assertThat(expectedFallback).isNotNull()
        assertThat(EmaWaveStopLossCalculator.recentSwing("BUY", 100.0, state, config))
            .isEqualTo(expectedFallback)
    }

    @Test
    fun `recentSwing picks the most extreme confirmed pivot beyond the ribbon among the lookback window`() {
        val state = IndicatorState(
            emaWave34High = 110.0,
            emaWave34Low = 90.0,
            atrValue = 2.0,
            emaWaveConfirmedSwingLows = mutableListOf(
                EmaWaveSwingPivot(openTime = 1, price = 85.0), // beyond ribbon
                EmaWaveSwingPivot(openTime = 2, price = 70.0), // beyond ribbon, deepest
                EmaWaveSwingPivot(openTime = 3, price = 95.0)  // inside ribbon, excluded
            )
        )

        assertThat(EmaWaveStopLossCalculator.recentSwing("BUY", 100.0, state, config)).isEqualTo(70.0)
    }

    @Test
    fun `recentSwing only considers the last swingLookback confirmed pivots`() {
        val state = IndicatorState(
            emaWave34High = 110.0,
            emaWave34Low = 90.0,
            atrValue = 2.0,
            emaWaveConfirmedSwingLows = mutableListOf(
                EmaWaveSwingPivot(openTime = 1, price = 10.0), // far outside the lookback window
                EmaWaveSwingPivot(openTime = 2, price = 80.0)  // within the lookback window
            )
        )
        val cfg = config.copy(swingLookback = 1)

        assertThat(EmaWaveStopLossCalculator.recentSwing("BUY", 100.0, state, cfg))
            .describedAs("only the last 1 confirmed pivot (80.0) is considered; the older 10.0 is out of the lookback")
            .isEqualTo(80.0)
    }
}
