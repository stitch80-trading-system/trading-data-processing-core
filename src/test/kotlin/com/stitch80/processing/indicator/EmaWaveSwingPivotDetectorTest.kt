package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveStopLossConfig
import com.stitch80.processing.state.EmaWaveSwingCandle
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * F11: RECENT_SWING used to scan D+M's `pivotCandleBuffer` — the last few RAW candles, never
 * confirmed as actual pivots. These tests pin the fix: [EmaWaveSwingPivotDetector] only ever
 * records a swing low/high once `swingConfirmBars` bars have closed on BOTH sides of it, and the
 * confirmed-pivot lists it builds cannot grow without bound.
 */
class EmaWaveSwingPivotDetectorTest {

    private fun stopLossConfig(swingLookback: Int = 10, swingConfirmBars: Int = 2) = EmaWaveStopLossConfig(
        strategy = "RECENT_SWING",
        atrMultiplier = 1.0,
        swingLookback = swingLookback,
        swingConfirmBars = swingConfirmBars,
        ribbonOffsetMultiplier = 1.0
    )

    @Test
    fun `F11 regression guard - RECENT_SWING uses the confirmed swing low, not a deeper unconfirmed low among the most recent bars`() {
        val config = stopLossConfig(swingLookback = 10, swingConfirmBars = 2)
        val detector = EmaWaveSwingPivotDetector(config)
        val state = IndicatorState(emaWave34High = 80.0, emaWave34Low = 60.0)

        // Lows fed in order: 70, 65, 50, 68, 66, 64, 40
        //                             ^-- confirmed once bar idx=4 (low=66) closes: the 2 bars
        //                                 before (70, 65) and 2 bars after (68, 66) are all
        //                                 strictly higher than 50.
        //                                                             ^-- deepest low of all, but
        //                                                                 it is the LAST bar fed:
        //                                                                 zero bars have closed
        //                                                                 after it, so it can
        //                                                                 never be confirmed yet,
        //                                                                 no matter how extreme.
        val lows = listOf(70.0, 65.0, 50.0, 68.0, 66.0, 64.0, 40.0)
        lows.forEachIndexed { i, low ->
            detector.detect(EmaWaveSwingCandle(openTime = i.toLong(), high = low + 20.0, low = low), state)
        }

        assertThat(state.emaWaveConfirmedSwingLows.map { it.price })
            .describedAs("only the confirmed swing low (50.0) may appear; the deeper 40.0 is not yet confirmed")
            .containsExactly(50.0)

        val stopPrice = EmaWaveStopLossCalculator.recentSwing(
            signal = "BUY",
            entryPrice = 75.0,
            state = state,
            config = config
        )

        assertThat(stopPrice)
            .describedAs("RECENT_SWING must place the stop at the confirmed swing low (50.0), not the unconfirmed recent low (40.0)")
            .isEqualTo(50.0)
    }

    @Test
    fun `mirror case for SELL - a confirmed swing high is used, not a higher unconfirmed recent high`() {
        val config = stopLossConfig(swingLookback = 10, swingConfirmBars = 2)
        val detector = EmaWaveSwingPivotDetector(config)
        val state = IndicatorState(emaWave34High = 140.0, emaWave34Low = 120.0)

        // Highs fed in order: 130, 135, 150, 132, 134, 136, 160
        //                                 ^-- confirmed once idx=4 (high=134) closes.
        //                                                                 ^-- highest high of
        //                                                                     all, but it is the
        //                                                                     LAST bar fed and so
        //                                                                     cannot be confirmed
        //                                                                     yet.
        val highs = listOf(130.0, 135.0, 150.0, 132.0, 134.0, 136.0, 160.0)
        highs.forEachIndexed { i, high ->
            detector.detect(EmaWaveSwingCandle(openTime = i.toLong(), high = high, low = high - 20.0), state)
        }

        assertThat(state.emaWaveConfirmedSwingHighs.map { it.price })
            .describedAs("only the confirmed swing high (150.0) may appear; the higher 160.0 is not yet confirmed")
            .containsExactly(150.0)

        val stopPrice = EmaWaveStopLossCalculator.recentSwing(
            signal = "SELL",
            entryPrice = 125.0,
            state = state,
            config = config
        )

        assertThat(stopPrice)
            .describedAs("RECENT_SWING must place the stop at the confirmed swing high (150.0), not the unconfirmed recent high (160.0)")
            .isEqualTo(150.0)
    }

    @Test
    fun `a pivot with a tying neighbor on either side is never confirmed - confirmation requires STRICTLY lower-not-equal lows`() {
        val config = stopLossConfig(swingLookback = 10, swingConfirmBars = 1)
        val detector = EmaWaveSwingPivotDetector(config)
        val state = IndicatorState()

        // Center bar (idx=1, low=50) ties with its right neighbor (idx=2, low=50) — not strictly
        // lower than every other bar in the window, so it must not be confirmed.
        val lows = listOf(60.0, 50.0, 50.0, 60.0)
        lows.forEachIndexed { i, low ->
            detector.detect(EmaWaveSwingCandle(openTime = i.toLong(), high = low + 10.0, low = low), state)
        }

        assertThat(state.emaWaveConfirmedSwingLows).isEmpty()
    }

    @Test
    fun `confirmed pivot lists stay bounded over a long series and stop growing once the cap is reached`() {
        val config = stopLossConfig(swingLookback = 5, swingConfirmBars = 1)
        val detector = EmaWaveSwingPivotDetector(config)
        val state = IndicatorState()

        feedZigzag(detector, state, fromIndex = 0, count = 100)
        val lowsAfter100 = state.emaWaveConfirmedSwingLows.size
        val highsAfter100 = state.emaWaveConfirmedSwingHighs.size

        // Unbounded, this zigzag would confirm a new low or high on almost every bar (~49 of
        // each by bar 100) — the cap must keep both lists far below that.
        assertThat(lowsAfter100)
            .describedAs("confirmed-low list must be capped, not grow to ~49")
            .isLessThan(30)
        assertThat(highsAfter100)
            .describedAs("confirmed-high list must be capped, not grow to ~49")
            .isLessThan(30)

        feedZigzag(detector, state, fromIndex = 100, count = 100)

        assertThat(state.emaWaveConfirmedSwingLows.size)
            .describedAs("list must not keep growing once the cap is reached")
            .isEqualTo(lowsAfter100)
        assertThat(state.emaWaveConfirmedSwingHighs.size)
            .describedAs("list must not keep growing once the cap is reached")
            .isEqualTo(highsAfter100)
    }

    /** Alternating low/high zigzag: with swingConfirmBars=1, every bar becomes a confirmed low or high once its 3-bar window closes. */
    private fun feedZigzag(detector: EmaWaveSwingPivotDetector, state: IndicatorState, fromIndex: Int, count: Int) {
        for (i in fromIndex until fromIndex + count) {
            val low = if (i % 2 == 0) 90.0 else 100.0
            detector.detect(EmaWaveSwingCandle(openTime = i.toLong(), high = low + 10.0, low = low), state)
        }
    }
}
