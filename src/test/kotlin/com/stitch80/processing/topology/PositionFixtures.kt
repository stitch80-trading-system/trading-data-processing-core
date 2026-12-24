package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.state.IndicatorState

/** The production config with the given trailing-stop strategy. */
internal fun trailingConfig(strategy: String): AppConfig {
    val base = AppConfig.load()
    return base.copy(
        emaWave = base.emaWave.copy(trailingSl = base.emaWave.trailingSl.copy(strategy = strategy))
    )
}

/** A long position entered at 100 with its stop at 95, in a warmed-up series with no signal due. */
internal fun longPositionState() = IndicatorState(
    barIndex = 100,
    atrTrBuffer = MutableList(14) { 1.0 },
    atrValue = 1.0,
    prevClose = 108.0,
    emaWaveWarmupCount = 100,
    emaWave34High = 110.0,
    emaWave34Close = 106.0,
    emaWave34Low = 104.0,
    emaWave8 = 106.0,
    emaWave21 = 104.0,
    emaWaveActivePosition = "LONG",
    emaWaveEntryPrice = 100.0,
    emaWaveHighestHighSinceEntry = 100.0,
    emaWaveLowestLowSinceEntry = 100.0,
    emaWaveInitialSlPrice = 95.0,
    emaWaveCurrentTrailSl = 95.0
)

/** [longPositionState] mirrored around 100. */
internal fun shortPositionState() = longPositionState().copy(
    atrTrBuffer = MutableList(14) { 1.0 },
    prevClose = 92.0,
    emaWave34High = 96.0,
    emaWave34Close = 94.0,
    emaWave34Low = 90.0,
    emaWave8 = 94.0,
    emaWave21 = 96.0,
    emaWaveActivePosition = "SHORT",
    emaWaveInitialSlPrice = 105.0,
    emaWaveCurrentTrailSl = 105.0
)
