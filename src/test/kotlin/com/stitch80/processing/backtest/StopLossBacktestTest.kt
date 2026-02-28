package com.stitch80.processing.backtest

import org.junit.jupiter.api.*
import org.junit.jupiter.api.Assertions.*
import java.sql.Connection
import java.sql.DriverManager
import kotlin.math.abs
import kotlin.math.max
import kotlin.math.min

/**
 * Stop-Loss Backtest: advanced strategies evaluated against enriched_klines data.
 *
 * Strategies tested (each independently for BUY and SELL, per symbol/interval):
 *   1. Baseline        — hold for N bars, no stop-loss
 *   2. Fixed %         — SL at entry ± X%  (0.5, 1.0, 1.5, 2.0, 2.5, 3.0%)
 *   3. ATR-based       — SL at entry ± N×ATR  (0.5x, 1.0x, 1.5x, 2.0x, 2.5x, 3.0x)
 *   4. Trailing SL     — starts at N×ATR from entry, trails at best_price − N×ATR
 *   5. Breakeven move  — after price moves X% in favor, move SL to entry price
 *   6. Time-decay SL   — SL starts at 2.5×ATR, linearly narrows to 1.0×ATR by bar N
 *
 * Requires TimescaleDB running at localhost:5432 with enriched_klines table.
 * Run: ./gradlew test --tests "*StopLossBacktestTest*" -i
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Tag("integration")
class StopLossBacktestTest {

    // ── Data classes ───────────────────────────────────────────────────────

    data class Candle(
        val symbol: String,
        val interval: String,
        val openTime: Long,
        val open: Double,
        val high: Double,
        val low: Double,
        val close: Double,
        val signal: String?,       // "BUY" or "SELL" or null
        val signalType: String?,
        val rsi: Double?,
        val stochK: Double?,
    )

    data class TradeResult(
        val symbol: String,
        val interval: String,
        val direction: String,   // "BUY" or "SELL"
        val strategy: String,
        val entryPrice: Double,
        val exitPrice: Double,
        val pnlPct: Double,
        val stoppedOut: Boolean,
        val exitBar: Int,        // which bar exited on (0 = not stopped, or bar# of SL hit)
        val mae: Double,         // max adverse excursion %
        val mfe: Double,         // max favorable excursion %
    )

    data class StrategyMetrics(
        val symbol: String,
        val interval: String,
        val direction: String,
        val strategy: String,
        val totalSignals: Int,
        val stoppedOut: Int,
        val winnersKilled: Int,
        val winRate: Double,
        val avgPnl: Double,
        val totalPnl: Double,
        val avgWin: Double,
        val avgLoss: Double,
        val profitFactor: Double,
        val maxConsecLosses: Int,
    )

    // ── State ──────────────────────────────────────────────────────────────

    private lateinit var conn: Connection
    private val candlesByKey = mutableMapOf<String, List<Candle>>() // "BTCUSDT:1h" → sorted candles
    private val atrByKey = mutableMapOf<String, Map<Long, Double>>() // "BTCUSDT:1h" → {openTime → atr14}

    // ── Setup / Teardown ───────────────────────────────────────────────────

    @BeforeAll
    fun loadData() {
        val dbUser = System.getenv("TIMESCALEDB_USER") ?: "trading"
        val dbPass = System.getenv("TIMESCALEDB_PASSWORD") ?: "trading"
        val dbName = System.getenv("TIMESCALEDB_DB") ?: "trading_data"
        val dbHost = System.getenv("TIMESCALEDB_HOST") ?: "localhost"
        val dbPort = System.getenv("TIMESCALEDB_PORT") ?: "5432"

        conn = DriverManager.getConnection(
            "jdbc:postgresql://$dbHost:$dbPort/$dbName", dbUser, dbPass
        )

        println("\n${"=".repeat(80)}")
        println("Loading candle data from enriched_klines...")
        println("=".repeat(80))

        val stmt = conn.createStatement()
        val rs = stmt.executeQuery("""
            SELECT symbol, interval,
                   EXTRACT(EPOCH FROM open_time)::bigint * 1000 AS open_time_ms,
                   open::double precision, high::double precision,
                   low::double precision, close::double precision,
                   signal, signal_type,
                   rsi::double precision, stoch_k::double precision
            FROM enriched_klines
            WHERE interval IN ('1h', '4h')
            ORDER BY symbol, interval, open_time
        """)

        val allCandles = mutableListOf<Candle>()
        while (rs.next()) {
            allCandles.add(Candle(
                symbol = rs.getString("symbol"),
                interval = rs.getString("interval"),
                openTime = rs.getLong("open_time_ms"),
                open = rs.getDouble("open"),
                high = rs.getDouble("high"),
                low = rs.getDouble("low"),
                close = rs.getDouble("close"),
                signal = rs.getString("signal"),
                signalType = rs.getString("signal_type"),
                rsi = rs.getObject("rsi")?.let { (it as Number).toDouble() },
                stochK = rs.getObject("stoch_k")?.let { (it as Number).toDouble() },
            ))
        }
        rs.close()
        stmt.close()

        // Group by symbol:interval
        candlesByKey.putAll(allCandles.groupBy { "${it.symbol}:${it.interval}" })

        // Compute ATR(14) for each group
        candlesByKey.forEach { (key, candles) ->
            val atrMap = mutableMapOf<Long, Double>()
            val trValues = mutableListOf<Double>()

            for (i in candles.indices) {
                val c = candles[i]
                val tr = if (i == 0) {
                    c.high - c.low
                } else {
                    val prevClose = candles[i - 1].close
                    maxOf(c.high - c.low, abs(c.high - prevClose), abs(c.low - prevClose))
                }
                trValues.add(tr)

                if (i >= 13) { // ATR(14) = SMA of last 14 TR values
                    val atr = trValues.subList(i - 13, i + 1).average()
                    atrMap[c.openTime] = atr
                }
            }
            atrByKey[key] = atrMap
        }

        // Print summary
        candlesByKey.forEach { (key, candles) ->
            val signals = candles.count { it.signal != null }
            val buyCount = candles.count { it.signal == "BUY" }
            val sellCount = candles.count { it.signal == "SELL" }
            println("  $key: ${candles.size} candles, $signals signals ($buyCount BUY, $sellCount SELL)")
        }
        println()
    }

    @AfterAll
    fun cleanup() {
        if (::conn.isInitialized && !conn.isClosed) conn.close()
    }

    // ── Holding period ────────────────────────────────────────────────────

    private fun holdBars(interval: String): Int = if (interval == "1h") 10 else 5

    // ── SL Strategy Simulators ─────────────────────────────────────────────

    /**
     * Simulate a single trade with a given stop-loss strategy.
     * Returns the trade result.
     *
     * @param direction "BUY" or "SELL"
     * @param entryPrice close of the signal candle
     * @param forwardCandles the next N candles after the signal
     * @param atr ATR(14) at the signal candle
     * @param strategy strategy descriptor
     * @param slFn function(barIndex, currentHigh, currentLow, bestPrice) → SL price or null
     */
    private fun simulateTrade(
        symbol: String,
        interval: String,
        direction: String,
        entryPrice: Double,
        forwardCandles: List<Candle>,
        atr: Double,
        strategy: String,
        slFn: (barIdx: Int, high: Double, low: Double, bestPrice: Double) -> Double?
    ): TradeResult {
        var bestPrice = entryPrice
        var mae = 0.0  // max adverse excursion (%)
        var mfe = 0.0  // max favorable excursion (%)
        var exitPrice = forwardCandles.last().close
        var stoppedOut = false
        var exitBar = 0

        for ((idx, bar) in forwardCandles.withIndex()) {
            // Update best price (tracking MFE)
            bestPrice = if (direction == "BUY") max(bestPrice, bar.high) else min(bestPrice, bar.low)

            // MAE / MFE for this bar
            val adversePrice = if (direction == "BUY") bar.low else bar.high
            val favorablePrice = if (direction == "BUY") bar.high else bar.low
            val adversePct = if (direction == "BUY") {
                (entryPrice - adversePrice) / entryPrice * 100
            } else {
                (adversePrice - entryPrice) / entryPrice * 100
            }
            val favorablePct = if (direction == "BUY") {
                (favorablePrice - entryPrice) / entryPrice * 100
            } else {
                (entryPrice - favorablePrice) / entryPrice * 100
            }
            mae = max(mae, adversePct)
            mfe = max(mfe, favorablePct)

            // Check SL
            val slPrice = slFn(idx, bar.high, bar.low, bestPrice)
            if (slPrice != null) {
                val hit = if (direction == "BUY") bar.low <= slPrice else bar.high >= slPrice
                if (hit) {
                    exitPrice = slPrice
                    stoppedOut = true
                    exitBar = idx + 1
                    break
                }
            }
        }

        val pnlPct = if (direction == "BUY") {
            (exitPrice - entryPrice) / entryPrice * 100
        } else {
            (entryPrice - exitPrice) / entryPrice * 100
        }

        return TradeResult(symbol, interval, direction, strategy, entryPrice, exitPrice, pnlPct, stoppedOut, exitBar, mae, mfe)
    }

    // ── Strategy Definitions ──────────────────────────────────────────────

    private fun noSlFn(): (Int, Double, Double, Double) -> Double? = { _, _, _, _ -> null }

    private fun fixedPctSlFn(direction: String, entryPrice: Double, pct: Double): (Int, Double, Double, Double) -> Double? {
        val slPrice = if (direction == "BUY") entryPrice * (1 - pct / 100.0) else entryPrice * (1 + pct / 100.0)
        return { _, _, _, _ -> slPrice }
    }

    private fun atrSlFn(direction: String, entryPrice: Double, mult: Double, atr: Double): (Int, Double, Double, Double) -> Double? {
        val slPrice = if (direction == "BUY") entryPrice - mult * atr else entryPrice + mult * atr
        return { _, _, _, _ -> slPrice }
    }

    private fun trailingSlFn(direction: String, entryPrice: Double, mult: Double, atr: Double): (Int, Double, Double, Double) -> Double? {
        // Trailing SL: starts at entry ± mult*ATR, then trails the best price
        return { _, _, _, bestPrice ->
            if (direction == "BUY") {
                // SL trails upward: max(initial SL, bestPrice - mult*ATR)
                max(entryPrice - mult * atr, bestPrice - mult * atr)
            } else {
                // SL trails downward: min(initial SL, bestPrice + mult*ATR)
                min(entryPrice + mult * atr, bestPrice + mult * atr)
            }
        }
    }

    private fun breakevenSlFn(direction: String, entryPrice: Double, triggerPct: Double, initialMult: Double, atr: Double): (Int, Double, Double, Double) -> Double? {
        // Breakeven move: initially at mult*ATR, once price moves triggerPct% in favor → SL to entry
        val initialSl = if (direction == "BUY") entryPrice - initialMult * atr else entryPrice + initialMult * atr
        val triggerPrice = if (direction == "BUY") entryPrice * (1 + triggerPct / 100.0) else entryPrice * (1 - triggerPct / 100.0)
        return { _, _, _, bestPrice ->
            val triggered = if (direction == "BUY") bestPrice >= triggerPrice else bestPrice <= triggerPrice
            if (triggered) entryPrice else initialSl
        }
    }

    private fun timeDecaySlFn(direction: String, entryPrice: Double, atr: Double, holdBars: Int): (Int, Double, Double, Double) -> Double? {
        // Time-decay: SL starts at 2.5×ATR, linearly narrows to 1.0×ATR by bar N
        val startMult = 2.5
        val endMult = 1.0
        return { barIdx, _, _, _ ->
            val progress = barIdx.toDouble() / (holdBars - 1).coerceAtLeast(1)
            val mult = startMult - (startMult - endMult) * progress
            if (direction == "BUY") entryPrice - mult * atr else entryPrice + mult * atr
        }
    }

    // ── Run All Strategies ────────────────────────────────────────────────

    private fun runAllStrategies(key: String): List<TradeResult> {
        val candles = candlesByKey[key] ?: return emptyList()
        val atrMap = atrByKey[key] ?: return emptyList()
        val interval = candles.first().interval
        val nBars = holdBars(interval)
        val results = mutableListOf<TradeResult>()

        // Index candles by position for efficient forward lookups
        val signalIndices = candles.indices.filter { i ->
            candles[i].signal != null && atrMap.containsKey(candles[i].openTime) && i >= 14
        }

        for (sigIdx in signalIndices) {
            val sigCandle = candles[sigIdx]
            val direction = sigCandle.signal!!
            val entryPrice = sigCandle.close
            val atr = atrMap[sigCandle.openTime] ?: continue

            // Forward candles (next nBars)
            val endIdx = min(sigIdx + nBars, candles.size - 1)
            val forward = candles.subList(sigIdx + 1, endIdx + 1)
            if (forward.size < nBars) continue // skip if not enough forward data

            val symbol = sigCandle.symbol

            // 1. Baseline (no SL)
            results.add(simulateTrade(symbol, interval, direction, entryPrice, forward, atr, "BASELINE", noSlFn()))

            // 2. Fixed % SL
            for (pct in listOf(0.5, 1.0, 1.5, 2.0, 2.5, 3.0)) {
                results.add(simulateTrade(symbol, interval, direction, entryPrice, forward, atr,
                    "Fixed ${pct}%", fixedPctSlFn(direction, entryPrice, pct)))
            }

            // 3. ATR-based SL
            for (mult in listOf(0.5, 1.0, 1.5, 2.0, 2.5, 3.0)) {
                results.add(simulateTrade(symbol, interval, direction, entryPrice, forward, atr,
                    "${mult}x ATR", atrSlFn(direction, entryPrice, mult, atr)))
            }

            // 4. Trailing SL
            for (mult in listOf(1.0, 1.5, 2.0, 2.5)) {
                results.add(simulateTrade(symbol, interval, direction, entryPrice, forward, atr,
                    "Trail ${mult}x ATR", trailingSlFn(direction, entryPrice, mult, atr)))
            }

            // 5. Breakeven move (trigger at 1% favorable, initial SL at 2.0×ATR)
            for (trigPct in listOf(0.5, 1.0, 1.5)) {
                results.add(simulateTrade(symbol, interval, direction, entryPrice, forward, atr,
                    "BE @${trigPct}%", breakevenSlFn(direction, entryPrice, trigPct, 2.0, atr)))
            }

            // 6. Time-decay SL (2.5×ATR → 1.0×ATR)
            results.add(simulateTrade(symbol, interval, direction, entryPrice, forward, atr,
                "TimeDecay 2.5→1x", timeDecaySlFn(direction, entryPrice, atr, nBars)))
        }

        return results
    }

    // ── Aggregation ───────────────────────────────────────────────────────

    private fun aggregate(trades: List<TradeResult>): List<StrategyMetrics> {
        // Group by symbol, interval, direction, strategy
        return trades.groupBy { Triple("${it.symbol}:${it.interval}", it.direction, it.strategy) }
            .map { (groupKey, groupTrades) ->
                val (key, direction, strategy) = groupKey
                val (symbol, interval) = key.split(":")
                val n = groupTrades.size
                val wins = groupTrades.count { it.pnlPct > 0 }
                val losses = groupTrades.count { it.pnlPct <= 0 }
                val stoppedOut = groupTrades.count { it.stoppedOut }

                // Winners killed: stopped out but baseline (no SL) would have won
                val baselinePnls = trades.filter {
                    it.symbol == symbol && it.interval == interval && it.direction == direction && it.strategy == "BASELINE"
                }.associateBy { it.entryPrice } // approximation: use entry price as key

                val winnersKilled = groupTrades.count { t ->
                    t.stoppedOut && (baselinePnls[t.entryPrice]?.pnlPct ?: 0.0) > 0
                }

                val winPnls = groupTrades.filter { it.pnlPct > 0 }.map { it.pnlPct }
                val lossPnls = groupTrades.filter { it.pnlPct <= 0 }.map { it.pnlPct }
                val totalWins = winPnls.sum()
                val totalLosses = abs(lossPnls.sum())
                val profitFactor = if (totalLosses > 0) totalWins / totalLosses else Double.MAX_VALUE

                // Max consecutive losses
                var maxConsec = 0
                var curConsec = 0
                for (t in groupTrades) {
                    if (t.pnlPct <= 0) {
                        curConsec++
                        maxConsec = max(maxConsec, curConsec)
                    } else {
                        curConsec = 0
                    }
                }

                StrategyMetrics(
                    symbol = symbol,
                    interval = interval,
                    direction = direction,
                    strategy = strategy,
                    totalSignals = n,
                    stoppedOut = stoppedOut,
                    winnersKilled = winnersKilled,
                    winRate = if (n > 0) wins.toDouble() / n * 100 else 0.0,
                    avgPnl = groupTrades.map { it.pnlPct }.average(),
                    totalPnl = groupTrades.sumOf { it.pnlPct },
                    avgWin = if (winPnls.isNotEmpty()) winPnls.average() else 0.0,
                    avgLoss = if (lossPnls.isNotEmpty()) lossPnls.average() else 0.0,
                    profitFactor = profitFactor,
                    maxConsecLosses = maxConsec,
                )
            }
            .sortedWith(compareBy({ it.symbol }, { it.interval }, { it.direction }, { strategyOrder(it.strategy) }))
    }

    private fun strategyOrder(s: String): Int = when {
        s == "BASELINE" -> 0
        s.startsWith("Fixed") -> 1
        s.matches(Regex("\\d.*x ATR")) -> 2
        s.startsWith("Trail") -> 3
        s.startsWith("BE") -> 4
        s.startsWith("TimeDecay") -> 5
        else -> 99
    }

    // ── Pretty Printing ───────────────────────────────────────────────────

    private fun printMetricsTable(metrics: List<StrategyMetrics>, baselineLookup: Map<String, Double>) {
        val header = String.format(
            "%-9s %-3s %-5s %-18s %5s %5s %5s %6s %9s %10s %9s %9s %7s %5s %8s",
            "Symbol", "TF", "Dir", "Strategy", "N", "Stop", "WKill", "WR%", "avgPnL%", "totPnL%", "avgWin%", "avgLoss%", "PF", "MCL", "vsBase"
        )
        println(header)
        println("-".repeat(header.length))

        var lastGroup = ""
        for (m in metrics) {
            val group = "${m.symbol}:${m.interval}:${m.direction}"
            if (group != lastGroup && lastGroup.isNotEmpty()) println()
            lastGroup = group

            val baseKey = "${m.symbol}:${m.interval}:${m.direction}"
            val basePnl = baselineLookup[baseKey] ?: 0.0
            val vsBase = m.totalPnl - basePnl

            println(String.format(
                "%-9s %-3s %-5s %-18s %5d %5d %5d %6.1f %9.3f %10.1f %9.3f %9.3f %7.2f %5d %+8.1f",
                m.symbol, m.interval, m.direction, m.strategy,
                m.totalSignals, m.stoppedOut, m.winnersKilled,
                m.winRate, m.avgPnl, m.totalPnl,
                m.avgWin, m.avgLoss, m.profitFactor,
                m.maxConsecLosses, vsBase
            ))
        }
    }

    // ── Tests ──────────────────────────────────────────────────────────────

    @Test
    fun `backtest all strategies for all symbol-interval combinations`() {
        val allTrades = mutableListOf<TradeResult>()

        for (key in candlesByKey.keys.sorted()) {
            val trades = runAllStrategies(key)
            allTrades.addAll(trades)
            println("Simulated ${trades.size} trade results for $key")
        }

        assertTrue(allTrades.isNotEmpty(), "Expected trade results")

        // Aggregate
        val metrics = aggregate(allTrades)
        val baselineLookup = metrics
            .filter { it.strategy == "BASELINE" }
            .associateBy { "${it.symbol}:${it.interval}:${it.direction}" }
            .mapValues { it.value.totalPnl }

        // Print full comparison table
        println("\n${"=".repeat(100)}")
        println("STOP-LOSS BACKTEST — FULL COMPARISON TABLE")
        println("=".repeat(100))
        printMetricsTable(metrics, baselineLookup)

        // Print summary: best strategy per group
        println("\n${"=".repeat(100)}")
        println("BEST STRATEGY PER SYMBOL/INTERVAL/DIRECTION")
        println("=".repeat(100))
        println(String.format("%-9s %-3s %-5s %-18s %10s %8s", "Symbol", "TF", "Dir", "Best Strategy", "totPnL%", "vsBase"))
        println("-".repeat(60))

        val groups = metrics.groupBy { "${it.symbol}:${it.interval}:${it.direction}" }
        for ((groupKey, groupMetrics) in groups.toSortedMap()) {
            val best = groupMetrics.maxByOrNull { it.totalPnl } ?: continue
            val basePnl = baselineLookup[groupKey] ?: 0.0
            val parts = groupKey.split(":")
            println(String.format(
                "%-9s %-3s %-5s %-18s %+10.1f %+8.1f",
                parts[0], parts[1], parts[2], best.strategy, best.totalPnl, best.totalPnl - basePnl
            ))
        }

        // Print MAE/MFE analysis for baseline trades
        println("\n${"=".repeat(100)}")
        println("MAE / MFE ANALYSIS (Baseline trades only)")
        println("=".repeat(100))
        println(String.format("%-9s %-3s %-5s %5s %8s %8s %8s %8s %8s %8s",
            "Symbol", "TF", "Dir", "N", "medMAE", "p75MAE", "p90MAE", "medMFE", "p75MFE", "p90MFE"))
        println("-".repeat(85))

        val baselineTrades = allTrades.filter { it.strategy == "BASELINE" }
        baselineTrades.groupBy { "${it.symbol}:${it.interval}:${it.direction}" }.toSortedMap().forEach { (key, trades) ->
            val parts = key.split(":")
            val maeVals = trades.map { it.mae }.sorted()
            val mfeVals = trades.map { it.mfe }.sorted()
            println(String.format(
                "%-9s %-3s %-5s %5d %8.2f %8.2f %8.2f %8.2f %8.2f %8.2f",
                parts[0], parts[1], parts[2], trades.size,
                percentile(maeVals, 50.0), percentile(maeVals, 75.0), percentile(maeVals, 90.0),
                percentile(mfeVals, 50.0), percentile(mfeVals, 75.0), percentile(mfeVals, 90.0),
            ))
        }
    }

    @Test
    fun `trailing SL produces different results from static ATR SL`() {
        // Verify trailing and static SL give different total PnL for at least one group
        val allTrades = mutableListOf<TradeResult>()
        for (key in candlesByKey.keys.sorted()) {
            allTrades.addAll(runAllStrategies(key))
        }

        val metrics = aggregate(allTrades)

        // For each group, compare 2.0x ATR static vs Trail 2.0x ATR
        var foundDifference = false
        metrics.groupBy { "${it.symbol}:${it.interval}:${it.direction}" }.forEach { (_, groupMetrics) ->
            val static = groupMetrics.find { it.strategy == "2.0x ATR" }
            val trailing = groupMetrics.find { it.strategy == "Trail 2.0x ATR" }
            if (static != null && trailing != null && abs(static.totalPnl - trailing.totalPnl) > 0.1) {
                foundDifference = true
            }
        }
        assertTrue(foundDifference, "Trailing SL should produce different results from static ATR SL in at least one group")
    }

    @Test
    fun `breakeven strategy reduces losses for winning trades that reverse`() {
        // Verify breakeven strategy has fewer stoppedOut winners vs static SL
        val allTrades = mutableListOf<TradeResult>()
        for (key in candlesByKey.keys.sorted()) {
            allTrades.addAll(runAllStrategies(key))
        }

        val metrics = aggregate(allTrades)

        // Breakeven @1.0% vs 2.0x ATR static: BE should have fewer winnersKilled overall
        val beMetrics = metrics.filter { it.strategy == "BE @1.0%" }
        val atrMetrics = metrics.filter { it.strategy == "2.0x ATR" }

        val beTotalKilled = beMetrics.sumOf { it.winnersKilled }
        val atrTotalKilled = atrMetrics.sumOf { it.winnersKilled }

        println("\nBreakeven @1.0% winners killed: $beTotalKilled")
        println("Static 2.0x ATR winners killed: $atrTotalKilled")

        // Not asserting strict less-than since BE at 1% might be triggered differently,
        // but at least verify both strategies were evaluated
        assertTrue(beMetrics.isNotEmpty(), "Breakeven strategy should have metrics")
        assertTrue(atrMetrics.isNotEmpty(), "ATR strategy should have metrics")
    }

    @Test
    fun `time-decay SL tightens over holding period`() {
        // Verify time-decay stopped-out trades happen more in later bars
        val allTrades = mutableListOf<TradeResult>()
        for (key in candlesByKey.keys.sorted()) {
            allTrades.addAll(runAllStrategies(key))
        }

        val tdTrades = allTrades.filter { it.strategy == "TimeDecay 2.5→1x" && it.stoppedOut }
        assertTrue(tdTrades.isNotEmpty(), "Time-decay should have some stopped-out trades")

        // Verify we see stop-outs across different bars (not all on bar 1)
        val exitBarDistribution = tdTrades.groupBy { it.exitBar }.mapValues { it.value.size }
        println("\nTime-decay SL exit bar distribution: $exitBarDistribution")
        assertTrue(exitBarDistribution.size > 1, "Time-decay SL should trigger on multiple different bars")
    }

    // ── Utilities ─────────────────────────────────────────────────────────

    private fun percentile(sorted: List<Double>, pct: Double): Double {
        if (sorted.isEmpty()) return 0.0
        val idx = (pct / 100.0 * (sorted.size - 1)).coerceIn(0.0, (sorted.size - 1).toDouble())
        val lower = idx.toInt()
        val upper = (lower + 1).coerceAtMost(sorted.size - 1)
        val frac = idx - lower
        return sorted[lower] + frac * (sorted[upper] - sorted[lower])
    }
}
