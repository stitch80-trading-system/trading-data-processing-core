package com.stitch80.processing.topology

import org.apache.avro.generic.GenericRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.io.File
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.Locale

/**
 * Well-formed ascending input gives the same output on every input path. Replays the golden-file
 * slice and compares the signals with the committed golden file.
 */
class InputPathParityTest {

    private val slice = File("src/test/resources/golden/btcusdt_4h_slice.csv").readLines().drop(1)
        .filter { it.isNotBlank() }
        .map { it.split(",") }

    @Test
    fun `closed candles, open candles and resumed older state all reproduce the golden signals`() {
        val closed = TopologyHarness().use { harness ->
            slice.indices.forEach { harness.bar(it) }
            harness.rows()
        }
        val open = TopologyHarness().use { harness ->
            slice.indices.forEach { harness.bar(it, isClosed = false) }
            // One more candle to close the last bar of the slice
            harness.pipe(slice.size, high = 1.0, low = 1.0, close = 1.0, isClosed = false)
            harness.rows()
        }
        // State as saved before the last processed time was recorded
        val resumed = TopologyHarness().use { first ->
            (0 until RESUME_AT).forEach { first.bar(it) }
            val state = first.store.get(TopologyHarness.STATE_KEY).apply { lastClosedOpenTime = -1 }
            val head = first.rows()
            TopologyHarness().use { second ->
                second.store.put(TopologyHarness.STATE_KEY, state)
                (RESUME_AT until slice.size).forEach { second.bar(it) }
                head + second.rows()
            }
        }

        assertThat(signals(closed)).isEqualTo(goldenSignals())
        assertThat(fields(open)).isEqualTo(fields(closed))
        assertThat(fields(resumed)).isEqualTo(fields(closed))
    }

    private fun TopologyHarness.bar(index: Int, isClosed: Boolean = true) {
        val (_, open, high, low, close) = slice[index]
        pipe(index, high.toDouble(), low.toDouble(), close.toDouble(), open.toDouble(), isClosed)
    }

    /** Every output field except the wall-clock processing time. */
    private fun fields(rows: List<GenericRecord>): List<List<String>> = rows.map { row ->
        row.schema.fields.filter { it.name() != "processingTime" }.map { "${it.name()}=${row.get(it.name())}" }
    }

    /** Signals in the golden file's column layout, without the open time. */
    private fun signals(rows: List<GenericRecord>): List<String> =
        rows.filter { it.get("ewSignal") != null }.map { row ->
            val index = (0..slice.size).first { TopologyHarness.openTime(it) == row.get("openTime") }
            val openTime = OffsetDateTime.parse(slice[index][0], TIME_FORMAT).toInstant().toEpochMilli()
            listOf(
                openTime, row.get("ewSignal"), row.get("ewSignalType"), row.get("ewSlStrategy"),
                String.format(Locale.ROOT, "%.8f", row.get("ewSlPct")),
                String.format(Locale.ROOT, "%.8f", row.get("ewSlPrice"))
            ).joinToString(",")
        }

    private fun goldenSignals(): List<String> =
        File("src/test/resources/golden/btcusdt_4h_expected_signals.csv").readLines().drop(1).filter { it.isNotBlank() }

    private companion object {
        const val RESUME_AT = 250
        val TIME_FORMAT: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssX")
    }
}
