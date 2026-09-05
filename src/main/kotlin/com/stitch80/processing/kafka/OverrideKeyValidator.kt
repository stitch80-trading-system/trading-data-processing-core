package com.stitch80.processing.kafka

import mu.KotlinLogging
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import java.util.Properties

private val logger = KotlinLogging.logger {}

/**
 * Flags config override keys that can never take effect at runtime.
 *
 * Per-symbol overrides ("SYMBOL:interval") are exact-match lookups against the
 * symbol carried in each record (see `AppConfig.emaWaveConfigFor` /
 * `signalConfigFor`, which key straight into `emaWaveOverrides["$symbol:$interval"]`
 * — no case-folding, no separator normalisation). The producers derive both the
 * symbol and the topic name from the same coin id — symbol = coin uppercased
 * ("XYZ:GOLD"), topic segment = coin lowercased with colons replaced by
 * underscores ("xyz_gold"). Two distinct things can go wrong:
 *
 *   1. The key matches no topic at all, even after folding case and ':' vs '_'
 *      — e.g. "GOLD:1d" when only a "xyz_gold" topic exists. Dead configuration,
 *      unrelated to any real symbol.
 *   2. The key's folded form DOES match a topic, but the key itself is not the
 *      exact wire symbol — wrong case ("btcusdt:4h" instead of "BTCUSDT:4h") or
 *      ':' mistyped as '_' ("XYZ_GOLD:1d" instead of "XYZ:GOLD:1d"). This is the
 *      more dangerous shape: the key *looks* right (it names a real topic) but
 *      the runtime's case-sensitive, exact-match lookup silently never finds it.
 *
 * Both are reported, as separate, distinctly-worded warnings, so the fix is
 * obvious from the message alone.
 *
 * Advisory only — a dead override is a tuning gap, not a correctness hazard,
 * so violations are logged as warnings and startup continues.
 *
 * Limitation: runs at startup, so topics created later (the regex subscription
 * discovers them within metadata.max.age.ms) are not re-checked. A key for a
 * coin whose producer has not started yet is reported as unmatchable.
 */
object OverrideKeyValidator {

    /** Kline interval suffix: "1m", "30m", "1h", "1d", "1w", "1M". */
    private val INTERVAL_REGEX = Regex("""\d+[mhdwM]""")

    /**
     * Returns one human-readable warning per composite override key that either
     * matches no topic in [klineTopics] at all, or matches one only after
     * folding away case/separator differences the runtime lookup does not fold
     * away (see class doc). Plain interval keys ("4h") apply to every symbol
     * and are never flagged. [klineTopics] must already be filtered to the
     * consumed kline topics.
     */
    fun findUnmatchableKeys(overrideKeys: Set<String>, klineTopics: Collection<String>): List<String> =
        overrideKeys.filter { ":" in it }.mapNotNull { key ->
            val symbol = key.substringBeforeLast(":")
            val interval = key.substringAfterLast(":")

            if (!INTERVAL_REGEX.matches(interval)) {
                return@mapNotNull "Override key '$key' has no interval suffix — " +
                        "expected \"SYMBOL:interval\" (e.g. \"XYZ:GOLD:1d\")"
            }

            // Mirror of the producers' topic naming (klineTopic / topic_name)
            val topicSegment = symbol.lowercase().replace(":", "_")
            val expectedSuffix = ".$topicSegment.$interval"
            val matchingTopic = klineTopics.firstOrNull { it.endsWith(expectedSuffix) }

            if (matchingTopic == null) {
                return@mapNotNull "Override key '$key' matches no kline topic (no topic ends '$expectedSuffix') — " +
                        "its tuning will never apply. HIP-3 symbols carry the dex prefix " +
                        "(\"XYZ:GOLD:1d\", not \"GOLD:1d\")."
            }

            // A topic matched, but only after folding case and ':' vs '_' — the runtime
            // lookup does not do that folding, so this key is only safe if it is ALREADY
            // the exact wire symbol. Reconstruct that exact symbol from the topic segment:
            // upper-case every character, then fold every '_' back to ':'. That inversion
            // is exact — not a guess — PROVIDED a coin id never contains a literal '_' of
            // its own, only ':' as the HIP-3 dex-prefix separator (per the class doc's
            // documented producer behaviour); every symbol in this codebase's config
            // follows that rule, and none uses '_' internally.
            val wireSymbol = topicSegment.uppercase().replace("_", ":")

            if (wireSymbol != symbol) {
                "Override key '$key' does not match the wire symbol — topic '$matchingTopic' carries symbol " +
                        "'$wireSymbol'; use \"$wireSymbol:$interval\"."
            } else null
        }.sorted()

    /**
     * Lists the broker's topics matching the consumed [patterns] and warns for
     * every override key in [sections] (section name → key set) that cannot
     * match any of them. Never throws; never blocks startup.
     */
    fun warnOnUnmatchableKeys(
        bootstrapServers: String,
        patterns: List<String>,
        sections: Map<String, Set<String>>
    ) {
        val compositeKeyCount = sections.values.sumOf { keys -> keys.count { ":" in it } }
        if (compositeKeyCount == 0) return

        val topics = try {
            val props = Properties().apply {
                put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            }
            AdminClient.create(props).use { admin ->
                val pattern = CopartitionValidator.topicPattern(patterns)
                admin.listTopics().names().get().filter { pattern.matcher(it).matches() }
            }
        } catch (e: Exception) {
            logger.warn(e) { "Override key check skipped — could not list topics from $bootstrapServers" }
            return
        }

        if (topics.isEmpty()) {
            logger.info {
                "Override key check skipped — no topics matching $patterns exist yet " +
                        "(producers not started?)"
            }
            return
        }

        var flagged = 0
        for ((section, keys) in sections) {
            for (warning in findUnmatchableKeys(keys, topics)) {
                logger.warn { "[$section.overrides] $warning" }
                flagged++
            }
        }

        if (flagged == 0) {
            logger.info {
                "Override key check passed — all $compositeKeyCount per-symbol override key(s) " +
                        "correspond to existing kline topics"
            }
        } else {
            logger.warn { "Override key check found $flagged dead override key(s) — see warnings above" }
        }
    }
}
