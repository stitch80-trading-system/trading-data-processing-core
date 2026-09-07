package com.stitch80.processing.kafka

import com.stitch80.processing.config.ConfigResolver
import mu.KotlinLogging
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import java.util.Properties

private val logger = KotlinLogging.logger {}

/**
 * Flags config override keys that can never take effect at runtime.
 *
 * Per-symbol overrides ("SYMBOL:interval") are exact-match lookups against the symbol carried in
 * each record (see `AppConfig.emaWaveConfigFor`, which keys straight into
 * `emaWaveOverrides["$symbol:$interval"]` — no case-folding, no separator normalisation). Phase 4
 * gives this two sources of truth to check a key against, selected by whether [unmatchableKeys] /
 * [warnOnUnmatchableKeys] are called with a [ConfigResolver]:
 *
 *   - **Registry enabled** (non-null resolver): a key is dead if [ConfigResolver.isKnown] says
 *     its (symbol, interval) is not in the active universe — the registry's own, direct opinion,
 *     a stronger source of truth than inferring membership from topic names. This inherits
 *     `RegistryConfigResolver.isKnown`'s own enforce-membership coupling: with enforce-membership
 *     off, every (symbol, interval) is "known" (the engine drops nothing in that mode either — see
 *     that class's KDoc), so this check only starts reporting real signal once enforcement is on.
 *   - **Registry disabled** (resolver null): falls back to the ORIGINAL check, unchanged. The
 *     producers derive both the symbol and the topic name from the same coin id — symbol = coin
 *     uppercased ("XYZ:GOLD"), topic segment = coin lowercased with colons replaced by
 *     underscores ("xyz_gold"). Two distinct things can go wrong:
 *
 *     1. The key matches no topic at all, even after folding case and ':' vs '_'
 *        — e.g. "GOLD:1d" when only a "xyz_gold" topic exists. Dead configuration,
 *        unrelated to any real symbol.
 *     2. The key's folded form DOES match a topic, but the key itself is not the
 *        exact wire symbol — wrong case ("btcusdt:4h" instead of "BTCUSDT:4h") or
 *        ':' mistyped as '_' ("XYZ_GOLD:1d" instead of "XYZ:GOLD:1d"). This is the
 *        more dangerous shape: the key *looks* right (it names a real topic) but
 *        the runtime's case-sensitive, exact-match lookup silently never finds it.
 *
 *     Both are reported, as separate, distinctly-worded warnings (see [findUnmatchableKeys]), so
 *     the fix is obvious from the message alone. This is the documented behaviour for a
 *     deployment with no registry, not a fallback to be improved.
 *
 * Advisory only — a dead override is a tuning gap, not a correctness hazard, so violations are
 * logged as warnings and startup continues; this must never throw.
 *
 * Limitation: runs at startup, so topics created later (the regex subscription discovers them
 * within metadata.max.age.ms), or registry records published later, are not re-checked. A key for
 * a coin whose producer has not started yet, or whose registry record has not arrived yet, is
 * reported as unmatchable.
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
        overrideKeys.filter { ":" in it }.mapNotNull { key -> topicMismatchReason(key, klineTopics) }.sorted()

    /**
     * The per-key rule [findUnmatchableKeys] applies to every composite key, factored out so
     * [unmatchableKeys]'s topic-fallback branch can ask the same "is this key dead?" question
     * without a second copy of the matching rule — see `RegistryConfigResolver`'s own KDoc on why
     * a rule written twice is this project's most expensive recurring defect. Returns the warning
     * message, or null if [key] matches. [key] must already be a composite key (contain ":").
     */
    private fun topicMismatchReason(key: String, klineTopics: Collection<String>): String? {
        val symbol = key.substringBeforeLast(":")
        val interval = key.substringAfterLast(":")

        if (!INTERVAL_REGEX.matches(interval)) {
            return "Override key '$key' has no interval suffix — " +
                    "expected \"SYMBOL:interval\" (e.g. \"XYZ:GOLD:1d\")"
        }

        // Mirror of the producers' topic naming (klineTopic / topic_name)
        val topicSegment = symbol.lowercase().replace(":", "_")
        val expectedSuffix = ".$topicSegment.$interval"
        val matchingTopic = klineTopics.firstOrNull { it.endsWith(expectedSuffix) }

        if (matchingTopic == null) {
            return "Override key '$key' matches no kline topic (no topic ends '$expectedSuffix') — " +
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

        return if (wireSymbol != symbol) {
            "Override key '$key' does not match the wire symbol — topic '$matchingTopic' carries symbol " +
                    "'$wireSymbol'; use \"$wireSymbol:$interval\"."
        } else null
    }

    /**
     * The composite override keys across [sections] (section name → key set) that can never take
     * effect — pure decision logic, split out from the AdminClient I/O in [warnOnUnmatchableKeys]
     * so it is unit-testable without a broker. Plain interval keys ("4h") apply to every symbol
     * and are never included.
     *
     * When [resolver] is supplied, each composite key's (symbol, interval) — split on the LAST
     * ":", since a HIP-3 symbol itself contains one ("XYZ:GOLD:1d" → symbol "XYZ:GOLD", interval
     * "1d") — is tested directly against [ConfigResolver.isKnown]: the registry's own opinion of
     * the active universe. When [resolver] is null (registry disabled), falls back to the
     * case/separator-folding topic match against [topics] (see [findUnmatchableKeys]) — the exact
     * check this codebase ran before the registry existed, unchanged, so a deployment with no
     * registry behaves exactly as it did before this change.
     */
    fun unmatchableKeys(
        sections: Map<String, Set<String>>,
        resolver: ConfigResolver?,
        topics: Collection<String> = emptyList()
    ): List<String> {
        val compositeKeys = sections.values.flatten().filter { ":" in it }.toSet()
        return if (resolver != null) {
            compositeKeys.filter { key ->
                !resolver.isKnown(key.substringBeforeLast(":"), key.substringAfterLast(":"))
            }
        } else {
            compositeKeys.filter { key -> topicMismatchReason(key, topics) != null }
        }.sorted()
    }

    /**
     * Warns for every override key in [sections] that is unmatchable against whichever source of
     * truth [resolver] selects (see [unmatchableKeys]). When [resolver] is non-null, membership is
     * checked straight against the registry with no broker round trip at all -- but the registry's
     * global store can throw (e.g. `InvalidStateStoreException` if it is not yet restored), so
     * that lookup is guarded per-section exactly like the AdminClient call below: log and move on,
     * one section's failure does not stop the rest. When [resolver] is null, lists the broker's
     * topics matching the consumed [patterns] first, exactly as before the registry existed. Never
     * throws; never blocks startup.
     */
    fun warnOnUnmatchableKeys(
        bootstrapServers: String,
        patterns: List<String>,
        sections: Map<String, Set<String>>,
        resolver: ConfigResolver? = null
    ) {
        val compositeKeyCount = sections.values.sumOf { keys -> keys.count { ":" in it } }
        if (compositeKeyCount == 0) return

        val topics: Collection<String> = if (resolver != null) {
            emptyList()
        } else {
            val listed = try {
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

            if (listed.isEmpty()) {
                logger.info {
                    "Override key check skipped — no topics matching $patterns exist yet " +
                            "(producers not started?)"
                }
                return
            }
            listed
        }

        var flagged = 0
        for ((section, keys) in sections) {
            val warnings = if (resolver != null) {
                try {
                    unmatchableKeys(mapOf(section to keys), resolver).map { key ->
                        "Override key '$key' matches no known (symbol, interval) in the instrument " +
                                "registry — its tuning will never apply."
                    }
                } catch (e: Exception) {
                    logger.warn(e) { "Override key check skipped for section '$section' — registry lookup failed" }
                    emptyList<String>()
                }
            } else {
                findUnmatchableKeys(keys, topics)
            }
            for (warning in warnings) {
                logger.warn { "[$section.overrides] $warning" }
                flagged++
            }
        }

        if (flagged == 0) {
            logger.info {
                "Override key check passed — all $compositeKeyCount per-symbol override key(s) " +
                        (if (resolver != null) "are known to the instrument registry"
                        else "correspond to existing kline topics")
            }
        } else {
            logger.warn { "Override key check found $flagged dead override key(s) — see warnings above" }
        }
    }
}
