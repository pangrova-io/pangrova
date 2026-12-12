package org.pangrova.coordinator.streaming;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransportKey;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcTargetKeyMatcher;
import org.pangrova.streaming.cdc.CdcTaskRange;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Test-only bounded fixed-key cohort oracle for an independently established producer contract.
 * This checks a finite observed interval; it does not attest producer configuration,
 * grant publication eligibility, acknowledge offsets or order different keys. No execution path
 * calls it, so it stays out of the module's production surface.
 */
@Internal
final class CdcFixedKeyCohort {
    private static final long MAX_COHORT_OFFSETS = 10_000;

    private CdcFixedKeyCohort() { }

    /** The expected declaration comes from the source contract, not the first consumed record. */
    public record Scope(CdcRangeIngestSpec admitted, CdcSourceInventory before, CdcSourceInventory after,
            String expectedSourceTable, String expectedKeyDeclarationSha256,
            Map<TopicPartitionOffset, Long> traversedEnds) {
        public Scope {
            Objects.requireNonNull(admitted, "admitted");
            Objects.requireNonNull(before, "before");
            Objects.requireNonNull(after, "after");
            if (expectedSourceTable == null || expectedSourceTable.isBlank()) {
                throw new IllegalArgumentException("CDC fixed source requires one source relation");
            }
            Sha256Digests.requireSha256(expectedKeyDeclarationSha256, "expected source key declaration");
            traversedEnds = Map.copyOf(traversedEnds);
        }
    }

    /** One complete single-event observation from the caller's bounded source traversal. */
    public record ObservedChange(TopicPartitionOffset source, long offset, long payloadBytes,
            TransportKey key, CdcEnvelope envelope) {
        public ObservedChange {
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(envelope, "envelope");
            if (offset < 0 || payloadBytes <= 0) {
                throw new IllegalArgumentException("Invalid observed CDC change");
            }
        }

        public int sourcePartition() { return source.partition(); }
    }

    /**
     * Groups exact destination keys without imposing a cross-key order. The caller supplies its
     * actual admitted ranges, successful traversal endpoints and every returned single-event record.
     * This method cannot establish whether a producer contract is authoritative or records were omitted.
     */
    public static Map<CdcRow, List<ObservedChange>> group(Scope scope,
            List<ObservedChange> changes, List<Column> targetKey) {
        var ranges = completedRanges(scope);
        var lastOffsets = new HashMap<TopicPartitionOffset, Long>();
        var routes = new HashMap<CdcRow, KeyRoute>();
        var groups = new LinkedHashMap<CdcRow, List<ObservedChange>>();
        long bytes = 0;
        if (changes.size() > MAX_COHORT_OFFSETS) {
            throw new IllegalArgumentException("CDC key cohort exceeds its bounded observation count");
        }
        for (var change : changes) {
            bytes = Math.addExact(bytes, change.payloadBytes());
            if (bytes > scope.admitted().bufferBudget().payloadBytes()) {
                throw new IllegalArgumentException("CDC key cohort exceeds its admitted payload budget");
            }
            requireObservedPosition(scope, ranges, lastOffsets, change);
            var matched = CdcTargetKeyMatcher.matchStableKey(change.key(), change.envelope(), targetKey)
                    .orElseThrow(() -> new IllegalArgumentException("CDC source and target key differ"));
            var route = new KeyRoute(change.source(), change.key().encodedKeySha256());
            var prior = routes.putIfAbsent(matched, route);
            if (prior != null && !prior.equals(route)) {
                throw new IllegalArgumentException("CDC observed key owner or encoding changed");
            }
            groups.computeIfAbsent(matched, ignored -> new ArrayList<>()).add(change);
        }
        groups.replaceAll((key, group) -> List.copyOf(group));
        return Collections.unmodifiableMap(groups);
    }

    private static Map<TopicPartitionOffset, CdcTaskRange> completedRanges(Scope scope) {
        if (!scope.before().physicalSource().equals(scope.admitted().physicalSource())
                || !scope.before().sameMembership(scope.after())) {
            throw new IllegalArgumentException("CDC fixed source membership differs from the observation");
        }
        var ranges = new HashMap<TopicPartitionOffset, CdcTaskRange>();
        long offsets = 0;
        for (var range : scope.admitted().ranges()) {
            offsets = Math.addExact(offsets, range.endOffset() - range.startOffset());
            if (offsets > MAX_COHORT_OFFSETS || ranges.putIfAbsent(range.partitionKey(), range) != null
                    || !contains(scope.before(), range) || !contains(scope.after(), range)
                    || !Objects.equals(scope.traversedEnds().get(range.partitionKey()), range.endOffset())) {
                throw new IllegalArgumentException("CDC fixed-key observation requires complete bounded ranges");
            }
        }
        if (!scope.traversedEnds().keySet().equals(ranges.keySet())) {
            throw new IllegalArgumentException("CDC fixed-key traversal differs from its admitted ranges");
        }
        return ranges;
    }

    private static boolean contains(CdcSourceInventory inventory, CdcTaskRange range) {
        return inventory.containsRange(range.topic(), range.partition(), range.startOffset(), range.endOffset());
    }

    private static void requireObservedPosition(Scope scope, Map<TopicPartitionOffset, CdcTaskRange> ranges,
            Map<TopicPartitionOffset, Long> lastOffsets, ObservedChange change) {
        var range = ranges.get(change.source());
        var previous = lastOffsets.put(change.source(), change.offset());
        if (range == null || !range.contains(change.offset()) || (previous != null && previous >= change.offset())
                || !scope.expectedSourceTable().equals(change.envelope().tableName())
                || !scope.expectedKeyDeclarationSha256().equals(change.key().declarationSha256())) {
            throw new IllegalArgumentException("CDC observation differs from its fixed key declaration or range");
        }
    }

    private record KeyRoute(TopicPartitionOffset source, String encodedKeySha256) { }
}
