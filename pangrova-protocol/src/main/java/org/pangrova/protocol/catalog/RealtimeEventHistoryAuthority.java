package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.session.ConnectorSession;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Internal exact committed event metadata. A fixed receipt selection, accepted
 * source hold and the original authorized read owner remain independently
 * required. This port neither opens a data reader nor grants read permissions.
 */
@Internal
public interface RealtimeEventHistoryAuthority {
    int MAX_PAGE = 1024;
    long MAX_STAGE_ROWS = 10_000;
    int MAX_STORE_ID_LENGTH = 1024;
    long MAX_ORIGINAL_OBJECT_READ_BYTES = 256L * 1024 * 1024;

    /** The caller's already authorized frozen source selection, never a live/latest stream lookup. */
    record Selection(SourceTableKey key, AcceptedSourceSnapshot base, SnapshotPinOwner owner,
            String commitFingerprint, String stream, String checkpoint, CdcSourceIncarnation source) {
        public Selection {
            Objects.requireNonNull(key);
            Objects.requireNonNull(base);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(source);
            Sha256Digests.requireSha256(commitFingerprint, "original event commit fingerprint");
            if (!key.tenant().equals(base.tenant()) || stream == null || stream.isBlank()
                    || checkpoint == null || checkpoint.isBlank()
                    || !Sha256Digests.isSha256Hex(base.exactRevisionScopeSha256())) {
                throw new IllegalArgumentException("Incomplete original retained event selection");
            }
        }
    }

    /** Exact historical read identity, without original publishing Worker or permission metadata. */
    record Stage(String stageSha256, String fragmentSha256, String eventStoreIncarnation, String shardId,
            long shardVersion, long writerEpoch, String topic, int partition,
            long firstOffset, long lastOffsetExclusive, long rows, ExactObjectRevision original,
            long originalObjectReadBytes) {
        public Stage {
            Sha256Digests.requireSha256(stageSha256, "original stage SHA-256");
            Sha256Digests.requireSha256(fragmentSha256, "original fragment SHA-256");
            Objects.requireNonNull(original);
            if (eventStoreIncarnation == null || eventStoreIncarnation.isBlank()
                    || eventStoreIncarnation.length() > MAX_STORE_ID_LENGTH
                    || shardId == null || !shardId.matches("[0-9a-f]{32}") || shardVersion <= 0 || writerEpoch <= 0
                    || topic == null || topic.isBlank() || partition < 0 || firstOffset < 0
                    || lastOffsetExclusive <= firstOffset || rows <= 0 || rows > MAX_STAGE_ROWS) {
                throw new IllegalArgumentException("Invalid exact retained event stage");
            }
            requireOriginalBudget(original, originalObjectReadBytes);
        }

        private static void requireOriginalBudget(ExactObjectRevision original, long bytes) {
            if (original.sizeBytes() <= 0 || original.sizeBytes() > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES
                    || bytes < original.sizeBytes() || bytes > MAX_ORIGINAL_OBJECT_READ_BYTES) {
                throw new IllegalArgumentException("Retained event stage exceeds its original object reservation");
            }
        }
    }

    /** Immutable bounded page in canonical stage digest order, not provider listing or current shard order. */
    record Page(String commitFingerprint, SourceRetentionIdentity base, CdcSourceIncarnation source,
            String stream, String checkpoint, List<Stage> stages, String nextStageSha256) {
        public Page {
            Sha256Digests.requireSha256(commitFingerprint, "original commit fingerprint");
            Objects.requireNonNull(base);
            Objects.requireNonNull(source);
            stages = List.copyOf(stages);
            if (stream == null || stream.isBlank() || checkpoint == null || checkpoint.isBlank()
                    || stages.size() > MAX_PAGE || nextStageSha256 == null) {
                throw new IllegalArgumentException("Invalid retained event page extent");
            }
            String previous = "";
            for (var stage : stages) {
                var shard = CdcEventIdentity.shardId(source, stage.topic(), stage.partition())
                        .toString().replace("-", "");
                if (stage.stageSha256().compareTo(previous) <= 0 || !stage.shardId().equals(shard)) {
                    throw new IllegalArgumentException("Original event page order or source shard differs");
                }
                previous = stage.stageSha256();
            }
            if (!nextStageSha256.isEmpty()
                    && (stages.isEmpty() || !Sha256Digests.equalSha256(nextStageSha256, previous))) {
                throw new IllegalArgumentException("Original event page cursor differs");
            }
        }

        /** Caller-provided exact original source, page cursor and metadata budget. */
        public void requireSelection(Selection selection, String after, int limit,
                NativeDatasetReadReceiptPort.ReadPlanningLimits limits) {
            limits.requireCurrent();
            requireIdentity(selection);
            requireCursor(after, limit);
            for (var stage : stages) {
                if (!Sha256Digests.equalSha256(stage.original().scopeSha256(),
                        selection.base().exactRevisionScopeSha256())) {
                    throw new IllegalArgumentException("Original event stage differs from its retained storage scope");
                }
            }
            if (CanonicalJsonMapper.writeValueAsStringUnchecked(this).getBytes(StandardCharsets.UTF_8).length
                    > limits.metadataBytes()) {
                throw new IllegalArgumentException("Retained event page exceeds the original metadata reservation");
            }
            limits.requireCurrent();
        }

        private void requireIdentity(Selection selection) {
            if (!Sha256Digests.equalSha256(commitFingerprint, selection.commitFingerprint())
                    || !base.equals(SourceRetentionIdentity.from(selection.base()))
                    || !source.equals(selection.source()) || !stream.equals(selection.stream())
                    || !checkpoint.equals(selection.checkpoint())) {
                throw new IllegalArgumentException("Retained event page differs from the frozen original selection");
            }
        }

        private void requireCursor(String after, int limit) {
            if (limit <= 0 || limit > MAX_PAGE || stages.size() > limit || after == null
                    || (!after.isEmpty() && !Sha256Digests.isSha256Hex(after))
                    || (!stages.isEmpty() && stages.get(0).stageSha256().compareTo(after) <= 0)
                    || (!nextStageSha256.isEmpty() && stages.size() != limit)) {
                throw new IllegalArgumentException("Retained event page differs from its original cursor");
            }
        }
    }

    /** Original catalog and retained snapshot transaction; no Native task is issued. */
    Page readRetainedEventStagePage(Selection selection, String afterStageSha256, int limit);

    /** Existing original Coordinator read owner supplies the authorized frozen selection and budget. */
    @Internal
    interface ReadPlanner {
        Page planRetainedRealtimeEventPage(ConnectorSession session, Selection selection,
                String afterStageSha256, int limit, NativeDatasetReadReceiptPort.ReadPlanningLimits limits);
    }
}
