package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.enums.MaintenanceStageResultShape;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.UUID;

/** Bounded transfer of one settled rewrite group, over the already qualified private Worker channel. */
@Internal
public final class LanceFinalizationSettlementExchange {
    public static final String PATH = "/v1/internal/lance-finalization-settlement";
    public static final int MAX_FRAME_BYTES = 2 * 1024 * 1024;
    private static final int MAX_GROUPS_PER_PAGE = 256;

    private LanceFinalizationSettlementExchange() {}

    /** The page position is independent of the original plan's group ordinal. */
    public record Call(LanceCompactionFinalCommand locator, long page, int groupIndex) {
        public Call {
            Objects.requireNonNull(locator);
            if (page < 0 || groupIndex < 0 || groupIndex >= MAX_GROUPS_PER_PAGE) {
                throw new IllegalArgumentException("Invalid original settlement position");
            }
        }
    }

    /** Null stage denotes terminal and can only follow a full page, never an omitted group. */
    public record Reply(Call call, int groupsInPage, Stage stage) {
        public Reply {
            Objects.requireNonNull(call);
            if (stage == null ? groupsInPage != 0 || call.groupIndex() != 0
                    : groupsInPage <= call.groupIndex() || groupsInPage > MAX_GROUPS_PER_PAGE) {
                throw new IllegalArgumentException("Invalid settlement response position");
            }
        }

        public void requireOriginal(Call expected) throws IOException {
            if (!call.equals(expected)) throw new IOException("Returned settlement changed its original position");
        }
    }

    /** Explicit wire group scope, avoiding optional wrappers and arbitrary Java object decoding. */
    public record Group(long ordinal, String layout, String partition, Integer bucket, String inputInventorySha256,
            String inputReference, int inputFiles, long inputBytes, long workingSetBytes) {
        static Group from(CompactionPlan.Group original) {
            var scope = original.scope();
            Integer bucket = scope.bucket().isPresent() ? scope.bucket().getAsInt() : null;
            return new Group(original.ordinal(), scope.layoutFingerprint(), scope.partitionFingerprint(), bucket,
                    original.inputInventorySha256(), original.inputReference(), original.inputFiles(),
                    original.inputBytes(), original.workingSetBytes());
        }

        CompactionPlan.Group reopen() {
            var scope = new CompactionPlan.Scope(layout, partition,
                    bucket == null ? OptionalInt.empty() : OptionalInt.of(bucket));
            return new CompactionPlan.Group(ordinal, scope, inputInventorySha256, inputReference,
                    inputFiles, inputBytes, workingSetBytes);
        }
    }

    /** Only exact relative output revisions are transferred; no provider options, tokens or grants. */
    public record Stage(String admissionSha256, Group group, UUID attemptId, String outputInventorySha256,
            String resultReference, long outputBytes, List<byte[]> objects) {
        public Stage {
            Sha256Digests.requireSha256(admissionSha256, "original stage plan");
            Sha256Digests.requireSha256(outputInventorySha256, "original stage output inventory");
            Objects.requireNonNull(group).reopen();
            Objects.requireNonNull(attemptId);
            Objects.requireNonNull(resultReference);
            if (objects.size() < 2 || objects.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS + 1
                    || outputBytes <= 0) {
                throw new IllegalArgumentException("Original settlement lacks bounded stage objects");
            }
            int remaining = MAX_FRAME_BYTES / 2;
            for (var bytes : objects) {
                if (bytes.length == 0 || bytes.length > remaining) {
                    throw new IllegalArgumentException("Original settlement receipts exceed the frame budget");
                }
                remaining -= bytes.length;
            }
            objects = objects.stream().map(byte[]::clone).toList();
        }

        @Override public List<byte[]> objects() { return objects.stream().map(byte[]::clone).toList(); }

        /** Binds the exact durable output roster to its original plan and attempt. */
        public static Stage from(LanceCompactionAuthority.Admission admission, CompactionPlan.Group group,
                MaintenanceStageObjectAuthority.Settled settled) {
            var plan = admission.plan();
            var receipt = settled.receipt();
            var attempt = new CompactionStage.Attempt(plan, group, receipt.identity().attemptId());
            var wire = LanceCompactionAuthority.stageReadbackReceipts(admission, attempt, settled).stream()
                    .map(LanceReadObjectReceipt::toByteArray).toList();
            return new Stage(plan.identity().admissionSha256(), Group.from(group), attempt.attemptId(),
                    receipt.outputInventorySha256(), receipt.receiptReference(), receipt.outputBytes(), wire);
        }

        /** Rebuilds only the original admitted stage; the reply does not select the source or budget. */
        public Opened reopen(CompactionPlan original) throws IOException {
            if (!original.identity().admissionSha256().equals(admissionSha256)
                    || objects.size() > original.budget().maxOutputFilesPerGroup()
                    || outputBytes > original.budget().maxOutputBytesPerGroup()) {
                throw new IOException("Settlement response differs from the admitted plan or budget");
            }
            var attempt = new CompactionStage.Attempt(original, group.reopen(), attemptId);
            var outputs = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>(objects.size());
            for (var bytes : objects) {
                var wire = LanceReadObjectReceipt.parseFrom(bytes);
                if (!Arrays.equals(wire.toByteArray(), bytes)) throw new IOException("Noncanonical stage object");
                outputs.add(NativeDatasetReadReceiptCodec.decodeObject(original.table().location(), wire));
            }
            var receipt = new CompactionStage.Receipt(attempt.identity(), outputInventorySha256, resultReference,
                    outputs.size(), outputBytes);
            var settled = new MaintenanceStageObjectAuthority.Settled(receipt, outputs.get(0),
                    outputs.subList(1, outputs.size()), MaintenanceStageResultShape.DATA_AND_RESULT);
            return new Opened(attempt, settled);
        }
    }

    public record Opened(CompactionStage.Attempt attempt, MaintenanceStageObjectAuthority.Settled settled) {}
}
