package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Carries only the authenticated original planning admission and exact source data, never provider credentials. */
@Internal
public final class LanceRecordedPlanningExchange {
    public static final String PATH = "/v1/internal/lance-recorded-planning-source";
    private static final int SOURCE_WIRE_BYTES = CompactionStageFrames.MAX_COMMAND_BYTES;
    private static final int CONTROL_WIRE_BYTES = 65_536;

    private LanceRecordedPlanningExchange() {}

    /** Credential-free original planning metadata and immutable storage receipt roster. */
    public record Opened(ConnectorMaintenanceRun run, SourceTableKey key, TableIdentity table,
            CompactionPlan.Budget budget, byte[] catalog, byte[] security, long deadline,
            LanceOrdinaryRewriteGroup.Profile profile, byte[] seal, byte[] accepted,
            List<byte[]> receipts, String membershipSha256) {
        public Opened {
            Objects.requireNonNull(run);
            Objects.requireNonNull(key);
            Objects.requireNonNull(table);
            Objects.requireNonNull(budget);
            Objects.requireNonNull(profile);
            catalog = bounded(catalog, CONTROL_WIRE_BYTES);
            security = bounded(security, CONTROL_WIRE_BYTES);
            seal = bounded(seal, CONTROL_WIRE_BYTES);
            accepted = bounded(accepted, SOURCE_WIRE_BYTES);
            receipts = boundedReceipts(receipts);
            Sha256Digests.requireSha256(membershipSha256, "original Lance planning source");
            if (deadline <= 0) throw new IllegalArgumentException("Invalid original planning deadline");
        }

        /** Only the Coordinator's exact authenticated journal lookup may populate this reply. */
        public static Opened from(CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile,
                LanceCompactionAuthority.AssignedPlanningSource original) {
            var source = original.source();
            return new Opened(request.run(), request.key(), request.table(), request.budget(),
                    request.catalog().toByteArray(), request.security().toByteArray(), request.deadlineEpochMs(),
                    profile, original.seal().toByteArray(), source.accepted().toByteArray(),
                    source.orderedReceipts().stream().map(LanceReadObjectReceipt::toByteArray).toList(),
                    source.completeMembershipSha256());
        }

        @Override public byte[] catalog() { return catalog.clone(); }
        @Override public byte[] security() { return security.clone(); }
        @Override public byte[] seal() { return seal.clone(); }
        @Override public byte[] accepted() { return accepted.clone(); }
        @Override public List<byte[]> receipts() { return receipts.stream().map(byte[]::clone).toList(); }

        /** Reconstruct only the task already requested and sealed, never an unrelated source or role. */
        public Original reopen(LanceRecordedPlanningCommand locator) throws IOException {
            var binding = CatalogExecutionBinding.parseFrom(catalog);
            var policy = SecurityContext.parseFrom(security);
            var source = AcceptedSourceSnapshotRef.parseFrom(accepted);
            var task = TaskAdmissionSealRequest.parseFrom(seal);
            requireCanonical(catalog, binding.toByteArray());
            requireCanonical(security, policy.toByteArray());
            requireCanonical(accepted, source.toByteArray());
            requireCanonical(seal, task.toByteArray());
            var request = new CompactionPlanningRequest(run, key, table, budget, binding, policy, deadline);
            var snapshot = SourceSnapshotCodec.decode(source, binding);
            var exact = new ArrayList<CatalogObjectMembership.ExactReceipt>(receipts.size());
            for (var bytes : receipts) {
                var receipt = LanceReadObjectReceipt.parseFrom(bytes);
                requireCanonical(bytes, receipt.toByteArray());
                exact.add(NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), receipt));
            }
            var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), exact.get(0),
                    exact.size() - 1, membershipSha256);
            var retained = LanceCompactionAuthority.StageSource.complete(snapshot, request, closure,
                    exact.subList(1, exact.size()));
            locator.requireOriginal(request, retained, profile);
            locator.requireSeal(task, deadline);
            return new Original(request, profile, retained, task);
        }
    }

    /** Decode result still requires the transport peer's independent live registration check. */
    public record Original(CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile,
            LanceCompactionAuthority.StageSource source, TaskAdmissionSealRequest seal) {}

    private static byte[] bounded(byte[] value, int limit) {
        if (value == null || value.length == 0 || value.length > limit) {
            throw new IllegalArgumentException("Original planning proof exceeds its wire bound");
        }
        return value.clone();
    }

    private static List<byte[]> boundedReceipts(List<byte[]> values) {
        var snapshot = List.copyOf(values);
        if (snapshot.size() < 2 || snapshot.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS + 1) {
            throw new IllegalArgumentException("Original planning receipts exceed their count bound");
        }
        var answer = new ArrayList<byte[]>(snapshot.size());
        int remaining = SOURCE_WIRE_BYTES;
        for (var bytes : snapshot) {
            answer.add(bounded(bytes, remaining));
            remaining -= bytes.length;
        }
        return List.copyOf(answer);
    }

    private static void requireCanonical(byte[] offered, byte[] canonical) {
        if (!java.util.Arrays.equals(offered, canonical)) {
            throw new IllegalArgumentException("Noncanonical original planning wire evidence");
        }
    }
}
