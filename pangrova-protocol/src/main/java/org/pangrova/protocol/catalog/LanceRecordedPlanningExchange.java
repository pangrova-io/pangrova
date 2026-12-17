package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.util.Objects;

/** Carries only the authenticated original planning admission and exact source data, never provider credentials. */
@Internal
public final class LanceRecordedPlanningExchange {
    public static final String PATH = "/v1/internal/lance-recorded-planning-source";
    private static final int CONTROL_WIRE_BYTES = 65_536;

    private LanceRecordedPlanningExchange() {}

    /** Credential-free original planning metadata and immutable storage receipt roster. */
    public record Opened(ConnectorMaintenanceRun run, SourceTableKey key, TableIdentity table,
            CompactionPlan.Budget budget, byte[] catalog, byte[] security, long deadline,
            LanceOrdinaryRewriteGroup.Profile profile, byte[] seal, LanceOriginalSourceInventory inventory) {
        public Opened {
            Objects.requireNonNull(run);
            Objects.requireNonNull(key);
            Objects.requireNonNull(table);
            Objects.requireNonNull(budget);
            Objects.requireNonNull(profile);
            catalog = bounded(catalog, CONTROL_WIRE_BYTES);
            security = bounded(security, CONTROL_WIRE_BYTES);
            seal = bounded(seal, CONTROL_WIRE_BYTES);
            Objects.requireNonNull(inventory);
            if (deadline <= 0) throw new IllegalArgumentException("Invalid original planning deadline");
        }

        /** Only the Coordinator's exact authenticated journal lookup may populate this reply. */
        public static Opened from(CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile,
                LanceCompactionAuthority.AssignedPlanningSource original) {
            return new Opened(request.run(), request.key(), request.table(), request.budget(),
                    request.catalog().toByteArray(), request.security().toByteArray(), request.deadlineEpochMs(),
                    profile, original.seal().toByteArray(), LanceOriginalSourceInventory.from(original.source()));
        }

        @Override public byte[] catalog() { return catalog.clone(); }
        @Override public byte[] security() { return security.clone(); }
        @Override public byte[] seal() { return seal.clone(); }

        /** Reconstruct only the task already requested and sealed, never an unrelated source or role. */
        public Original reopen(LanceRecordedPlanningCommand locator) throws IOException {
            var binding = CatalogExecutionBinding.parseFrom(catalog);
            var policy = SecurityContext.parseFrom(security);
            var task = TaskAdmissionSealRequest.parseFrom(seal);
            requireCanonical(catalog, binding.toByteArray());
            requireCanonical(security, policy.toByteArray());
            requireCanonical(seal, task.toByteArray());
            var request = new CompactionPlanningRequest(run, key, table, budget, binding, policy, deadline);
            var retained = inventory.reopen(request);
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

    private static void requireCanonical(byte[] offered, byte[] canonical) {
        if (!java.util.Arrays.equals(offered, canonical)) {
            throw new IllegalArgumentException("Noncanonical original planning wire evidence");
        }
    }
}
