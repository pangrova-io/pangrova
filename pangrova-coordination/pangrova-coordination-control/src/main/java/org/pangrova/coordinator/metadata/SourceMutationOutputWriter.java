package org.pangrova.coordinator.metadata;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.SourceMutationEvidence;
import org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority;
import org.pangrova.protocol.catalog.SourceRowDeletionAuthority;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority.Issued;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** One immutable output lifecycle for schema and inline-row mutations. */
final class SourceMutationOutputWriter {
    private final OutputPlan plan;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;
    private final Runnable checkpoint;

    private SourceMutationOutputWriter(OutputPlan plan, ObjectStoreAccessor storage,
            ObjectLocation location, Runnable checkpoint) {
        this.plan = Objects.requireNonNull(plan);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        this.checkpoint = Objects.requireNonNull(checkpoint);
    }

    static SourceMutationOutputWriter schema(SourceSchemaMutationAuthority authority,
            SourceSchemaEvolutionIntent intent, Issued original, ObjectStoreAccessor storage,
            ObjectLocation location, Runnable checkpoint) {
        return new SourceMutationOutputWriter(new SchemaPlan(authority, intent, original),
                storage, location, checkpoint);
    }

    static SourceMutationOutputWriter row(SourceRowDeletionAuthority authority,
            SourceRowDeletionIntent intent, SourceRowDeletionAuthority.Issued original,
            ObjectStoreAccessor storage, ObjectLocation location, Runnable checkpoint) {
        return new SourceMutationOutputWriter(new RowPlan(authority, intent, original),
                storage, location, checkpoint);
    }

    static SourceMutationOutputWriter event(SourceRealtimeEventInitializationAuthority authority,
            SourceRealtimeEventInitializationIntent intent, SourceMutationEvidence.Issuance original,
            ObjectStoreAccessor storage, ObjectLocation location, Runnable checkpoint) {
        return new SourceMutationOutputWriter(new EventPlan(authority, intent, original),
                storage, location, checkpoint);
    }

    private interface OutputPlan {
        SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind);
        Optional<SourceMutationOutput.Recorded> inspect(SourceMutationOutput output);
        SourceMutationOutput.Recorded reserve(SourceMutationOutput output);
        void start(SourceMutationOutput output);
        void acknowledge(SourceMutationOutput output, ExactObjectRevision revision);
        ExactObjectRevision acknowledged(SourceMutationOutput output);
        ExactReceipt confirm(SourceMutationOutput output, ExactObjectRevision revision, String digest);
    }

    private record SchemaPlan(SourceSchemaMutationAuthority authority, SourceSchemaEvolutionIntent intent,
            Issued original) implements OutputPlan {
        @Override public SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind) {
            return SourceMutationOutput.frozenSchema(original, kind);
        }
        @Override public Optional<SourceMutationOutput.Recorded> inspect(SourceMutationOutput output) {
            return authority.inspectSchemaOutput(intent, original, output);
        }
        @Override public SourceMutationOutput.Recorded reserve(SourceMutationOutput output) {
            return authority.reserveSchemaOutput(intent, original, output);
        }
        @Override public void start(SourceMutationOutput output) {
            authority.startSchemaOutput(intent, original, output);
        }
        @Override public void acknowledge(SourceMutationOutput output, ExactObjectRevision revision) {
            authority.acknowledgeSchemaOutput(intent, original, output, revision);
        }
        @Override public ExactObjectRevision acknowledged(SourceMutationOutput output) {
            return authority.acknowledgedSchemaOutput(intent, original, output);
        }
        @Override public ExactReceipt confirm(SourceMutationOutput output, ExactObjectRevision revision, String digest) {
            return authority.confirmSchemaOutput(intent, original, output, revision, digest);
        }
    }

    private record RowPlan(SourceRowDeletionAuthority authority, SourceRowDeletionIntent intent,
            SourceRowDeletionAuthority.Issued original) implements OutputPlan {
        @Override public SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind) {
            return SourceMutationOutput.frozenRowDeletion(
                    original.reservation(), original.request(), original.joined().orElseThrow(), kind);
        }
        @Override public Optional<SourceMutationOutput.Recorded> inspect(SourceMutationOutput output) {
            return authority.inspectRowOutput(intent, original, output);
        }
        @Override public SourceMutationOutput.Recorded reserve(SourceMutationOutput output) {
            return authority.reserveRowOutput(intent, original, output);
        }
        @Override public void start(SourceMutationOutput output) {
            authority.startRowOutput(intent, original, output);
        }
        @Override public void acknowledge(SourceMutationOutput output, ExactObjectRevision revision) {
            authority.acknowledgeRowOutput(intent, original, output, revision);
        }
        @Override public ExactObjectRevision acknowledged(SourceMutationOutput output) {
            return authority.acknowledgedRowOutput(intent, original, output);
        }
        @Override public ExactReceipt confirm(SourceMutationOutput output, ExactObjectRevision revision, String digest) {
            return authority.confirmRowOutput(intent, original, output, revision, digest);
        }
    }

    private record EventPlan(SourceRealtimeEventInitializationAuthority authority,
            SourceRealtimeEventInitializationIntent intent, SourceMutationEvidence.Issuance original)
            implements OutputPlan {
        @Override public SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind) {
            return original.frozenEventOutput(kind);
        }
        @Override public Optional<SourceMutationOutput.Recorded> inspect(SourceMutationOutput output) {
            return authority.inspectRealtimeOutput(intent, original, output);
        }
        @Override public SourceMutationOutput.Recorded reserve(SourceMutationOutput output) {
            return authority.reserveRealtimeOutput(intent, original, output);
        }
        @Override public void start(SourceMutationOutput output) {
            authority.startRealtimeOutput(intent, original, output);
        }
        @Override public void acknowledge(SourceMutationOutput output, ExactObjectRevision revision) {
            authority.acknowledgeRealtimeOutput(intent, original, output, revision);
        }
        @Override public ExactObjectRevision acknowledged(SourceMutationOutput output) {
            return authority.acknowledgedRealtimeOutput(intent, original, output);
        }
        @Override public ExactReceipt confirm(SourceMutationOutput output, ExactObjectRevision revision,
                String digest) {
            return authority.confirmRealtimeOutput(intent, original, output, revision, digest);
        }
    }

    record Outputs(ExactReceipt manifest, ExactReceipt transaction, Optional<ExactReceipt> data) {}

    Outputs stage() throws IOException {
        // The official SDK transaction is persisted before the newly prepared immutable manifest.
        var data = plan instanceof SchemaPlan schema && schema.original().request().hasChangeColumnType()
                ? Optional.of(stage(SourceMutationOutputKind.DATA)) : Optional.<ExactReceipt>empty();
        var transaction = stage(SourceMutationOutputKind.TRANSACTION);
        var manifest = stage(SourceMutationOutputKind.MANIFEST);
        return new Outputs(manifest, transaction, data);
    }

    private ExactReceipt stage(SourceMutationOutputKind kind) throws IOException {
        var frozen = plan.frozen(kind);
        var output = frozen.output();
        var target = new ReservedObjectTransfer.Intent(output.target(), output.sha256());
        if (!storage.supportsExactVersionReads()
                || !target.target().equals(location.exactTarget(output.relativePath(), output.target().sizeBytes()))) {
            throw new IllegalArgumentException("Mutation storage route differs from original candidate");
        }
        checkpoint.run();
        var prior = plan.inspect(output);
        if (prior.isEmpty()) {
            if (!target.equals(ReservedObjectTransfer.preflight(storage, location, output.relativePath(),
                    output.target().sizeBytes(), output.sha256()))) {
                throw new IllegalArgumentException("Mutation output differs from its admitted provider route");
            }
        }
        var recorded = prior.orElseGet(() -> plan.reserve(output));
        if (!recorded.output().equals(output)) {
            throw new IllegalStateException("Catalog did not retain the original mutation output");
        }
        var reservation = new Reservation(output, target);
        var verified = switch (recorded.state()) {
            case RESERVED -> submit(frozen, reservation);
            case STARTED -> throw new IllegalStateException(
                    "Original mutation output outcome unknown; no resubmission");
            case ACKNOWLEDGED, VERIFIED -> ReservedObjectTransfer.recoverAcknowledged(
                    storage, location, output.relativePath(), reservation);
        };
        return output.verified(verified.revision(), verified.sha256());
    }

    private ReservedObjectTransfer.Verified submit(SourceMutationOutput.Frozen frozen, Reservation reservation)
            throws IOException {
        try (var stream = frozen.bytes().newInput()) {
            return ReservedObjectTransfer.submit(storage, location, frozen.output().relativePath(), reservation,
                    stream, "application/octet-stream");
        }
    }

    private final class Reservation implements ReservedObjectTransfer.OriginalReservation {
        private final SourceMutationOutput output;
        private final ReservedObjectTransfer.Intent target;

        private Reservation(SourceMutationOutput output, ReservedObjectTransfer.Intent target) {
            this.output = output;
            this.target = target;
        }

        @Override public ReservedObjectTransfer.Intent intent() { return target; }

        @Override public void requireCurrent() { checkpoint.run(); }

        @Override public void start() {
            plan.start(output);
        }

        @Override public void acknowledge(ExactObjectRevision revision) {
            plan.acknowledge(output, revision);
        }

        @Override public ExactObjectRevision acknowledged() {
            return plan.acknowledged(output);
        }

        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
            var receipt = plan.confirm(output, revision, digest);
            return new ReservedObjectTransfer.Verified(receipt.revision(), receipt.sha256());
        }
    }
}
