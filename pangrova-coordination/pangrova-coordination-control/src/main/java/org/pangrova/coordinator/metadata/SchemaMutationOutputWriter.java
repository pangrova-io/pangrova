package org.pangrova.coordinator.metadata;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority.Issued;

import java.io.IOException;
import java.util.Objects;

/** Metadata-only transfer, borrowing the existing provider and catalog authorities. */
final class SchemaMutationOutputWriter {
    private final SourceSchemaMutationAuthority authority;
    private final SourceSchemaEvolutionIntent intent;
    private final Issued original;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;
    private final Runnable checkpoint;

    SchemaMutationOutputWriter(SourceSchemaMutationAuthority authority, SourceSchemaEvolutionIntent intent,
            Issued original, ObjectStoreAccessor storage, ObjectLocation location, Runnable checkpoint) {
        this.authority = Objects.requireNonNull(authority);
        this.intent = Objects.requireNonNull(intent);
        this.original = Objects.requireNonNull(original);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        this.checkpoint = Objects.requireNonNull(checkpoint);
    }

    record Outputs(ExactReceipt manifest, ExactReceipt transaction) {}

    Outputs stage() throws IOException {
        // The official SDK transaction is persisted before the newly prepared immutable manifest.
        var transaction = stage(SourceMutationOutput.Kind.TRANSACTION);
        var manifest = stage(SourceMutationOutput.Kind.MANIFEST);
        return new Outputs(manifest, transaction);
    }

    private ExactReceipt stage(SourceMutationOutput.Kind kind) throws IOException {
        var output = SourceMutationOutput.expected(original, kind);
        var target = new ReservedObjectTransfer.Intent(output.target(), output.sha256());
        if (!storage.supportsExactVersionReads()
                || !target.target().equals(location.exactTarget(output.relativePath(), output.target().sizeBytes()))) {
            throw new IllegalArgumentException("Mutation storage route differs from original candidate");
        }
        checkpoint.run();
        var prior = authority.inspectSchemaOutput(intent, original, output);
        if (prior.isEmpty()) {
            if (!target.equals(ReservedObjectTransfer.preflight(storage, location, output.relativePath(),
                    output.target().sizeBytes(), output.sha256()))) {
                throw new IllegalArgumentException("Mutation output differs from its admitted provider route");
            }
        }
        var recorded = prior.orElseGet(() -> authority.reserveSchemaOutput(intent, original, output));
        if (!recorded.output().equals(output)) {
            throw new IllegalStateException("Catalog did not retain the original mutation output");
        }
        var reservation = new Reservation(output, target);
        var verified = switch (recorded.state()) {
            case RESERVED -> submit(output, reservation);
            case STARTED -> throw new IllegalStateException(
                    "Original mutation output outcome unknown; no resubmission");
            case ACKNOWLEDGED, VERIFIED -> ReservedObjectTransfer.recoverAcknowledged(
                    storage, location, output.relativePath(), reservation);
        };
        return output.verified(verified.revision(), verified.sha256());
    }

    private ReservedObjectTransfer.Verified submit(SourceMutationOutput output, Reservation reservation)
            throws IOException {
        var result = original.joined().orElseThrow();
        var bytes = output.kind() == SourceMutationOutput.Kind.MANIFEST
                ? result.getCandidate().getCandidateManifestBytes() : result.getTransactionBytes();
        try (var stream = bytes.newInput()) {
            return ReservedObjectTransfer.submit(storage, location, output.relativePath(), reservation,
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
            authority.startSchemaOutput(intent, original, output);
        }

        @Override public void acknowledge(ExactObjectRevision revision) {
            authority.acknowledgeSchemaOutput(intent, original, output, revision);
        }

        @Override public ExactObjectRevision acknowledged() {
            return authority.acknowledgedSchemaOutput(intent, original, output);
        }

        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
            var receipt = authority.confirmSchemaOutput(intent, original, output, revision, digest);
            return new ReservedObjectTransfer.Verified(receipt.revision(), receipt.sha256());
        }
    }
}
