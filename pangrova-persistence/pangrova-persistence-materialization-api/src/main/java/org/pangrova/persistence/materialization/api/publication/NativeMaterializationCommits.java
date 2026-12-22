package org.pangrova.persistence.materialization.api.publication;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.BaseEvidence;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.materialization.api.domain.ReaderId;

import java.time.Instant;
import java.util.Optional;

/** Read-only observations of the existing native write journal and its durable materialization capture. */
@Internal
public interface NativeMaterializationCommits {
    /** One original capture from the commit transaction, not a reconstructed result from the current table. */
    record Capture(String tenant, String catalog, String table, String fingerprint, String manifestSha256,
            Instant committedAt, long publishedVersion) {
        private static final String FORMAT = "native-commit-v1";

        public boolean belongsTo(RefreshAttempt attempt) {
            var candidate = attempt.candidateTable();
            return tenant.equals(attempt.object().tenant().value()) && catalog.equals(candidate.catalog())
                    && table.equals(candidate.schema() + '.' + candidate.table());
        }

        /** The current capture schema does not attest the connector id; callers supply it separately. */
        public CommitEvidence evidence(String connectorId) {
            return new CommitEvidence(connectorId, fingerprint, manifestSha256, FORMAT, committedAt);
        }

        /** Compare every evidence field actually recorded by the native capture. */
        public boolean matches(CommitEvidence supplied) {
            return FORMAT.equals(supplied.formatVersion()) && fingerprint.equals(supplied.commitFingerprint())
                    && manifestSha256.equals(supplied.manifestHash()) && committedAt.equals(supplied.committedAt());
        }
    }

    /** The execution anchor is the durable query identifier; no later attempt can be substituted. */
    Optional<Capture> capture(String anchor);

    /** Reopens the published head's original allocation and capture. Unproven bases stay absent. */
    Optional<BaseEvidence> publishedBase(Generation base);

    /** The original exact output of a published or retired generation held by this active query.
     * Unqualified ordinary publications remain outside this original plan-admission contract.
     */
    Optional<BaseEvidence> pinnedPublication(PublishedMaterialization publication, ReaderId reader, String owner);

    /** Original atomic capture and its producing generation owner; no source selection or authority in isolation. */
    record GenerationOutput(java.util.UUID attemptId, String connectorId, long version, String fingerprint,
            String manifestSha256, Optional<PhysicalIdentity> physicalIdentity) {
        public GenerationOutput {
            java.util.Objects.requireNonNull(physicalIdentity, "physicalIdentity");
        }

        /** Bind the immutable capture to its exact generation and physical table. */
        public RetainedGenerationOutput.Receipt receipt(GenerationId generation, PhysicalTableRef table) {
            return new RetainedGenerationOutput.Receipt(
                    new org.pangrova.connector.api.metadata.table.SchemaTableName(table.schema(), table.table()),
                    version, fingerprint, manifestSha256,
                    org.pangrova.connector.api.index.SnapshotPinOwner.forMaterializationGeneration(
                            generation.value(), attemptId));
        }
    }

    /** Original durable output for a still-held published or retired generation. */
    Optional<GenerationOutput> pinnedGenerationOutput(PublishedMaterialization publication, ReaderId reader,
            String owner);

    /** Original output for a generation being collected under the existing no-reader decision. */
    Optional<GenerationOutput> generationOutput(Generation generation);

    /** True only for an unused reserved candidate created during the original fenced attempt. */
    boolean unusedCandidate(Generation generation, Instant registeredAt, String creator);

    /** Only a positive abort or independent evidence of absence may settle an uncaptured write. */
    Optional<String> journalState(String anchor);
}
