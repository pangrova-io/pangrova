package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Internal admission port of the existing Paimon catalog for retained maintenance.
 * Inspecting the live source does not reserve objects, grant a physical write,
 * retain a snapshot after this call, or publish a new catalog pointer.
 */
@Internal
public interface PaimonCompactionAuthority {
    int MAX_ORIGINAL_MEMBERS_PER_PAGE = PaimonRetainedFileRead.MAX_BATCH;

    /** Exposes this private authority from the catalog assembly. */
    interface Provider {
        PaimonCompactionAuthority paimonCompactionAuthority();

        /** Independently supplied exact deployment role; the ordinary catalog installs none. */
        default MowQualification paimonMowCompactionQualification() { return MowQualification.NONE; }
        /** A separately verified immutable dynamic source; absence leaves this cohort unavailable. */
        default DynamicHashQualification paimonDynamicHashQualification() { return DynamicHashQualification.NONE; }

        /** Only a separately qualified original LOOKUP source can select the cohort. */
        default LookupMorQualification paimonLookupMorCompactionQualification() { return LookupMorQualification.NONE; }

    }

    @FunctionalInterface
    interface MowQualification {
        MowQualification NONE = (declaration, tenant) -> false;

        boolean qualifies(SourceCatalogDeclaration declaration, String tenant);
    }

    @FunctionalInterface
    interface DynamicHashQualification {
        DynamicHashQualification NONE = (declaration, publication) -> false;

        boolean qualifies(SourceCatalogDeclaration declaration, PaimonRetainedPublication publication);
    }

    @FunctionalInterface
    interface LookupMorQualification {
        LookupMorQualification NONE = (declaration, publication) -> false;

        boolean qualifies(SourceCatalogDeclaration declaration, PaimonRetainedPublication publication);
    }

    /** Observe the exact retained head under the original RUNNING maintenance lease. */
    Admission inspect(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

    /** Re-observe the original accepted source under the same live maintenance run.
     * The returned historical source supplies no retained read or write permission.
     */
    Admission reopen(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

    /** Record a single current original admission; no physical reservation or publication grant. */
    Recorded admit(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

    /** Recover the same recorded admission under its original live maintenance lease. */
    Recorded reopenRecorded(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

    /**
     * Observe one bounded page of exact original receipts under the same recorded maintenance
     * admission and live lease. These metadata identities allow replay of the original SDK
     * inventory; they grant neither a provider read/write lease nor publication rights.
     */
    List<CatalogObjectMembership.Receipt> originalMembers(Recorded recorded, long start, int limit);

    /** Exact immutable key lookup under the original maintenance admission, never discovery. */
    default Optional<CatalogObjectMembership.Receipt> originalMember(Recorded recorded, String uri) {
        throw new UnsupportedOperationException("Exact Paimon retained member lookup is unavailable");
    }

    /** Narrow Worker port: a plugin can only reopen its original issued request, never publish or admit. */
    @FunctionalInterface
    interface WorkerAccess {
        StageReservations openIssuedStage(TaskRequest request);
    }

    /** Host-only selection of the trusted deployment precedes this exact durable task lookup. */
    default StageReservations openIssuedStage(TaskRequest request) {
        throw new UnsupportedOperationException("Paimon physical stage authority is unavailable");
    }

    /** Read only the already selected source, not a caller-selected version or arbitrary table. */
    interface OriginalSource {
        Recorded recorded();
        void requireActive();
        List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit);

        /** Same original immutable inventory, without loading every ordinal into an SDK lookup map. */
        default Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
            throw new UnsupportedOperationException("Exact Paimon retained member lookup is unavailable");
        }
    }

    /**
     * Private host-owned reservation session for one durable original physical
     * compaction attempt. Implementations must fence each lifecycle mutation by
     * the exact original Worker issuance and live maintenance/task ownership.
     * An ordinary APPEND reservation session is not a compaction session.
     */
    interface StageReservations extends PaimonObjectReservationAuthority, OriginalSource {
        CompactionStage.Attempt attempt();

        /** One durable physical stage start; an uncertain or prior start must not be re-executed. */
        void beginStage();

        /** Retain only the exact independently verified output of this original attempt, not a drain proof. */
        void sealOutputs(CompactionStage.Receipt receipt, PaimonStageOutputCommitment outputs);
    }

    /** Reopen completed physical evidence only after the original full page chain has durably drained. */
    default CompletedStages completedStages(Recorded recorded) {
        throw new UnsupportedOperationException("Paimon completed physical stage authority is unavailable");
    }

    /** Read-only bounded original output recovery; does not create reservations or publish a snapshot. */
    interface CompletedStages {
        Recorded recorded();
        void requireActive();
        CompletedPage page(CompactionPlanPage expected);
        List<CompletedObject> outputs(CompactionStage.Attempt attempt, CompactionStage.Receipt receipt);
    }

    record CompletedPage(CompactionPlanPage page, List<CompactionStage.Attempt> attempts,
            List<CompactionStage.Receipt> receipts) {
        public CompletedPage {
            attempts = page.verifyIssued(attempts);
            receipts = page.verifyStaged(attempts, receipts);
        }
    }

    /** The original physical reservation, not a replacement or current-key observation. */
    record CompletedObject(PaimonStagedObject reservation, CatalogObjectMembership.ExactReceipt receipt) {
        public CompletedObject {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(receipt);
            if (!reservation.uri().equals(receipt.uri())
                    || !reservation.verified(receipt.revision(), receipt.sha256())
                            .equals(receipt.toMembershipReceipt(reservation.plan().root().scope()))) {
                throw new IllegalArgumentException("Paimon completed physical object differs from its reservation");
            }
        }
    }

    /** Original coordinator preparation authority, opened only after all independent Worker drains. */
    default Preparation prepare(Recorded recorded, PaimonCatalogFormat format) {
        throw new UnsupportedOperationException("Paimon compaction preparation authority is unavailable");
    }

    /** Records an independently rechecked SDK empty plan against its exact durable settled page. */
    default void completeNoRewrite(Recorded recorded, CompactionPlanPage empty) {
        throw new UnsupportedOperationException("Paimon no-rewrite terminal authority is unavailable");
    }

    /** Exact terminal replay of the original no-rewrite decision, with no physical publication. */
    default boolean noRewriteCompleted(Recorded recorded, CompactionPlanPage empty) {
        return false;
    }

    /** Exact terminal result recovery, never another SDK output attempt. */
    default Optional<PaimonRetainedPublication> published(Recorded recorded) {
        throw new UnsupportedOperationException("Paimon compaction publication recovery is unavailable");
    }

    interface Preparation extends PaimonObjectReservationAuthority {
        CompletedStages completed();
        Optional<PaimonCatalogProposal> restore();
        void begin();
        void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> members);
        /** Pointer and original terminal maintenance result must commit in the same transaction. */
        PaimonRetainedPublication publish(PaimonCatalogProposal proposal);
    }

    /** Compare only the observed accepted publication; never a mutable filesystem latest snapshot. */
    static TableVersionToken version(PaimonRetainedPublication publication) {
        return TableVersionToken.of("PAIMON", publication.reference().readIdentity(),
                publication.requestSha256(), publication.membershipSha256(),
                Long.toString(publication.memberCount()));
    }

    /**
     * Extract only the indexed immutable publication locator from the format-owned token.
     * The authority must reconstruct and compare the entire token against accepted evidence.
     */
    static UUID retainedRevision(String version) {
        String[] parts = version.split(":", -1);
        if (parts.length != 6) {
            throw new IllegalArgumentException("Expected an exact retained Paimon maintenance token");
        }
        return PaimonRetainedPublication.Reference.revisionFromReadIdentity(
                String.join(":", parts[0], parts[1], parts[2]));
    }

    /**
     * A transaction-local observation returned by the host. It is not a durable
     * owner or worker task authorization; those require separate admission and receipts.
     */
    record Admission(SourceTableKey key, String principal, ConnectorMaintenanceRun run,
            PaimonAcceptedRequest source, PaimonInitialSchema seed, SourceCatalogDeclaration declaration) {
        private static final int MAX_IDENTITY_BYTES = 8192;

        /** Verifies the exact accepted source identity before returning the observation. */
        public Admission {
            Objects.requireNonNull(key);
            Objects.requireNonNull(principal);
            Objects.requireNonNull(run);
            Objects.requireNonNull(source);
            Objects.requireNonNull(seed);
            Objects.requireNonNull(declaration);
            var publication = source.accepted();
            var root = publication.root();
            if (!key.tenant().equals(root.tenant()) || !key.table().schema().equals(root.schema())
                    || !key.table().table().equals(root.table())
                    || !declaration.deployment().equals(root.deployment())
                    || !"paimon".equals(declaration.provider())
                    || !ManagedPaimonCatalogProperties.usesMeta(declaration.properties())
                    || !seed.fingerprint().equals(root.schemaFingerprint())
                    || !version(publication).token().equals(run.versionBefore())) {
                throw new IllegalArgumentException("Paimon compaction admission differs from the retained head");
            }
        }

        /** Format-owned immutable owner identity. This is a locator, not a physical write permit. */
        public String fingerprint() {
            var accepted = publication();
            var root = accepted.root();
            var digest = Sha256Digests.sha256();
            for (String field : List.of("pangrova-paimon-compaction-admission-v1",
                    run.runId().toString(), run.tableId().toString(), principal, run.holder(),
                    Long.toString(run.epoch()), run.versionBefore(),
                    root.deployment().catalog(), root.deployment().incarnation(),
                    Long.toString(root.deployment().revision()), root.tenant(), root.tableUuid().toString(),
                    root.branch(), root.schema(), root.table(), root.scope().namespaceId(),
                    root.scope().tableRoot(), Long.toString(root.schemaId()), root.schemaFingerprint(),
                    accepted.revision().toString(), Long.toString(accepted.snapshot()), accepted.fingerprint(),
                    accepted.requestSha256(), accepted.membershipSha256(), Long.toString(accepted.memberCount()))) {
                byte[] bytes = field.getBytes(StandardCharsets.UTF_8);
                if (field.isBlank() || bytes.length > MAX_IDENTITY_BYTES || field.indexOf('\0') >= 0
                        || !StandardCharsets.UTF_8.newEncoder().canEncode(field)) {
                    throw new IllegalArgumentException("Invalid Paimon original maintenance identity");
                }
                digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
                digest.update(bytes);
            }
            return HexFormat.of().formatHex(digest.digest());
        }

        /** The exact accepted source and original immutable SDK request form one observation. */
        public PaimonRetainedPublication publication() {
            return source.accepted();
        }
    }

    /** Original immutable durable admission and database observation time; carries no write capability. */
    record Recorded(Admission admission, Instant admittedAt) {
        public Recorded {
            Objects.requireNonNull(admission);
            Objects.requireNonNull(admittedAt);
        }
    }
}
