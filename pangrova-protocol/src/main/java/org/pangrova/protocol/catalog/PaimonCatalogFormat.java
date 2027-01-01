package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.types.value.TypedRow;
import org.pangrova.protocol.catalog.enums.PaimonLookupChangeKind;
import org.pangrova.protocol.maintenance.CompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;
import java.util.function.Consumer;

/** Internal bundled format SPI. The host owns journals/authorization; the implementation alone knows the SDK. */
@Internal
public interface PaimonCatalogFormat extends CompactionCatalogFormat<PaimonCompactionAuthority.WorkerAccess>,
        RecordedCompactionPlanningFactory<PaimonCompactionAuthority.Provider> {
    /** Recover only the originally issued plan and its exact settled pages. */
    CompactionMaintenance.Publication recoverCompaction(CompactionPlanningRequest request,
            PaimonCompactionAuthority.Provider provider, Map<String, String> resolved, CompactionPlan plan,
            CompactionMaintenance.SettlementSource settlements, Runnable checkpoint);

    @Override default boolean supportsWorkerCompaction(SourceCatalogDeclaration declaration,
            TaskRequest request, CompactionStageCodec.Work work,
            long spoolLimit) {
        return false;
    }

    /** Independent pre-qualified MOW maintenance role; never implied by the ordinary Paimon role. */
    default CompactionCatalogFormat<PaimonCompactionAuthority.WorkerAccess> withMowCompaction() {
        throw new UnsupportedOperationException("Paimon deployment has no qualified MOW maintenance role");
    }

    /** Independent, default-closed dynamic hash maintenance role. */
    default PaimonCatalogFormat withDynamicHashCompaction() {
        throw new UnsupportedOperationException("Paimon deployment has no qualified dynamic hash maintenance role");
    }

    /** Independent LOOKUP maintenance role; provisioning never comes from task or table options. */
    default PaimonCatalogFormat withLookupMorCompaction() {
        throw new UnsupportedOperationException("Paimon deployment has no qualified LOOKUP MOR maintenance role");
    }

    /** Immutable projection of the already locked and authenticated journal, never client-supplied authority. */
    record JournalIntent(String tableName, String writeMode, long baseSnapshotId, byte[] outputWire,
            String commitFingerprint, boolean ordinary) {
        public JournalIntent {
            Objects.requireNonNull(tableName);
            Objects.requireNonNull(writeMode);
            Objects.requireNonNull(outputWire);
            if (baseSnapshotId < -1 || outputWire.length == 0 || !Sha256Digests.isSha256Hex(commitFingerprint)) {
                throw new IllegalArgumentException("Invalid Paimon journal target");
            }
            outputWire = outputWire.clone();
        }

        @Override public byte[] outputWire() { return outputWire.clone(); }
    }

    PaimonInitialSchema initialSchema(ConnectorTableMetadata definition, String tableRoot);

    /** Decode only the exact retained declaration. No table opening, data access or snapshot selection. */
    ConnectorTableMetadata describeUnpublished(PaimonRetainedPublication.Root root, PaimonInitialSchema seed);

    /** Generate a successor for an unpublished ordinary fixed primary-key declaration only. */
    PaimonInitialSchema addUnpublishedBigint(PaimonRetainedPublication.Root root, PaimonInitialSchema current,
            String column);

    /** The installed format validates the exact typed original SDK compact request before catalog publication. */
    default void verifyCompactionProposal(PaimonCompactionAuthority.Recorded recorded, PaimonCatalogProposal proposal) {
        throw new UnsupportedOperationException("Paimon compact proposal is not supported by this format");
    }

    /**
     * Reconstruct the original SDK metadata proposal; only the host-issued
     * exact original source and one-shot preparation port may perform work.
     */
    default PaimonRetainedPublication prepareRecoveredCompaction(CompactionPlan plan,
            PaimonCompactionAuthority.OriginalSource source, PaimonCompactionAuthority.Preparation preparation,
            Map<String, String> resolvedCatalog, Runnable checkpoint) throws Exception {
        throw new UnsupportedOperationException("Paimon metadata-only compaction recovery is unavailable");
    }

    /** Exact stage resources for a host-resolved catalog deployment. Does not grant dispatch or publication. */
    /** Metadata recovery after the original settled Worker drain. Ordinary roles stay unchanged. */
    default PaimonRetainedPublication prepareRecoveredCompaction(CompactionPlan plan,
            PaimonCompactionAuthority.OriginalSource source, PaimonCompactionAuthority.Preparation preparation,
            Map<String, String> resolvedCatalog, boolean qualifiedMow, Runnable checkpoint) throws Exception {
        if (qualifiedMow) throw new UnsupportedOperationException("No independent MOW recovery format role");
        return prepareRecoveredCompaction(plan, source, preparation, resolvedCatalog, checkpoint);
    }

    @Override default CompactionWorkerResources workerCompactionResources(SourceCatalogDeclaration declaration,
            String tenant, Map<String, String> resolvedCatalog, PaimonCompactionAuthority.WorkerAccess authority,
            Path drafts, long fileLimit, long spoolLimit) {
        throw new UnsupportedOperationException("Paimon Worker compaction is unavailable");
    }

    /** Pure route proof; no provider is opened for metadata admission or transactional checks. */
    CatalogObjectMembership.Scope scope(Map<String, String> catalog, String tableRoot);

    /** Build the existing canonical journaled output handle from an authoritative SDK seed and selected head. */
    byte[] planOutput(SourceCatalogDeclaration declaration, PaimonAppendSelection selection);

    /** Check ordinary connector output against authoritative metadata, preserving its original allocation. */
    void requireOriginalOutput(SourceCatalogDeclaration declaration, PaimonAppendSelection selection,
            org.pangrova.protocol.v2.WriteOutputBinding original);

    /** The original output must describe the SDK row declaration that the authoritative seed actually contains. */
    void requireSeedOutput(JournalIntent intent, PaimonInitialSchema seed);

    /** The exact installed format may require a single original writer for its selected immutable seed. */
    default boolean requiresSingleIssuedWriter(PaimonInitialSchema seed) { return false; }

    /** Allocate the actual bound original NETWORK request against the selected authoritative parent and seed. */
    OriginalSdkWriteAdmission.PaimonAppend allocateWorker(org.pangrova.protocol.v2.TaskRequest request,
            SourceCatalogDeclaration declaration, PaimonAppendSelection selection);

    /** Pure recognition of the private authoritative connector handle; no mutable catalog or filesystem I/O. */
    boolean isIssuedWorkerAppend(org.pangrova.protocol.v2.TaskRequest request);

    /** Exact SDK-owned write resources for the original task, checked by the existing durable authority. */
    record WorkerAppendResources(
            ConnectorOutputTableHandle outputHandle,
            List<String> columns,
            ConnectorPageSinkProvider pageSinkProvider) {
        public WorkerAppendResources {
            Objects.requireNonNull(outputHandle);
            columns = List.copyOf(columns);
            Objects.requireNonNull(pageSinkProvider);
        }
    }

    /** Reconstruct a retained original task from its canonical output handle; no current head selection. */
    default OriginalSdkWriteAdmission.PaimonAppend reopenWorkerAdmission(org.pangrova.protocol.v2.TaskRequest request,
            SourceCatalogDeclaration declaration) {
        throw new UnsupportedOperationException("Original Paimon task reopening is unavailable");
    }

    WorkerAppendResources workerAppendResources(org.pangrova.protocol.v2.TaskRequest request,
            SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            ConnectorSession session, PaimonTaskReadAccess authority,
            Path drafts, long spoolLimit);

    void verifyPlannedAppend(JournalIntent intent, SourceCatalogDeclaration declaration,
            PaimonRetainedPublication.Root root, java.util.UUID revision, long snapshot);

    void verifyTarget(JournalIntent intent, PaimonCatalogProposal proposal, SourceCatalogDeclaration declaration,
            long schemaId, String schemaFingerprint, java.util.Optional<PaimonAcceptedRequest> originalParent);

    @FunctionalInterface
    interface Publisher {
        boolean publish(PaimonCatalogCommit request);
    }

    void append(PaimonStagedObject.Plan plan, PaimonInitialSchema seed, Iterator<TypedRow> rows,
            PaimonAppendAuthority authority, Map<String, String> resolvedCatalog, Path drafts, Publisher publisher)
            throws Exception;

    /** Verify the elected SDK messages and read back exact acknowledged versions without staging new objects. */
    void verifyIssuedAppend(OriginalSdkWriteIssuance winner, byte[] receipt, Map<String, String> resolvedCatalog,
            Runnable checkpoint) throws java.io.IOException;

    /** Reclaim only the exact independently elected rejected INSERT object versions after original owner drain. */
    default void reclaimRejectedIssuedAppend(OriginalSdkWriteIssuance winner, byte[] receipt,
            Map<String,String> resolvedCatalog, Runnable checkpoint) throws java.io.IOException {
        throw new UnsupportedOperationException("Original rejected Paimon object retirement is not installed");
    }

    void appendIssued(PaimonStagedObject.Plan plan, PaimonInitialSchema seed, PaimonAppendAuthority authority,
            Map<String, String> resolvedCatalog, Path drafts, Publisher publisher) throws Exception;

    boolean retry(PaimonStagedObject.Plan plan, java.util.Optional<PaimonAcceptedRequest> originalParent,
            PaimonAppendAuthority.Preparations authority, Publisher publisher)
            throws Exception;

    /** Pure selected declaration from already-authorized accepted metadata, with unknown physical work statistics. */
    ConnectorReadSelection metadataSelection(PaimonRetainedPublication publication, PaimonInitialSchema seed);

    /** Current, held fixed-PK native declaration for planning an existing mutation; grants no writer or storage access. */
    default ConnectorReadSelection mutationMetadata(PaimonRetainedPublication publication, PaimonInitialSchema seed) {
        throw new UnsupportedOperationException("Current fixed-PK mutation planning is not supported");
    }

    /** Exact native schema plus zero rows at an authorized original observation, never a data-file selection. */
    ConnectorReadSelection emptySelection(PaimonServingCatalog.Initial initial);


    /**
     * Exact retained schema and already admitted physical file candidates, not an ordinary task or row read.
     * The host supplies receipts in their original durable ordinal order, which is canonical URI order.
     * Each callback is a bounded immutable cohort. The host must confirm every emitted ordinal
     * against the same publication owner and only use a complete result.
     */
    ConnectorReadSelection inspect(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception;

    /**
     * Dataset inspection over an exact retained inventory: the point lookup belongs to the same
     * durable publication and owner as the ordinal stream. It cannot resolve a latest version.
     */
    ConnectorReadSelection inspectPaged(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members,
            java.util.function.Function<String, Optional<CatalogObjectMembership.Receipt>> member,
            Map<String, String> resolvedCatalog, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception;

    /** Foreground fixed-PK uses the SDK's complete logical bucket; protected physical inspection stays separate. */
    default ConnectorReadSelection inspectForeground(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members,
            java.util.function.Function<String, Optional<CatalogObjectMembership.Receipt>> member,
            Map<String,String> properties, SourceCatalogDeclaration declaration, PaimonInitialSchema seed,
            java.util.function.Predicate<PaimonOssLogicalReadSource> qualifiedOss,
            Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception {
        return inspectPaged(accepted,members,member,properties,declaration,owner,checkpoint,visitor);
    }

    /** Complete immutable file scan; the caller's retained owner is checked by the actual SDK session. */
    void read(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, Consumer<PaimonRetainedPublication> requireOwner,
            Consumer<TypedRow> consumer) throws Exception;

    /** The owning service must supply the exact already-retained COMPACT and live reader proof. */
    default void readLookupChanges(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, Consumer<PaimonRetainedPublication> requireOwner,
            Consumer<LookupChange> consumer) throws Exception {
        throw new UnsupportedOperationException("Exact retained Paimon lookup changes are unavailable");
    }

    /** One event within one immutable SDK changelog, not an offset acknowledgement or mutation grant. */
    record LookupChange(long ordinal, PaimonLookupChangeKind kind, TypedRow row) {
        public LookupChange {
            if (ordinal < 0) throw new IllegalArgumentException("Negative Paimon changelog ordinal");
            Objects.requireNonNull(kind);
            Objects.requireNonNull(row);
        }
    }
}
