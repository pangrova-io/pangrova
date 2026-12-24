package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceSourceDefinitions;
import org.pangrova.protocol.catalog.enums.RealtimeInitializationOperation;
import org.pangrova.protocol.catalog.enums.LanceIndexCommandOperation;
import org.pangrova.persistence.catalog.postgresql.enums.RetainedSourceSnapshotOperation;
import org.pangrova.connector.api.enums.LogicalRowIdOperation;
import java.util.OptionalLong;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.exception.SourcePublicationRetryableException;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.LogicalRowIdRange;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.index.SnapshotPinOwner;

import org.pangrova.connector.api.metadata.SourceTableKey;

import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata.InvalidatedBtree;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;

import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.SourcePreparationReceipt;
import org.pangrova.protocol.catalog.HostSourceMutationAuthority;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec.QualifiedObservation;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Request;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Response;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.catalog.LanceInitialOssBlobDefinition;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionObservationProof;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.LanceFinalizationReadPlan;
import org.pangrova.protocol.catalog.LanceIndexedCompactionProof;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Settled;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.LanceOfficialIndexProposal;
import org.pangrova.protocol.catalog.LanceScalarIndexCommandProof;
import org.pangrova.protocol.catalog.LanceOfficialIndexCommandProof;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.protocol.catalog.LanceBlobRetention;

/** Sole metadata authority for managed immutable source manifests and their durable write intents. */
public final class JdbcManagedSourceCatalog implements ManagedSourceCatalog, SourceExactClosureAuthority,
        HostSourceMutationAuthority, LanceBlobStageAuthority, LanceBlobRetention.Ledger,
        org.pangrova.protocol.catalog.PaimonServingCatalog.Provider,
        org.pangrova.protocol.catalog.PaimonCompactionAuthority.Provider, IcebergCompactionAdmission.Provider,
        LanceCompactionAuthority, LanceCompactionAuthority.Provider, LanceOrdinaryFileAuthority,
        LanceScalarIndexAuthority, LanceOfficialIndexAuthority, SourceRealtimeEventInitializationAuthority,
        RealtimeEventHistoryAuthority, StageFileSnapshotAuthority, RealtimeMergeAuthority.Provider,
        LanceSourceDefinitions.RealtimeMergedBase {
    private static final String HEAD_KEY = "catalog_name=? AND catalog_incarnation=? AND tenant_id=? "
        + "AND schema_name=? AND table_name=?";
    private static final int RESERVATION_GENERATION_PARAMETER = 11;
    private static final int RESERVATION_BASE_REVISION_PARAMETER = 12;
    private static final int RESERVATION_BASE_VERSION_PARAMETER = 13;
    private static final int RESERVATION_MANIFEST_PARAMETER = 14;
    private static final int RESERVATION_VERSION_PARAMETER = 15;
    private static final int RESERVATION_OWNER_PARAMETER = 17;
    private static final int RESERVATION_OWNER_INCARNATION_PARAMETER = 18;
    private static final int RESERVATION_OWNER_TOKEN_PARAMETER = 19;
    private static final int RESERVATION_INHERITED_PARAMETER = 20;
    private static final int RESERVATION_SCOPE_PARAMETER = 21;
    private static final int HEAD_ROWS_PARAMETER = 11;
    private static final int HEAD_SCHEMA_PARAMETER = 12;
    private static final int HEAD_PAYLOAD_PARAMETER = 13;
    private final DataSource dataSource;
    private final SourceCatalogDeployment deployment;
    private final JdbcExternalSourceRegistrationAuthority externalSources;
    private final Function<String, ExecutionAnchor> currentOwner;
    private final ExecutionTransactionFence executionFence;
    private final JdbcCatalogWriteGuard guard;
    private final IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier;
    private final org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow;
    private final org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification paimonDynamicHash;
    private final org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification paimonLookupMor;
    private final java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource>
            paimonOssLogicalRead;
    private final java.util.function.Predicate<
            org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> paimonSnapshotHistory;
    private final java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead;
    private final java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead;
    private static final IcebergCompactionAdmission.FinalPublicationVerifier NO_ICEBERG_FINAL_PUBLICATION =
            (source, settlements, request) -> {
                throw new UnsupportedOperationException("Exact Iceberg final publication SDK is not installed");
            };

    /** Borrows the assembly-owned source; transactions close connections, never the shared source. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
        Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
        CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION);
    }

    /** Installs the trusted format verifier without changing catalog or production admission. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification.NONE);
    }

    /** Supplies the independent retained MOW role without changing the original catalog or write authority. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, paimonMow, ignored -> false);
    }

    /** Both independent Paimon roles share the existing catalog, journal and authorization ownership. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource>
                    paimonOssLogicalRead) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow, paimonOssLogicalRead);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource>
                    paimonOssLogicalRead) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, paimonMow, paimonOssLogicalRead, ignored -> false);
    }

    /** Installs independent Native read qualification on the same authoritative catalog. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<
                    org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow, paimonOssLogicalRead, history);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<
                    org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, paimonMow, paimonOssLogicalRead, history, ignored -> false);
    }

    /** Adds an independently verified retained Iceberg equality reader without changing existing roles. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<
                    org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<
                    org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead, ignored -> false);
    }

    /** Adds the separately signed original mixed read role to the retained catalog authority. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead,
                icebergMixedRead);
    }

    /** Explicitly qualified dynamic original alongside the existing independent deployment roles. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification paimonDynamicHash) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead,
                icebergMixedRead, paimonDynamicHash);
    }

    /** Independently qualified exact LOOKUP original alongside the existing deployment roles. */
    public JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification paimonDynamicHash,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification paimonLookupMor) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                NO_ICEBERG_FINAL_PUBLICATION, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead,
                icebergMixedRead, paimonDynamicHash, paimonLookupMor);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead, icebergMixedRead,
                org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification.NONE);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification paimonDynamicHash) {
        this(dataSource, deployment, currentOwner, executionFence, modelAuthority, writeAuthority,
                icebergFinalVerifier, paimonMow, paimonOssLogicalRead, history, icebergEqualityRead, icebergMixedRead,
                paimonDynamicHash, org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification.NONE);
    }

    private JdbcManagedSourceCatalog(DataSource dataSource, SourceCatalogDeployment deployment,
            Function<String, ExecutionAnchor> currentOwner, ExecutionTransactionFence executionFence,
            CurrentModelAuthority modelAuthority, TableControlWriteAuthority writeAuthority,
            IcebergCompactionAdmission.FinalPublicationVerifier icebergFinalVerifier,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification paimonMow,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource> history,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergEqualityRead,
            java.util.function.Predicate<RetainedIcebergSnapshot> icebergMixedRead,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification paimonDynamicHash,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification paimonLookupMor) {
        this.paimonLookupMor = Objects.requireNonNull(paimonLookupMor);
        this.paimonDynamicHash = Objects.requireNonNull(paimonDynamicHash);
        this.icebergMixedRead = Objects.requireNonNull(icebergMixedRead);
        this.icebergEqualityRead = Objects.requireNonNull(icebergEqualityRead);
        this.paimonSnapshotHistory = Objects.requireNonNull(history);
        this.paimonOssLogicalRead = Objects.requireNonNull(paimonOssLogicalRead);
        this.paimonMow = Objects.requireNonNull(paimonMow);
        this.icebergFinalVerifier = Objects.requireNonNull(icebergFinalVerifier);
        this.dataSource = Objects.requireNonNull(dataSource);
        this.deployment = Objects.requireNonNull(deployment);
        this.externalSources = new JdbcExternalSourceRegistrationAuthority(deployment);
        this.currentOwner = Objects.requireNonNull(currentOwner);
        this.executionFence = Objects.requireNonNull(executionFence, "executionFence");
        this.guard = new JdbcCatalogWriteGuard(deployment, modelAuthority, writeAuthority);
    }

    @Override
    public LanceOrdinaryFileAuthority.Session openOrdinaryFile(LanceOrdinaryFileAuthority.Original original) {
        var issued = LanceOrdinaryFileAuthority.Issued.require(original);
        var owner = currentOwner.apply(issued.executionId());
        if (!deployment.equals(issued.deployment()) || owner == null
                || !owner.executionId().equals(issued.executionId())
                || !owner.ownerId().equals(issued.ownerId())
                || !owner.ownerIncarnation().equals(issued.ownerIncarnation())
                || owner.fencingToken() != issued.ownerToken()) {
            throw new SecurityException("Ordinary file differs from the original execution owner");
        }
        var context = transaction(c -> ordinaryFileContext(c, issued, owner));
        var transactions = new JdbcLanceOrdinaryFileSlots.Transactions() {
            @Override public <T> T run(JdbcLanceOrdinaryFileSlots.Operation<T> operation) {
                return transaction(c -> {
                    if (!ordinaryFileContext(c, issued, owner).equals(context)) {
                        throw new SecurityException("Ordinary file differs from its original durable scope");
                    }
                    return operation.run(c);
                });
            }
        };
        return new JdbcLanceOrdinaryFileSlots(issued, context, transactions);
    }

    private JdbcLanceOrdinaryFileSlots.Context ordinaryFileContext(Connection c,
            LanceOrdinaryFileAuthority.Issued issued, ExecutionAnchor owner) throws SQLException {
        AuthorizationTransactionGate.lockPublication(c);
        requireExecutionOwner(c, owner);
        var source = issued.source();
        guard.requireCatalog(c, source.key().tenant());
        if (!issued.matchesCatalog(guard.currentDeclaration(c))) {
            throw new SecurityException("Ordinary file differs from the original catalog declaration");
        }
        guard.requireOrdinaryFileAuthority(c, issued);
        requireBase(head(c, source.key(), false), source);
        if (source.version() > 0) {
            var accepted = exactSnapshot(c, source, true);
            var manifest = JdbcSourceExactClosures.accepted(c, accepted.reference()).orElseThrow().manifest();
            if (!issued.baseManifest().equals(Optional.of(manifest))) {
                throw new IllegalArgumentException("Ordinary APPEND differs from the original accepted manifest");
            }
        }
        var location = JdbcSourceNamespace.projectOrdinaryWriteLocation(c, deployment,
                source.key().tenant(), source.datasetUri());
        return JdbcLanceOrdinaryFileSlots.requireActive(c, issued,
                new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(
                        location.revisionScopeSha256(), source.datasetUri()));
    }

    @Override
    public org.pangrova.protocol.catalog.PaimonServingCatalog paimonServingCatalog() {
        return new JdbcPaimonServingCatalog(dataSource, deployment, paimonOssLogicalRead, paimonSnapshotHistory);
    }

    @Override
    public org.pangrova.protocol.catalog.PaimonCompactionAuthority paimonCompactionAuthority() {
        return new JdbcPaimonCompactionAuthority(dataSource, deployment, paimonDynamicHashCompactionPolicy(),
                paimonLookupMorCompactionQualification());
    }

    @Override public org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification
            paimonMowCompactionQualification() {
        return (declaration, tenant) -> deployment.equals(declaration.deployment())
                && paimonMow.qualifies(declaration, tenant);
    }

    @Override
    public org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification
            paimonDynamicHashQualification() {
        return paimonDynamicHashCompactionPolicy();
    }

    private org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification
            paimonDynamicHashCompactionPolicy() {
        return (declaration, publication) -> deployment.equals(declaration.deployment())
                && deployment.equals(publication.root().deployment())
                && (declaration.allowedTenants().isEmpty()
                        || declaration.allowedTenants().contains(publication.root().tenant()))
                && paimonDynamicHash.qualifies(declaration, publication);
    }

    @Override
    public org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification
            paimonLookupMorCompactionQualification() {
        return (declaration, publication) -> deployment.equals(declaration.deployment())
                && deployment.equals(publication.root().deployment())
                && (declaration.allowedTenants().isEmpty()
                        || declaration.allowedTenants().contains(publication.root().tenant()))
                && paimonLookupMor.qualifies(declaration, publication);
    }

    @Override
    public LanceCompactionAuthority lanceCompactionAuthority() {
        return this;
    }

    @Override
    public LanceCompactionAuthority.StageSource openPlanningSource(
            LanceCompactionAuthority.PlanningAdmission admission) {
        Objects.requireNonNull(admission);
        var request = admission.request();
        var expected = currentOwner.apply(request.run().runId().toString());
        return transaction(c -> originalPlanningSource(c, admission, expected));
    }

    @Override
    public LanceCompactionAuthority.AssignedPlanningSource openAssignedPlanningSource(
            LanceCompactionAuthority.PlanningAdmission admission, LanceRecordedPlanningCommand locator,
            LanceOrdinaryRewriteGroup.Profile profile, LanceCompactionFinalWorkerLease.Target worker) {
        var request = admission.request();
        var owner = currentOwner.apply(request.run().runId().toString());
        return transaction(c -> {
            var source = originalPlanningSource(c, admission, owner);
            locator.requireOriginal(request, source, profile);
            var seal = JdbcLancePlanningIssuance.requireOriginal(c, locator, owner, worker.workerId());
            return LanceCompactionAuthority.AssignedPlanningSource.fromJournal(source, seal, locator, owner,
                    worker.identity(), request.deadlineEpochMs());
        });
    }

    private LanceCompactionAuthority.StageSource originalPlanningSource(Connection connection,
            LanceCompactionAuthority.PlanningAdmission admission, ExecutionAnchor expected) throws SQLException {
        var request = admission.request();
        requireExecutionOwner(connection, expected);
        guard.requireCatalog(connection, request.key().tenant());
        var declaration = guard.currentDeclaration(connection);
        if (!deployment.equals(admission.source().reference().deployment())
                || !"lance".equals(declaration.provider()) || !request.matchesDeployment(declaration)) {
            throw new IllegalStateException("Original Lance planning catalog differs");
        }
        JdbcCatalogMaintenanceFence.requirePlanningCurrent(connection, deployment, request, expected);
        var original = requireOriginalCompactionHead(connection, admission.source());
        originalCompactionScope(connection, original);
        var inventory = completeCompactionInventory(connection, original.reference());
        var retained = LanceCompactionAuthority.StageSource.complete(original.reference(), request,
                inventory.closure(), inventory.data());
        return admission.coveredBTree()
                ? withOriginalBTree(connection, request.key(), original.reference(), retained) : retained;
    }

    private static LanceCompactionAuthority.StageSource withOriginalBTree(Connection connection, SourceTableKey key,
            AcceptedSourceSnapshot source, LanceCompactionAuthority.StageSource retained) throws SQLException {
        var coverage = JdbcAcceptedLanceIndex.completeBtree(connection, key, source)
                .orElseThrow(() ->
                        new IllegalStateException("Original Lance rewrite has no independently observed BTree"));
        return LanceScalarIndexEvidence.bindOriginalBTree(retained, coverage);
    }

    @Override
    public LanceCompactionAuthority.Stage openStage(LanceCompactionAuthority.Admission admission,
            CompactionStageRequest request) {
        Objects.requireNonNull(admission);
        Objects.requireNonNull(request);
        if (!request.key().equals(admission.source().table().key())
                || !request.principal().equals(admission.principal())
                || !request.attempt().plan().equals(admission.plan()) || !request.deployment().equals(deployment)) {
            throw new IllegalArgumentException("Lance stage differs from the original maintenance admission");
        }
        var expected = currentOwner.apply(admission.plan().run().runId().toString());
        var scope = new CatalogObjectMembership.Scope(admission.source().reference().exactRevisionScopeSha256(),
                admission.source().table().datasetUri());
        var transactions = new JdbcMaintenanceObjectSlots.Transactions() {
            @Override
            public <T> T run(JdbcMaintenanceObjectSlots.Operation<T> operation) {
                return transaction(c -> {
                    var original = requireOriginalCompactionSource(c, admission, expected);
                    request.requireDeployment(guard.currentDeclaration(c));
                    if (!scope.equals(originalCompactionScope(c, original))) {
                        throw new IllegalStateException("Original Lance maintenance storage scope differs");
                    }
                    JdbcMaintenanceObjectSlots.requireOriginalIssuance(c, request);
                    return operation.run(c);
                });
            }
        };
        var source = transactions.run(c -> {
            var reference = admission.source().reference();
            var inventory = completeCompactionInventory(c, reference);
            var retained = LanceCompactionAuthority.StageSource.complete(reference, request,
                    inventory.closure(), inventory.data());
            if (!LanceOrdinaryRewriteGroup.isRecordedBTree(request.attempt())) return retained;
            var group = LanceOrdinaryRewriteGroup.fromRecordedAttempt(request.attempt());
            var indexed = withOriginalBTree(c, request.key(), reference, retained);
            if (!Objects.equals(indexed.btreeContributor().orElse(null), group.btreeContributor())) {
                throw new IllegalStateException("Original BTree stage differs from its issued contributor");
            }
            return indexed;
        });
        var session = new JdbcMaintenanceObjectSlots(request, scope, transactions);
        return new LanceCompactionAuthority.Stage(source, session);
    }

    private record CompleteCompactionInventory(AcceptedSourceClosure closure, List<ExactReceipt> data) {}

    private CompleteCompactionInventory completeCompactionInventory(Connection c,
            AcceptedSourceSnapshot reference) throws SQLException {
        var closure = JdbcSourceExactClosures.accepted(c, reference).orElseThrow();
        if (closure.dataObjects() <= 0 || closure.dataObjects() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalStateException("Ordinary maintenance complete source exceeds its bounded cohort");
        }
        var data = new ArrayList<CatalogObjectMembership.ExactReceipt>((int) closure.dataObjects());
        JdbcSourceExactClosures.visitAcceptedMembers(c, reference, member -> {
            if (data.size() >= closure.dataObjects()) {
                throw new IllegalStateException("Ordinary maintenance receipt inventory exceeds its seal");
            }
            data.add(member);
        });
        return new CompleteCompactionInventory(closure, List.copyOf(data));
    }

    private SourceSnapshot requireOriginalCompactionSource(Connection c, LanceCompactionAuthority.Admission admission,
            ExecutionAnchor expected) throws SQLException {
        var key = admission.source().table().key();
        requireExecutionOwner(c, expected);
        guard.requireCatalog(c, key.tenant());
        if (!"lance".equals(guard.currentDeclaration(c).provider())) {
            throw new SecurityException("Expected the original enrolled Lance catalog");
        }
        JdbcCatalogMaintenanceFence.requireWorkerCurrent(c, deployment, key, admission.principal(),
                admission.plan(), expected);
        return requireOriginalCompactionHead(c, admission.source());
    }

    @Override
    public Optional<SourceSnapshot> findOriginalOssMaintenanceHead(
            SourceTableKey key, String registeredTableId, String registeredLocation) {
        return transaction(c -> {
            guard.requireCatalog(c, key.tenant());
            var current = head(c, key, true);
            if (current == null || current.version() <= 0 || !current.tableId().equals(registeredTableId)
                    || !current.datasetUri().equals(registeredLocation)
                    || !current.datasetUri().startsWith("oss://")
                    || !"lance".equals(guard.currentDeclaration(c).provider())) {
                return Optional.empty();
            }
            return Optional.of(sealedOssMaintenanceSource(c, current).snapshot());
        });
    }

    @Override
    public SealedOssMaintenanceSource reopenOriginalOssMaintenanceSource(
            LanceCompactionAuthority.OssMaintenanceSource requested) {
        return transaction(c -> {
            guard.requireCatalog(c, requested.key().tenant());
            var current = head(c, requested.key(), true);
            requested.requireCurrent(current);
            if (!"lance".equals(guard.currentDeclaration(c).provider())) {
                throw new IllegalArgumentException("Original OSS maintenance requires its positive managed Lance head");
            }
            return sealedOssMaintenanceSource(c, current);
        });
    }

    private SealedOssMaintenanceSource sealedOssMaintenanceSource(Connection c, SourceTableState current)
            throws SQLException {
        var accepted = retainedSnapshot(c, current);
        originalCompactionScope(c, accepted);
        var closure = JdbcSourceExactClosures.accepted(c, accepted.reference()).orElseThrow(
                () -> new IllegalStateException("Original OSS maintenance requires its sealed exact closure"));
        return new SealedOssMaintenanceSource(accepted, closure);
    }

    private SourceSnapshot requireOriginalCompactionHead(Connection c, SourceSnapshot source) throws SQLException {
        var key = source.table().key();
        var base = head(c, key, true);
        requireBase(base, source.table());
        boolean oss = base.datasetUri().startsWith("oss://");
        if (!oss) JdbcSourceNamespace.requireCurrent(c, deployment, base.datasetUri());
        var original = oss ? retainedSnapshot(c, base) : exactSnapshot(c, base);
        originalCompactionScope(c, original);
        if (!sameReference(original.reference(), source.reference())) {
            throw new IllegalStateException("Lance compaction lost its exact accepted source");
        }
        JdbcSourceExactClosures.accepted(c, original.reference()).orElseThrow(
                () -> new IllegalStateException("Lance compaction requires original exact closure"));
        return original;
    }

    @Override
    public void completeNoRewrite(LanceCompactionAuthority.NoRewrite empty) {
        var request = empty.request();
        var admission = empty.admission();
        var expected = currentOwner.apply(request.run().runId().toString());
        transaction(c -> {
            AuthorizationTransactionGate.lockPublication(c);
            requireExecutionOwner(c, expected);
            guard.requireCatalog(c, request.tenant());
            if (!request.matchesDeployment(guard.currentDeclaration(c))) {
                throw new SecurityException("Empty Lance plan differs from its original deployment");
            }
            JdbcLanceCompactionTerminal.lock(c, request.run().runId());
            if (JdbcLanceNoRewrite.completed(c, empty)) return null;
            JdbcCatalogMaintenanceFence.requirePlanningCurrent(c, deployment, request, expected);
            var live = requireOriginalCompactionSource(c, admission, expected);
            var source = completeCompactionInventory(c, live.reference());
            var retained = LanceCompactionAuthority.StageSource.complete(live.reference(),
                    request, source.closure(), source.data());
            empty.prepared().requireOriginal(request, empty.prepared().indexed()
                    ? withOriginalBTree(c, request.key(), live.reference(), retained) : retained);
            JdbcLanceNoRewrite.complete(c, empty, expected);
            if (!JdbcLanceNoRewrite.completed(c, empty)) {
                throw new IllegalStateException("Original Lance empty settlement is not durably completed");
            }
            return null;
        });
    }

    @Override
    public MaintenanceStageObjectAuthority.Settled reopenSettledStageObjects(
            LanceCompactionAuthority.Admission admission, long pageOrdinal, CompactionStage.Receipt receipt) {
        Objects.requireNonNull(admission);
        var expected = currentOwner.apply(admission.plan().run().runId().toString());
        return transaction(connection -> {
            var original = requireOriginalCompactionSource(connection, admission, expected);
            var scope = originalCompactionScope(connection, original);
            return JdbcSettledMaintenanceStageObjects.read(connection, admission.plan(), pageOrdinal, receipt, scope,
                    LanceCompactionAuthority.stageResultUri(scope.tableRoot(), receipt.identity().attemptId()));
        });
    }

    private CatalogObjectMembership.Scope originalCompactionScope(Connection connection, SourceSnapshot original)
            throws SQLException {
        var scope = new CatalogObjectMembership.Scope(original.reference().exactRevisionScopeSha256(),
                original.table().datasetUri());
        String currentScope = original.table().datasetUri().startsWith("oss://")
                ? JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                        original.table().key().tenant(), original.table().datasetUri()).revisionScopeSha256()
                : JdbcSourceNamespace.exactRevisionScope(connection, deployment, original.table().datasetUri());
        if (!scope.namespaceId().equals(currentScope)) {
            throw new IllegalStateException("Original Lance maintenance storage scope differs");
        }
        return scope;
    }

    @Override
    public SourcePublicationReservation reservePublication(LanceCompactionAuthority.Admission admission,
            CompactionMaintenance.SettlementSource settlements) {
        return reserveCompactionPublication(admission, settlements, false);
    }

    @Override
    public SourcePublicationReservation reserveVerifiedPublication(LanceCompactionAuthority.Admission admission,
            CompactionMaintenance.SettlementSource settlements) {
        return reserveCompactionPublication(admission, settlements, true);
    }

    @Override
    public LanceCompactionAuthority.FinalPublication openPublicationObjects(
            LanceCompactionAuthority.Admission admission, CompactionMaintenance.SettlementSource settlements) {
        var reservation = reserveVerifiedPublication(admission, settlements);
        var expected = currentOwner.apply(reservation.executionId());
        var startedAt = transaction(connection -> {
            var original = requireOriginalCompactionSource(connection, admission, expected);
            requireFinalCompactionReservation(connection, reservation, expected, original);
            return originalCompactionStartedAt(connection, admission);
        });
        var scope = new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(),
                reservation.base().datasetUri());
        var objects = new JdbcMaintenanceObjectSlots(admission, reservation, scope,
                new JdbcMaintenanceObjectSlots.Transactions() {
                    @Override
                    public <T> T run(JdbcMaintenanceObjectSlots.Operation<T> operation) {
                        return transaction(connection -> {
                            var original = requireOriginalCompactionSource(connection, admission, expected);
                            requireFinalCompactionReservation(connection, reservation, expected, original);
                            return operation.run(connection);
                        });
                    }
                });
        objects.requireActive();
        return new LanceCompactionAuthority.FinalPublication(reservation, startedAt, objects,
                objects::reopenOriginalFinalOutputs);
    }

    @Override
    public Optional<LanceCompactionFinalAssignment> finalAssignment(LanceCompactionAuthority.Admission admission,
            SourcePublicationReservation reservation, CompactionPlanningRequest request,
            Optional<LanceCompactionFinalAssignment> proposal) {
        var plan = admission.plan();
        if (!request.run().equals(plan.run()) || !request.budget().equals(plan.budget())
                || !request.table().equals(plan.table()) || !request.principal().equals(admission.principal())) {
            throw new IllegalArgumentException("Lance role assignment differs from its original admitted work");
        }
        var owner = currentOwner.apply(reservation.executionId());
        return transaction(connection -> {
            requireExecutionOwner(connection, owner);
            JdbcLanceCompactionTerminal.lock(connection, request.run().runId());
            var source = requireOriginalCompactionSource(connection, admission, owner);
            requireFinalCompactionReservation(connection, reservation, owner, source);
            JdbcCatalogMaintenanceFence.requirePlanningCurrent(connection, deployment, request, owner);
            proposal.ifPresent(pair -> {
                pair.requireOwner(owner);
                if (pair.producer().deadlineEpochMs() > request.deadlineEpochMs()) {
                    throw new IllegalArgumentException(
                            "Lance final roles require the unchanged original owner and grant");
                }
            });
            return JdbcLanceFinalAssignment.access(connection, request.run().runId(), reservation, proposal);
        });
    }

    private static void requireOriginalLanceAssignment(Connection connection,
            LanceCompactionAuthority.FinalizationDispatch dispatch) throws SQLException {
        JdbcLanceFinalAssignment.read(connection, dispatch.request().run().runId(), dispatch.reservation())
                .orElseThrow(() -> new IllegalStateException("Original Lance final roles were not retained"))
                .requireDispatch(dispatch);
    }

    @Override
    public LanceCompactionAuthority.FinalizationIssued issueFinalization(
            LanceCompactionAuthority.FinalizationDispatch dispatch) {
        return finalizeInvocation(dispatch, (connection, prepared) ->
                JdbcLanceFinalizationInvocations.issue(connection, dispatch.reservation(), prepared.owner(),
                        dispatch.lease(), prepared.endpoint(), prepared.request(), prepared.producer(), () -> {
                            var publication = lockedIndexedFinalPublication(connection, dispatch, prepared);
                            JdbcLanceFinalizationInvocations.requireIndexedProducerOutputs(
                                    prepared.source(), publication, dispatch.originalProducer().orElseThrow());
                        }));
    }

    @Override
    public LanceCompactionAuthority.FinalizationIssued reopenFinalization(
            LanceCompactionAuthority.FinalizationDispatch dispatch, SourcePrepareInvocation offered,
            LanceCompactionFinalWorkerLease.Target worker) {
        dispatch.lease().requireLocal(worker.workerId(), worker.identity());
        return finalizeInvocation(dispatch, (connection, prepared) ->
                JdbcLanceFinalizationInvocations.requireIssued(connection, dispatch.reservation(), prepared.owner(),
                        dispatch.lease(), prepared.endpoint(), prepared.request(), offered));
    }

    @Override
    public LanceCompactionAuthority.FinalizationIssued reopenFinalization(
            LanceCompactionAuthority.FinalizationDispatch dispatch, LanceCompactionFinalCommand locator,
            LanceCompactionFinalWorkerLease.Target worker) {
        var lease = dispatch.lease();
        lease.requireLocal(worker.workerId(), worker.identity());
        return finalizeInvocation(dispatch, (connection, prepared) ->
                JdbcLanceFinalizationInvocations.reopenLocated(connection, dispatch.reservation(), prepared.owner(),
                        lease, prepared.endpoint(), prepared.request(), locator));
    }

    @Override
    public LanceCompactionAuthority.FinalizationIssued joinFinalization(
            LanceCompactionAuthority.FinalizationDispatch dispatch,
            LanceCompactionFinalJoin joined, LanceCompactionFinalWorkerLease.Target worker) {
        if (dispatch.lease().role() != LanceFinalizationRole.PRODUCER) {
            throw new IllegalArgumentException("Lance final observer joins only with publication");
        }
        return finalizeInvocation(dispatch, (connection, prepared) -> {
            if (dispatch.lease().indexedContributor() != null) {
                var publication = lockedIndexedFinalPublication(connection, dispatch, prepared);
                return JdbcLanceFinalizationInvocations.joinIndexedProducer(connection, dispatch, prepared.owner(),
                        prepared.request(), prepared.source(), publication, joined, worker);
            }
            return JdbcLanceFinalizationInvocations.join(connection, dispatch.reservation(), prepared.owner(),
                    dispatch.lease(), prepared.endpoint(), prepared.request(), prepared.identity(), joined, worker);
        });
    }

    private record FinalizationContext(ExecutionAnchor owner, String endpoint, byte[] request,
            Optional<byte[]> producer, LanceCompactionAuthority.FinalIdentity identity,
            LanceCompactionAuthority.StageSource source) {}

    @FunctionalInterface
    private interface FinalizationInvocation {
        JdbcLanceFinalizationInvocations.Original run(Connection connection, FinalizationContext prepared)
                throws SQLException;
    }

    private LanceCompactionAuthority.FinalizationIssued finalizeInvocation(
            LanceCompactionAuthority.FinalizationDispatch dispatch, FinalizationInvocation operation) {
        var admission = dispatch.admission();
        var reservation = dispatch.reservation();
        var request = dispatch.request();
        var expected = currentOwner.apply(reservation.executionId());
        return transaction(connection -> {
            var original = requireOriginalCompactionSource(connection, admission, expected);
            requireFinalCompactionReservation(connection, reservation, expected, original);
            JdbcCatalogMaintenanceFence.requirePlanningCurrent(connection, deployment, request, expected);
            requireOriginalLanceAssignment(connection, dispatch);
            var source = finalizationSource(connection, dispatch, original.reference());
            var identity = LanceCompactionAuthority.FinalIdentity.from(reservation,
                    originalCompactionStartedAt(connection, admission));
            var hex = java.util.HexFormat.of();
            var sha256 = dispatch.lease().digest(request, admission, identity, source, dispatch.profile());
            var producer = dispatch.originalProducer()
                    .map(value -> value.digest(request, admission, identity, source, dispatch.profile()))
                    .map(hex::parseHex);
            var context = new FinalizationContext(expected, dispatch.privateEndpoint().toASCIIString(),
                    hex.parseHex(sha256), producer, identity, source);
            var result = operation.run(connection, context);
            return new LanceCompactionAuthority.FinalizationIssued(result.issuance(),
                    result.joined().map(hex::formatHex));
        });
    }

    private LanceCompactionAuthority.StageSource finalizationSource(Connection connection,
            LanceCompactionAuthority.FinalizationDispatch dispatch, AcceptedSourceSnapshot source) throws SQLException {
        return finalizationSource(connection, dispatch, source, completeCompactionInventory(connection, source));
    }

    private LanceCompactionAuthority.StageSource finalizationSource(Connection connection,
            LanceCompactionAuthority.FinalizationDispatch dispatch, AcceptedSourceSnapshot source,
            CompleteCompactionInventory inventory) throws SQLException {
        var retained = LanceCompactionAuthority.StageSource.complete(source, dispatch.request(),
                inventory.closure(), inventory.data());
        var recorded = dispatch.lease().indexedContributor();
        if (recorded == null) return retained;
        var indexed = withOriginalBTree(connection, dispatch.request().key(), source, retained);
        if (indexed.btreeContributor().filter(recorded::equals).isEmpty()) {
            throw new IllegalStateException("Original Lance finalization admitted a different BTree contributor");
        }
        return indexed;
    }

    @Override
    public void retainFinalObservation(LanceCompactionAuthority.FinalizationDispatch dispatch,
            SourcePrepareInvocation issued, CompactionMaintenance.SettlementSource settlements,
            LanceCompactionFinalJoin observation, LanceCompactionFinalWorkerLease.Target worker,
            LanceCompactionAuthority.FinalObserverDrain drain) {
        dispatch.lease().requireLocal(worker.workerId(), worker.identity());
        drain.requireOriginal(issued, dispatch.lease());
        withOriginalLanceObserver(dispatch, issued, settlements, (connection, original) -> {
            var witness = original.indexed() == null
                    ? LanceCompactionObservationProof.freeze(observation, original.issuance(), dispatch.lease(),
                            original.identity(), worker.workerId(), worker.identity(), original.originalData())
                    : LanceCompactionObservationProof.freezeIndexed(observation, original.indexed(), original.source(),
                            original.publication(), worker.workerId(), worker.identity(), original.originalData());
            original.reopen(witness, dispatch.lease());
            var locator = LanceCompactionFinalCommand.from(dispatch.lease().role(), original.issuance());
            drain.requireJournal(originalLanceObserverSeal(connection, dispatch, original.issuance(), locator),
                    locator, dispatch.lease());
            JdbcLanceObserverWitness.retain(connection, dispatch.request().run().runId(), original.issuance(),
                    witness, drain.releaseBytes());
            return null;
        });
    }

    @Override
    public Optional<LanceCompactionFinalJoin> reopenFinalObservation(
            LanceCompactionAuthority.FinalizationDispatch dispatch, SourcePrepareInvocation issued,
            CompactionMaintenance.SettlementSource settlements) {
        return withOriginalLanceObserver(dispatch, issued, settlements, (connection, original) -> {
            var witness = JdbcLanceObserverWitness.reopen(connection, dispatch.request().run().runId(),
                    original.issuance());
            if (witness.isEmpty()) return Optional.empty();
            var retained = witness.orElseThrow();
            var locator = LanceCompactionFinalCommand.from(dispatch.lease().role(), original.issuance());
            var journal = originalLanceObserverSeal(connection, dispatch, original.issuance(), locator);
            var drain = LanceCompactionAuthority.FinalObserverDrain.fromJournal(journal, retained.release(),
                    locator, dispatch.lease());
            drain.requireOriginal(original.issuance(), dispatch.lease());
            return Optional.of(original.reopen(retained.proof(), dispatch.lease()));
        });
    }

    private static byte[] originalLanceObserverSeal(Connection connection,
            LanceCompactionAuthority.FinalizationDispatch dispatch, SourcePrepareInvocation issued,
            LanceCompactionFinalCommand locator) throws SQLException {
        var lease = dispatch.lease();
        try (var query = connection.prepareStatement("""
                SELECT admission_seal FROM task_state_journal
                WHERE query_id=? AND task_id=? AND worker_id=? AND coordinator_id=? AND owner_incarnation=?
                  AND owner_fencing_token=? AND state='SCHEDULED' AND admission_seal IS NOT NULL
                """)) {
            query.setString(1, issued.executionId());
            query.setString(2, locator.taskId());
            query.setString(3, lease.target().workerId());
            query.setString(4, lease.owner().ownerId());
            query.setString(5, lease.owner().ownerIncarnation());
            query.setLong(6, lease.owner().fencingToken());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original Lance observer task was not journaled");
                var bytes = rows.getBytes(1);
                if (bytes == null || bytes.length > LanceCompactionFinalCommand.MAX_BYTES || rows.next()) {
                    throw new IllegalStateException("Ambiguous original Lance observer task journal");
                }
                return bytes;
            }
        }
    }

    private record OriginalFinalObserver(SourcePrepareInvocation issuance,
            LanceCompactionAuthority.FinalIdentity identity, List<CatalogObjectMembership.Required> originalData,
            LanceCompactionObservationProof.ObservationFacts facts, LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.FinalPublication publication, LanceFinalizationPlanContext.Expected indexed) {
        private LanceCompactionFinalJoin reopen(LanceCompactionObservationProof proof,
                LanceCompactionFinalWorkerLease lease) {
            return indexed == null
                    ? proof.reopen(issuance, lease, identity, originalData, facts)
                    : proof.reopenIndexed(indexed, source, publication, originalData, facts);
        }
    }

    @FunctionalInterface
    private interface FinalObserverOperation<T> {
        T run(Connection connection, OriginalFinalObserver original) throws SQLException;
    }

    private <T> T withOriginalLanceObserver(LanceCompactionAuthority.FinalizationDispatch dispatch,
            SourcePrepareInvocation issued, CompactionMaintenance.SettlementSource settlements,
            FinalObserverOperation<T> operation) {
        var lease = dispatch.lease();
        if (lease.role() != LanceFinalizationRole.OBSERVER) {
            throw new IllegalArgumentException("A Lance witness belongs only to the original observer");
        }
        var admission = dispatch.admission();
        var reservation = dispatch.reservation();
        var request = dispatch.request();
        var expected = currentOwner.apply(reservation.executionId());
        var captured = JdbcLanceCompactionSettlement.capture(admission.plan(), settlements);
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            JdbcLanceCompactionTerminal.lock(connection, request.run().runId());
            var base = requireOriginalCompactionSource(connection, admission, expected);
            requireFinalCompactionReservation(connection, reservation, expected, base);
            JdbcCatalogMaintenanceFence.requirePlanningCurrent(connection, deployment, request, expected);
            var scope = originalCompactionScope(connection, base);
            requireOriginalLanceAssignment(connection, dispatch);
            var inventory = completeCompactionInventory(connection, base.reference());
            var original = finalizationSource(connection, dispatch, base.reference(), inventory);
            boolean indexed = original.btreeContributor().isPresent();
            var publication = lockedFinalPublication(connection, admission, reservation, scope, indexed);
            var metadata = indexed
                    ? publication.reopenVerifiedIndexedMetadata(original, publication.objects().verifiedOutputs())
                            .metadata()
                    : verifiedFinalMetadata(publication);
            var hex = java.util.HexFormat.of();
            var fingerprint = lease.digest(request, admission, metadata.identity(), original, dispatch.profile());
            var exact = JdbcLanceFinalizationInvocations.requireIssued(connection, reservation, expected, lease,
                    dispatch.privateEndpoint().toASCIIString(), hex.parseHex(fingerprint), issued);
            var groups = reopenedLanceSettlements(connection, dispatch, captured, scope);
            var generated = groups.stream().flatMap(group -> group.data().stream())
                    .map(JdbcManagedSourceCatalog::member)
                    .sorted((left, right) -> Utf8Order.compareUnsigned(left.uri(), right.uri()))
                    .toList();
            var facts = new LanceCompactionObservationProof.ObservationFacts(Math.addExact(base.table().version(), 1),
                    base.table().rows(), groups.size(), hex.formatHex(base.reference().manifestSha256()),
                    hex.formatHex(base.reference().schemaSha256()), metadata.manifest().sha256(),
                    metadata.transaction().sha256(), generated);
            var indexedContext = indexed ? indexedObserverContext(dispatch, metadata.identity(), exact.issuance())
                    : null;
            return operation.run(connection, new OriginalFinalObserver(exact.issuance(), metadata.identity(),
                    inventory.data().stream().map(JdbcManagedSourceCatalog::member).toList(), facts,
                    original, publication, indexedContext));
        });
    }

    private static CatalogObjectMembership.Required member(CatalogObjectMembership.ExactReceipt object) {
        return new CatalogObjectMembership.Required(object.uri(), object.revision().sizeBytes());
    }

    @Override
    public SourceSnapshot adoptFinalization(LanceCompactionAuthority.FinalizationAdoption adoption) {
        var dispatch = adoption.dispatch();
        var admission = dispatch.admission();
        var reservation = dispatch.reservation();
        var expected = currentOwner.apply(reservation.executionId());
        var captured = JdbcLanceCompactionSettlement.capture(admission.plan(), adoption.settlements());
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, admission.source().table().key().tenant());
            if (!dispatch.request().matchesDeployment(guard.currentDeclaration(connection))) {
                throw new SecurityException("Lance finalization belongs to another original deployment");
            }
            JdbcLanceCompactionTerminal.lock(connection, admission.plan().run().runId());
            var accepted = compactionFingerprint(connection, reservation.base(), reservation.fingerprint());
            if (accepted.isPresent()) {
                return replayLanceFinalization(connection, adoption, captured, accepted.orElseThrow());
            }
            requireOriginalLanceAssignment(connection, dispatch);
            var original = requireOriginalCompactionSource(connection, admission, expected);
            requireFinalCompactionReservation(connection, reservation, expected, original);
            JdbcCatalogMaintenanceFence.requirePlanningCurrent(connection, deployment, dispatch.request(), expected);
            var exactScope = originalCompactionScope(connection, original);
            var settlements = reopenedLanceSettlements(connection, dispatch, captured, exactScope);
            var retained = finalizationSource(connection, dispatch, original.reference());
            var publication = lockedFinalPublication(connection, admission, reservation, exactScope,
                    retained.btreeContributor().isPresent());
            var observer = joinFinalObserver(connection, adoption, expected, retained, publication);
            byte[] reply = observer.joined().orElseThrow();
            var proof = reconcileFinalObservation(adoption, retained, publication, settlements, observer.issuance());
            requireLanceCompactionNext(original.table(), adoption.next(), proof);
            var prepared = JdbcLanceCompactionCandidate.prepare(connection, deployment, reservation, proof);
            JdbcSourceExactClosures.adoptLanceMaintenanceClosure(connection, reservation, prepared,
                    observer.issuance(), reply, proof);
            acceptCandidate(connection, reservation, prepared, adoption.next());
            updateMutationHead(connection, original.table(), adoption.next());
            JdbcLanceCompactionTerminal.complete(connection, admission, reservation, adoption.next(),
                    observer.issuance(), reply, expected, proof);
            return new SourceSnapshot(adoption.next(), prepared.candidate());
        });
    }

    private Optional<SourceSnapshot> compactionFingerprint(Connection connection, SourceTableState base,
            String fingerprint) throws SQLException {
        if (!base.datasetUri().startsWith("oss://")) return byFingerprint(connection, base, fingerprint);
        var accepted = retainedFingerprint(connection, base, fingerprint);
        if (accepted.isPresent()) {
            var snapshot = accepted.orElseThrow();
            originalCompactionScope(connection, snapshot);
            JdbcSourceExactClosures.accepted(connection, snapshot.reference()).orElseThrow(
                    () -> new IllegalStateException("Original OSS compaction replay has no sealed exact closure"));
        }
        return accepted;
    }

    private SourceSnapshot replayLanceFinalization(Connection connection,
            LanceCompactionAuthority.FinalizationAdoption adoption, JdbcCompactionSettlement.Expected captured,
            SourceSnapshot accepted) throws SQLException {
        var dispatch = adoption.dispatch();
        var reservation = dispatch.reservation();
        var admission = dispatch.admission();
        var base = compactionFingerprint(connection, reservation.base(),
                reservation.baseSnapshot().orElseThrow().membershipId()).orElseThrow();
        if (!sameReference(base.reference(), admission.source().reference())) {
            throw new IllegalStateException("Lance replay differs from the original immutable source");
        }
        var exactScope = originalCompactionScope(connection, base);
        var source = finalizationSource(connection, dispatch, base.reference());
        var publication = lockedFinalPublication(connection, admission, reservation, exactScope,
                source.btreeContributor().isPresent());
        var observer = requireJoinedFinalObserver(connection, adoption, dispatch.lease().owner(), source, publication);
        var proof = reconcileFinalObservation(adoption, source, publication,
                reopenedLanceSettlements(connection, dispatch, captured, exactScope),
                observer.issuance());
        JdbcLanceCompactionTerminal.requireReplay(connection, adoption, accepted, observer.issuance(),
                observer.joined().orElseThrow(), proof);
        requireLanceCompactionNext(base.table(), adoption.next(), proof);
        var observedManifest = proof.finalMetadata().manifest();
        var acceptedData = JdbcSourceExactClosures.accepted(connection, accepted.reference()).orElseThrow();
        if (accepted.table().revision() != adoption.next().revision()
                || accepted.table().version() != adoption.next().version()
                || !java.util.Arrays.equals(accepted.table().payload(), adoption.next().payload())
                || !acceptedData.manifest().equals(observedManifest)
                || acceptedData.dataObjects() != proof.members().size()
                || !acceptedData.dataMembershipSha256().equals(proof.membershipSha256())) {
            throw new IllegalStateException("Lance compaction replay differs from its exact accepted version");
        }
        return accepted;
    }

    private static List<Settled> reopenedLanceSettlements(Connection connection,
            LanceCompactionAuthority.FinalizationDispatch dispatch,
            JdbcCompactionSettlement.Expected captured, CatalogObjectMembership.Scope scope) throws SQLException {
        var admission = dispatch.admission();
        var settled = new ArrayList<Settled>();
        String digest = JdbcLanceCompactionSettlement.requireComplete(connection, admission.plan(),
                captured, Optional.of(scope), verified -> {
                    if (settled.size() >= SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                        throw new IllegalArgumentException("Lance finalization exceeds its settled group bound");
                    }
                    settled.add(verified.settled());
                });
        if (!admission.fingerprint(digest).equals(dispatch.reservation().fingerprint())) {
            throw new IllegalStateException("Lance compaction settlement differs from its original reservation");
        }
        return List.copyOf(settled);
    }

    private static LanceCompactionAuthority.FinalPublication lockedIndexedFinalPublication(Connection connection,
            LanceCompactionAuthority.FinalizationDispatch dispatch, FinalizationContext context) {
        try {
            var identity = context.identity();
            return lockedFinalPublication(connection, dispatch.admission(), dispatch.reservation(),
                    new CatalogObjectMembership.Scope(identity.scopeSha256(), identity.root()), true);
        } catch (SQLException failure) {
            throw new IllegalStateException("Original Lance indexed publication could not reopen", failure);
        }
    }

    private static LanceCompactionAuthority.FinalPublication lockedFinalPublication(Connection connection,
            LanceCompactionAuthority.Admission admission, SourcePublicationReservation reservation,
            CatalogObjectMembership.Scope scope, boolean indexed) throws SQLException {
        var objects = new JdbcMaintenanceObjectSlots(admission, reservation, scope,
                new JdbcMaintenanceObjectSlots.Transactions() {
                    @Override public <T> T run(JdbcMaintenanceObjectSlots.Operation<T> operation) {
                        try {
                            return operation.run(connection);
                        } catch (SQLException failure) {
                            throw new IllegalStateException("Original Lance final slot read failed", failure);
                        }
                    }
                });
        return new LanceCompactionAuthority.FinalPublication(reservation,
                originalCompactionStartedAt(connection, admission), objects,
                indexed ? objects::reopenIndexedFinalOutputs : objects::reopenOriginalFinalOutputs);
    }

    private static LanceCompactionAuthority.FinalMetadataReceipts verifiedFinalMetadata(
            LanceCompactionAuthority.FinalPublication publication) {
        var identity = publication.identity();
        var verified = publication.objects().verifiedOutputs();
        var manifest = verified.stream().filter(value -> value.uri().equals(identity.manifestUri()))
                .findFirst().orElseThrow();
        var transaction = verified.stream().filter(value -> value.uri().equals(identity.transactionUri()))
                .findFirst().orElseThrow();
        return publication.verifyMetadata(manifest, transaction);
    }

    private static JdbcLanceFinalizationInvocations.Original joinFinalObserver(Connection connection,
            LanceCompactionAuthority.FinalizationAdoption adoption, ExecutionAnchor expected,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalPublication publication)
            throws SQLException {
        var dispatch = adoption.dispatch();
        var identity = publication.identity();
        var request = dispatch.lease().digest(dispatch.request(), dispatch.admission(), identity, source,
                dispatch.profile());
        var digest = java.util.HexFormat.of().parseHex(request);
        var worker = new LanceCompactionFinalWorkerLease.Target(adoption.workerId(), adoption.worker());
        // A hash-only observer result must not commit separately from the accepted publication.
        if (source.btreeContributor().isPresent()) {
            return JdbcLanceFinalizationInvocations.joinIndexedObserver(connection, dispatch, expected, digest,
                    source, publication, adoption.joined(), worker);
        }
        return JdbcLanceFinalizationInvocations.join(connection, dispatch.reservation(), expected, dispatch.lease(),
                dispatch.privateEndpoint().toASCIIString(), digest, identity, adoption.joined(), worker);
    }

    private static JdbcLanceFinalizationInvocations.Original requireJoinedFinalObserver(Connection connection,
            LanceCompactionAuthority.FinalizationAdoption adoption, ExecutionAnchor expected,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalPublication publication)
            throws SQLException {
        var dispatch = adoption.dispatch();
        var observer = JdbcLanceFinalizationInvocations.reopen(connection, dispatch.reservation(), expected,
                LanceFinalizationRole.OBSERVER)
                .filter(found -> found.joined().isPresent()).orElseThrow(() ->
                        new IllegalStateException("Lance publication requires its original joined observer"));
        var identity = publication.identity();
        var request = dispatch.lease().digest(dispatch.request(), dispatch.admission(), identity, source,
                dispatch.profile());
        JdbcLanceFinalizationInvocations.requireAssigned(observer.issuance(),
                dispatch.privateEndpoint().toASCIIString(), java.util.HexFormat.of().parseHex(request));
        byte[] ack = source.btreeContributor().isPresent()
                ? LanceIndexedCompactionProof.verifyObserverDigest(adoption.joined(),
                        indexedObserverContext(dispatch, identity, observer.issuance()), source, publication,
                        adoption.workerId(), adoption.worker())
                : adoption.joined().verifyOriginal(observer.issuance(), dispatch.lease(), identity,
                        adoption.workerId(), adoption.worker());
        if (!java.security.MessageDigest.isEqual(observer.joined().orElseThrow(), ack)) {
            throw new IllegalArgumentException("Lance maintenance observer differs from the original joined response");
        }
        return observer;
    }

    private static LanceCompactionVerifiedClosure.Result reconcileFinalObservation(
            LanceCompactionAuthority.FinalizationAdoption adoption, LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.FinalPublication publication, List<Settled> settlements,
            SourcePrepareInvocation issuance) {
        var dispatch = adoption.dispatch();
        var observed = ((LanceCompactionFinalJoin.Observation) adoption.joined().outcome()).observed();
        if (source.btreeContributor().isPresent()) {
            var context = indexedObserverContext(dispatch, publication.identity(), issuance);
            var exactIndex = LanceIndexedCompactionProof.verifyObserver(
                    adoption.joined(), context, source, publication,
                    adoption.workerId(), adoption.worker());
            return LanceCompactionVerifiedClosure.reconcileIndexed(dispatch.admission(), exactIndex, source,
                    settlements, observed);
        }
        return LanceCompactionVerifiedClosure.reconcile(dispatch.admission(), verifiedFinalMetadata(publication),
                source, settlements, observed);
    }

    private static LanceFinalizationPlanContext.Expected indexedObserverContext(
            LanceCompactionAuthority.FinalizationDispatch dispatch, LanceCompactionAuthority.FinalIdentity identity,
            SourcePrepareInvocation issuance) {
        return new LanceFinalizationPlanContext.Expected(dispatch.request(), dispatch.profile(),
                LanceFinalizationReadPlan.from(dispatch.admission()), identity,
                dispatch.reservation().receiptProtocol(),
                new LanceFinalizationCatalogExchange.RoleInput(dispatch.lease(), issuance),
                dispatch.originalProducer().orElseThrow());
    }

    private static void requireLanceCompactionNext(SourceTableState base, SourceTableState next,
            LanceCompactionVerifiedClosure.Result proof) {
        if (!base.key().equals(next.key()) || !base.tableId().equals(next.tableId())
                || !base.datasetUri().equals(next.datasetUri()) || base.generation() != next.generation()
                || next.revision() != Math.addExact(base.revision(), 1)
                || next.version() != Math.addExact(base.version(), 1) || next.version() != proof.observation().version()
                || next.rows() != base.rows() || next.rows() != proof.observation().rows()
                || !java.util.Arrays.equals(base.schemaSha256(), next.schemaSha256())) {
            throw new IllegalArgumentException("Lance maintenance replacement differs from its original table");
        }
    }

    private static java.time.Instant originalCompactionStartedAt(Connection connection,
            LanceCompactionAuthority.Admission admission) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT started_at FROM table_control_maintenance_run WHERE run_id=?")) {
            query.setObject(1, admission.plan().run().runId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original maintenance run is absent");
                return row.getObject(1, java.time.OffsetDateTime.class).toInstant();
            }
        }
    }

    private void requireFinalCompactionReservation(Connection connection, SourcePublicationReservation reservation,
            ExecutionAnchor expected, SourceSnapshot original) throws SQLException {
        if (!requireExistingCompactionReservation(connection, reservation, expected)
                || !sameReference(original.reference(), reservation.baseSnapshot().orElseThrow())
                || !originalCompactionScope(connection, original).namespaceId()
                        .equals(reservation.exactRevisionScopeSha256())) {
            throw new IllegalStateException("Final metadata must retain its original complete maintenance reservation");
        }
        String state = requireReservation(connection, reservation, false);
        if (!"PREPARING".equals(state) && !"PREPARED".equals(state)) {
            throw new IllegalStateException("Final metadata crossed its original publication barrier");
        }
        requireScopedReservation(connection, reservation);
    }

    private SourcePublicationReservation reserveCompactionPublication(LanceCompactionAuthority.Admission admission,
            CompactionMaintenance.SettlementSource settlements, boolean physical) {
        Objects.requireNonNull(admission);
        var plan = admission.plan();
        var key = admission.source().table().key();
        String executionId = plan.run().runId().toString();
        ExecutionAnchor expected = currentOwner.apply(executionId);
        var captured = JdbcLanceCompactionSettlement.capture(plan, settlements);
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            var original = requireOriginalCompactionSource(connection, admission, expected);
            String settled = JdbcLanceCompactionSettlement.requireComplete(connection, plan, captured,
                    physical ? Optional.of(originalCompactionScope(connection, original)) : Optional.empty(),
                    ignored -> {});
            var reservation = mutationReservation(executionId, original, admission.fingerprint(settled));
            if (!requireExistingCompactionReservation(connection, reservation, expected)) {
                // Common existing single-version source candidate storage, not the
                // ordinary write/schema/Blob admission or publication authority.
                insertMutationReservation(connection, reservation, expected);
            }
            String state = requireReservation(connection, reservation, false);
            if (!"PREPARING".equals(state) && !"PREPARED".equals(state)) {
                throw new IllegalStateException("Rewrite reservation crossed its source publication barrier");
            }
            requireScopedReservation(connection, reservation);
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            requireExecutionOwner(connection, expected);
            JdbcCatalogMaintenanceFence.requireWorkerCurrent(connection, deployment, key,
                    admission.principal(), plan, expected);
            return reservation;
        });
    }

    private static boolean requireExistingCompactionReservation(Connection connection,
            SourcePublicationReservation reservation, ExecutionAnchor owner) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT fingerprint,intent_owner_id,intent_owner_incarnation,intent_owner_token
                FROM managed_source_publications WHERE execution_id=? FOR UPDATE
                """)) {
            statement.setString(1, reservation.executionId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) return false;
                if (!reservation.fingerprint().equals(row.getString(1))
                        || !owner.ownerId().equals(row.getString(2))
                        || !owner.ownerIncarnation().equals(row.getString(3))
                        || owner.fencingToken() != row.getLong(4)) {
                    throw new IllegalStateException("Original durable Lance compaction reservation differs");
                }
                return true;
            }
        }
    }

    private void requireExecutionOwner(Connection connection, ExecutionAnchor expected) throws SQLException {
        executionFence.requireCurrent(connection, expected.executionId(), expected.ownerId(),
                expected.ownerIncarnation(), expected.fencingToken());
    }

    @Override
    public boolean supportsRetainedIcebergEquality(RetainedIcebergSnapshot snapshot) {
        return deployment.equals(snapshot.catalog().deployment()) && icebergEqualityRead.test(snapshot);
    }

    @Override
    public boolean supportsRetainedIcebergMixed(RetainedIcebergSnapshot snapshot) {
        return deployment.equals(snapshot.catalog().deployment()) && icebergMixedRead.test(snapshot);
    }

    @Override
    public Optional<RetainedIcebergSnapshot> retainedIcebergSnapshot(
            SourceTableKey key, OptionalLong snapshot) {
        return transaction(c -> JdbcIcebergRetainedSnapshots.select(c, deployment, key, snapshot));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.IcebergInitialWriteSeed> retainedIcebergInitialSeed(
            SourceTableKey key) {
        return transaction(c -> JdbcIcebergInitialSeedReads.historical(c, deployment, key)
                .map(JdbcIcebergInitialSeedReads.Seed::view));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.IcebergInitialWriteSeed> initialIcebergWriteSeed(
            SourceTableKey key) {
        return transaction(c -> JdbcIcebergInitialSeedReads.current(c, deployment, key)
                .map(JdbcIcebergInitialSeedReads.Seed::view));
    }

    @Override
    public Optional<IcebergCompactionAdmission> prepareIcebergCompaction(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return transaction(c -> {
            var prepared = prepareCompaction(c, key, principal, run);
            return prepared.isEmpty() ? Optional.empty() : Optional.of(prepared.orElseThrow().materialize(c));
        });
    }

    @Override
    public Optional<IcebergCompactionAdmission.Recorded> admitIcebergCompaction(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return transaction(c -> {
            var prepared = prepareCompaction(c, key, principal, run);
            if (prepared.isEmpty()) return Optional.empty();
            return Optional.of(JdbcIcebergCompactionAdmissions.record(c, prepared.orElseThrow().materialize(c)));
        });
    }

    @Override
    public Optional<IcebergCompactionAdmission.Reference> prepareIcebergCompactionReference(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return transaction(c -> prepareCompaction(c, key, principal, run).map(PreparedIcebergCompaction::reference));
    }

    @Override
    public Optional<IcebergCompactionAdmission.RecordedReference> admitIcebergCompactionReference(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return transaction(c -> {
            var prepared = prepareCompaction(c, key, principal, run);
            if (prepared.isEmpty()) return Optional.empty();
            return Optional.of(JdbcIcebergCompactionAdmissions.record(c, prepared.orElseThrow().reference()));
        });
    }

    @Override
    public IcebergCompactionAdmission.PlanningSource openIcebergCompactionPlanning(
            IcebergCompactionAdmission.RecordedReference original,
            CompactionPlanningRequest request) {
        var expected = currentOwner.apply(request.run().runId().toString());
        return transaction(c -> {
            requireExecutionOwner(c, expected);
            var parent = JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, original, request,
                    expected);
            return new IcebergCompactionAdmission.PlanningSource(original, parent.declaration(), request,
                    () -> transaction(active -> {
                        requireExecutionOwner(active, expected);
                        JdbcIcebergRetainedSnapshots.requirePlanningCurrent(active, deployment, original, request,
                                expected);
                        return null;
                    }), uri -> transaction(active -> {
                        requireExecutionOwner(active, expected);
                        return JdbcIcebergRetainedSnapshots.planningMetadata(active, deployment, original, request,
                                expected, uri);
                    }));
        });
    }

    @Override
    public IcebergCompactionAdmission.StageSource openIcebergCompactionStage(CompactionStageRequest request) {
        Objects.requireNonNull(request);
        var expected = currentOwner.apply(request.attempt().plan().run().runId().toString());
        var selected = transaction(c -> {
            requireExecutionOwner(c, expected);
            return JdbcIcebergRetainedSnapshots.openCompactionStage(c, deployment, request, expected);
        });
        var original = selected.original();
        var scope = original.admission().parent().plan().scope();
        var transactions = new JdbcMaintenanceObjectSlots.Transactions() {
            @Override
            public <T> T run(JdbcMaintenanceObjectSlots.Operation<T> operation) {
                return transaction(c -> {
                    requireExecutionOwner(c, expected);
                    JdbcIcebergRetainedSnapshots.requireCompactionStageCurrent(c, original, request, expected);
                    return operation.run(c);
                });
            }
        };
        return new IcebergCompactionAdmission.StageSource(original, selected.declaration(), request,
                selected.metadata(), () -> transactions.run(c -> null), sdkGroup -> {
                    var members = transaction(c -> {
                        requireExecutionOwner(c, expected);
                        return JdbcIcebergRetainedSnapshots.projectCompactionGroup(c, original, request,
                                expected, sdkGroup);
                    });
                    return new IcebergCompactionAdmission.StageObjects(members,
                            new JdbcMaintenanceObjectSlots(request, scope, transactions));
                });
    }

    @Override
    public void completeIcebergCompactionNoRewrite(IcebergCompactionAdmission.PublicationInput input,
            CompactionPlanPage empty) {
        if (icebergFinalVerifier == NO_ICEBERG_FINAL_PUBLICATION) {
            throw new UnsupportedOperationException("Exact Iceberg final publication SDK is not installed");
        }
        JdbcIcebergNoRewrite.requireEmpty(input, empty);
        var expected = currentOwner.apply(input.plan().run().runId().toString());
        transaction(c -> {
            AuthorizationTransactionGate.lockPublication(c);
            requireExecutionOwner(c, expected);
            requireIcebergFinalOriginal(c, input);
            JdbcIcebergNoRewrite.lockRun(c, input.plan().run().runId());
            if (JdbcIcebergNoRewrite.completed(c, input, empty)) return null;
            JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, input.original(), input.request(),
                    expected);
            requireIssuedIcebergPlan(c, input.plan());
            JdbcIcebergNoRewrite.complete(c, input, empty);
            if (!JdbcIcebergNoRewrite.completed(c, input, empty)) {
                throw new IllegalStateException("Original Iceberg empty settlement is not durably completed");
            }
            return null;
        });
    }

    @Override
    public IcebergCompactionAdmission.SettledSource openIcebergCompactionSettlements(
            IcebergCompactionAdmission.PublicationInput input, CompactionMaintenance.SettlementSource settlements) {
        Objects.requireNonNull(input);
        var original = input.original();
        var request = input.request();
        var plan = input.plan();
        var captured = JdbcCompactionSettlement.capture(input.plan(), settlements,
                JdbcIcebergCatalogPublication.SETTLEMENT_DOMAIN);
        var expected = currentOwner.apply(plan.run().runId().toString());
        var scope = original.admission().parent().plan().scope();
        var ready = transaction(c -> {
            requireExecutionOwner(c, expected);
            var parent = JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, original, request,
                    expected);
            requireIssuedIcebergPlan(c, plan);
            var seal = JdbcCompactionSettlement.requireComplete(c, plan, captured,
                    Optional.of(new JdbcCompactionSettlement.Physical(scope,
                            id -> IcebergCompactionAdmission.stageResultUri(scope.tableRoot(), id),
                        IcebergCompactionAdmission::isDeleteAwareReference)),
                    "Iceberg", JdbcIcebergCatalogPublication.SETTLEMENT_DOMAIN);
            return new IcebergSettledReference(parent.declaration(), seal);
        });
        return icebergSettledSource(input, expected, ready);
    }

    private IcebergCompactionAdmission.SettledSource icebergSettledSource(
            IcebergCompactionAdmission.PublicationInput input, ExecutionAnchor expected,
            IcebergSettledReference ready) {
        var original = input.original();
        var request = input.request();
        var plan = input.plan();
        var scope = original.admission().parent().plan().scope();
        return new IcebergCompactionAdmission.SettledSource(input, ready.declaration(), ready.seal(),
                () -> transaction(c -> {
                    requireExecutionOwner(c, expected);
                    JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, original, request, expected);
                    return null;
                }), (pageOrdinal, receipt) -> transaction(c -> {
                    requireExecutionOwner(c, expected);
                    JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, original, request, expected);
                    return JdbcSettledMaintenanceStageObjects.read(c, plan, pageOrdinal, receipt, scope,
                            IcebergCompactionAdmission.stageResultUri(scope.tableRoot(),
                                    receipt.identity().attemptId()),
                            IcebergCompactionAdmission::isDeleteAwareReference);
                }));
    }

    @Override
    public IcebergCompactionAdmission.FinalMetadataSource openIcebergCompactionFinalMetadata(
            IcebergCompactionAdmission.PublicationInput input, CompactionMaintenance.SettlementSource settlements) {
        if (icebergFinalVerifier == NO_ICEBERG_FINAL_PUBLICATION) {
            throw new UnsupportedOperationException("Exact Iceberg final publication SDK is not installed");
        }
        Objects.requireNonNull(input);
        var original = input.original();
        var request = input.request();
        var plan = input.plan();
        var captured = JdbcCompactionSettlement.capture(input.plan(), settlements,
                JdbcIcebergCatalogPublication.SETTLEMENT_DOMAIN);
        var expected = currentOwner.apply(plan.run().runId().toString());
        var ready = transaction(c -> {
            AuthorizationTransactionGate.lockPublication(c);
            requireExecutionOwner(c, expected);
            var parent = JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, original, request,
                    expected);
            requireIssuedIcebergPlan(c, plan);
            return new IcebergFinalInput(parent.declaration(),
                    JdbcIcebergCatalogPublication.compactionInput(c, input, parent, captured, false));
        });
        return icebergFinalSource(input, expected, ready);
    }

    private IcebergCompactionAdmission.FinalMetadataSource icebergFinalSource(
            IcebergCompactionAdmission.PublicationInput input, ExecutionAnchor expected, IcebergFinalInput ready) {
        var original = input.original();
        var request = input.request();
        var plan = input.plan();
        var settled = icebergSettledSource(input, expected,
                new IcebergSettledReference(ready.declaration(), ready.input().settlementSha256()));
        var transactions = new JdbcMaintenanceObjectSlots.Transactions() {
            @Override
            public <T> T run(JdbcMaintenanceObjectSlots.Operation<T> operation) {
                return transaction(c -> {
                    AuthorizationTransactionGate.lockPublication(c);
                    requireExecutionOwner(c, expected);
                    JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, original, request, expected);
                    requireIssuedIcebergPlan(c, plan);
                    return operation.run(c);
                });
            }
        };
        return new IcebergCompactionAdmission.FinalMetadataSource(settled, ready.input().parent(),
                ready.input().receipts(), new JdbcIcebergCompactionMetadataAuthority(
                        original.admission().plan(), transactions));
    }

    private record IcebergFinalInput(SourceCatalogDeclaration declaration,
            JdbcIcebergCatalogPublication.CompactionInput input) {}

    @Override
    public IcebergCompactionTerminalEvidence publishIcebergCompaction(IcebergCompactionAdmission.PublicationInput input,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request request)
            throws java.io.IOException {
        if (icebergFinalVerifier == NO_ICEBERG_FINAL_PUBLICATION) {
            throw new UnsupportedOperationException("Exact Iceberg final publication SDK is not installed");
        }
        var captured = JdbcCompactionSettlement.capture(input.plan(), settlements,
                JdbcIcebergCatalogPublication.SETTLEMENT_DOMAIN);
        var expected = currentOwner.apply(input.plan().run().runId().toString());
        var initial = transaction(c -> {
            AuthorizationTransactionGate.lockPublication(c);
            requireExecutionOwner(c, expected);
            requireIcebergFinalOriginal(c, input);
            var replay = JdbcIcebergCatalogPublication.replayCompaction(c, input, captured, request);
            if (replay != null) return new IcebergFinalDecision(null, replay);
            return new IcebergFinalDecision(icebergFinalInput(c, input, captured, expected), null);
        });
        if (initial.replay() != null) return initial.replay();
        var verified = icebergFinalVerifier.verify(icebergFinalSource(input, expected, initial.before()), settlements,
                request);
        if (!request.equals(verified.request())) {
            throw new IllegalStateException("Iceberg final publication differs from its exact verified SDK candidate");
        }
        return transaction(c -> {
            AuthorizationTransactionGate.lockPublication(c);
            requireExecutionOwner(c, expected);
            requireIcebergFinalOriginal(c, input);
            // Serialize final decisions of this same already-issued run before acquiring shared planning locks.
            try (var lock = c.prepareStatement("SELECT run_id FROM table_control_maintenance_run WHERE run_id=? "
                    + "FOR UPDATE")) {
                lock.setObject(1, input.plan().run().runId());
                try (var row = lock.executeQuery()) {
                    if (!row.next()) throw new IllegalStateException("Original Iceberg maintenance run is absent");
                }
            }
            var replay = JdbcIcebergCatalogPublication.replayCompaction(c, input, captured, request);
            if (replay != null) return replay;
            var current = icebergFinalInput(c, input, captured, expected);
            if (!current.equals(initial.before())) {
                throw new IllegalStateException("Iceberg verified final metadata or original settlement changed");
            }
            String schema = JdbcIcebergCatalogPublication.sameCatalog(c, current.declaration());
            return JdbcIcebergCatalogPublication.publishCompaction(c, input, current.input(), schema, verified);
        });
    }

    private record IcebergFinalDecision(IcebergFinalInput before, IcebergCompactionTerminalEvidence replay) {}

    private void requireIcebergFinalOriginal(Connection c, IcebergCompactionAdmission.PublicationInput input)
            throws SQLException {
        guard.requireCatalog(c, input.request().tenant());
        if (!input.request().matchesDeployment(guard.currentDeclaration(c))) {
            throw new IllegalStateException("Iceberg final publication differs from the original catalog");
        }
        JdbcIcebergCompactionAdmissions.requireRecorded(c, input.original());
    }

    private IcebergFinalInput icebergFinalInput(Connection c, IcebergCompactionAdmission.PublicationInput input,
            JdbcCompactionSettlement.Expected settlements, ExecutionAnchor expected) throws SQLException {
        var parent = JdbcIcebergRetainedSnapshots.requirePlanningCurrent(c, deployment, input.original(),
                input.request(), expected);
        requireIssuedIcebergPlan(c, input.plan());
        return new IcebergFinalInput(parent.declaration(),
                JdbcIcebergCatalogPublication.compactionInput(c, input, parent, settlements, true));
    }

    private record IcebergSettledReference(SourceCatalogDeclaration declaration, String seal) {}

    private static void requireIssuedIcebergPlan(Connection c, CompactionPlan plan) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT NOT EXISTS (SELECT 1 FROM compaction_prepared_plan_pages WHERE run_id=?)
                """)) {
            query.setObject(1, plan.run().runId());
            try (var row = query.executeQuery()) {
                if (!row.next() || !row.getBoolean(1)) {
                    throw new IllegalStateException("Original Iceberg preparation contains unissued pages");
                }
            }
        }
    }

    private record PreparedIcebergCompaction(IcebergCompactionAdmission.Reference reference,
            JdbcIcebergRetainedSnapshots.ReferenceSelection selected) {
        IcebergCompactionAdmission materialize(Connection c) throws SQLException {
            return reference.materialize(JdbcIcebergRetainedSnapshots.materialize(c, selected));
        }
    }

    private Optional<PreparedIcebergCompaction> prepareCompaction(Connection c, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run) throws SQLException {
        Objects.requireNonNull(key);
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        if (!JdbcIcebergRetainedSnapshots.lockForRewrite(c, deployment, key)) return Optional.empty();
        var selected = JdbcIcebergRetainedSnapshots.selectReference(c, deployment, key)
                .orElseThrow(() -> new IllegalStateException("Missing enrolled Iceberg head"));
        JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
        var reference = new IcebergCompactionAdmission.Reference(principal, run, selected.parent());
        return Optional.of(new PreparedIcebergCompaction(reference, selected));
    }

    @Override
    public boolean hasReceiptBackedIcebergPublication(SchemaTableName table) {
        return transaction(c -> JdbcIcebergRetainedSnapshots.isEnrolled(c, deployment, table, false));
    }

    @Override
    public <T> T runOrdinaryIcebergMutation(SchemaTableName table, java.util.function.Supplier<T> mutation) {
        return transaction(c -> {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            if (JdbcIcebergRetainedSnapshots.isEnrolled(c, deployment, table, true)) {
                throw new UnsupportedOperationException(
                        "Iceberg mutation requires receipt-backed publication for an accepted table");
            }
            return mutation.get();
        });
    }

    @Override
    public <T> T runIcebergRewrite(SourceTableKey key, java.util.function.Supplier<T> rewrite,
            Function<RetainedIcebergSnapshot, T> enrolled) {
        return runIcebergRewrite(key, null, null, rewrite, enrolled);
    }

    @Override
    public <T> T runControlledIcebergCompaction(SourceTableKey key, String principal, ConnectorMaintenanceRun run,
            java.util.function.Supplier<T> rewrite, Function<RetainedIcebergSnapshot, T> enrolled) {
        return runIcebergRewrite(key, Objects.requireNonNull(principal), Objects.requireNonNull(run),
                rewrite, enrolled);
    }

    private <T> T runIcebergRewrite(SourceTableKey key, String principal, ConnectorMaintenanceRun run,
            java.util.function.Supplier<T> rewrite, Function<RetainedIcebergSnapshot, T> enrolled) {
        return transaction(c -> {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            if (JdbcIcebergRetainedSnapshots.lockForRewrite(c, deployment, key)) {
                var current = JdbcIcebergRetainedSnapshots.select(c, deployment, key, OptionalLong.empty())
                        .orElseThrow(() -> new IllegalStateException("Missing enrolled Iceberg head"));
                if (run != null) JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, false);
                T result = enrolled.apply(current);
                if (run != null) JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
                return result;
            }
            if (run != null) {
                throw new IllegalStateException(
                        "Controlled Iceberg compaction requires an enrolled retained head for " + key);
            }
            return rewrite.get();
        });
    }

    @Override public SourceCatalogDeployment deployment() { return deployment; }

    @Override public void createSchema(String tenant, String schema) {
        createSchemaIfAbsent(tenant, schema);
    }

    @Override public boolean createSchemaIfAbsent(String tenant, String schema) {
        text(schema);
        return transaction(connection -> {
            guard.requireCatalog(connection, tenant);
            return JdbcSourceNamespace.ensureSchema(connection, deployment, tenant, schema);
        });
    }

    @Override public void dropSchema(String tenant, String schema) {
        text(schema);
        transaction(connection -> {
            guard.requireCatalog(connection, tenant);
            // The database's immediate RESTRICT/NO ACTION foreign keys arbitrate concurrent
            // managed CREATE and external registration against deletion of this namespace.
            // Do not list heads first, cascade, or touch immutable publication records.
            try (var statement = connection.prepareStatement("DELETE FROM managed_source_schemas "
                    + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=?")) {
                bindNamespace(statement, tenant, schema);
                if (statement.executeUpdate() == 0) {
                    throw new SchemaNotFoundException(schema);
                }
            } catch (SQLException failure) {
                if ("23503".equals(failure.getSQLState())) {
                    throw new SchemaNotEmptyException(schema, failure);
                }
                throw failure;
            }
            return null;
        });
    }

    @Override public List<String> listSchemas(String tenant, String afterSchema, int limit) {
        int bound = ManagedSourceCatalog.requireListingPage(limit);
        String cursor = afterSchema == null ? "" : afterSchema;
        return transaction(connection -> {
            guard.requireCatalog(connection, tenant);
            try (var statement = connection.prepareStatement("SELECT schema_name FROM managed_source_schemas "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name>? "
                + "ORDER BY schema_name LIMIT ?")) {
                bindCatalog(statement, tenant);
                statement.setString(4, cursor);
                statement.setInt(5, bound);
                try (var result = statement.executeQuery()) {
                    List<String> values = new ArrayList<>();
                    while (result.next()) values.add(result.getString(1));
                    return List.copyOf(values);
                }
            }
        });
    }

    @Override public boolean schemaExists(String tenant, String schema) {
        text(schema);
        return transaction(connection -> {
            guard.requireCatalog(connection, tenant);
            try (var statement = connection.prepareStatement("SELECT 1 FROM managed_source_schemas "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=? LIMIT 1")) {
                bindNamespace(statement, tenant, schema);
                try (var result = statement.executeQuery()) {
                    return result.next();
                }
            }
        });
    }

    @Override public List<SchemaTableName> listTables(String tenant, Optional<String> schema,
            SchemaTableName after, int limit) {
        int bound = ManagedSourceCatalog.requireListingPage(limit);
        SchemaTableName cursor = after == null ? new SchemaTableName("", "") : after;
        return transaction(connection -> {
            guard.requireCatalog(connection, tenant);
            if (schema.isPresent()) {
                try (var statement = connection.prepareStatement(
                    "SELECT schema_name,table_name FROM managed_source_heads "
                    + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=? "
                    + "AND table_name>? ORDER BY schema_name,table_name LIMIT ?")) {
                    bindNamespace(statement, tenant, schema.get());
                    statement.setString(5, cursor.table());
                    statement.setInt(6, bound);
                    return readHeads(statement);
                }
            }
            try (var statement = connection.prepareStatement(
                "SELECT schema_name,table_name FROM managed_source_heads "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? "
                + "AND (schema_name,table_name)>(?,?) ORDER BY schema_name,table_name LIMIT ?")) {
                bindCatalog(statement, tenant);
                statement.setString(4, cursor.schema());
                statement.setString(5, cursor.table());
                statement.setInt(6, bound);
                return readHeads(statement);
            }
        });
    }

    private static List<SchemaTableName> readHeads(PreparedStatement statement) throws SQLException {
        try (var result = statement.executeQuery()) {
            List<SchemaTableName> values = new ArrayList<>();
            while (result.next()) values.add(new SchemaTableName(result.getString(1), result.getString(2)));
            return List.copyOf(values);
        }
    }

    @Override public void createInitialOssBlobDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceTableState table,
            org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation original) {
        LanceInitialOssBlobDefinition.requireInitialOssDefinition(table, original);
        var key = initialOssDefinitionKey(scope);
        if (!key.equals(table.key())) throw new IllegalArgumentException("Original Blob definition target differs");
        var expected = currentOwner.apply(scope.executionId());
        transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            JdbcSourceNamespace.projectManagedOssWriteLocation(
                    connection, deployment, key.tenant(), table.datasetUri());
            try (var statement = connection.prepareStatement("INSERT INTO managed_source_heads VALUES "
                    + "(?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
                bindHead(statement, table);
                statement.executeUpdate();
            }
            requireExecutionOwner(connection, expected);
            return null;
        });
    }

    @Override public Optional<SourceTableState> loadInitialOssBlobDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var table = head(connection, key, false);
            if (table == null) return Optional.empty();
            if (!table.datasetUri().startsWith("oss://") || table.version() != 0 || table.rows() != 0) {
                throw new IllegalArgumentException("Private OSS Blob lookup requires the exact empty definition");
            }
            JdbcSourceNamespace.projectManagedOssWriteLocation(
                    connection, deployment, key.tenant(), table.datasetUri());
            requireExecutionOwner(connection, expected);
            return Optional.of(table);
        });
    }

    @Override public Optional<SourceSnapshot> loadOriginalOssBlobAppendDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var table = head(connection, key, false);
            if (table == null || table.version() == 0) return Optional.empty();
            if (!table.datasetUri().startsWith("oss://") || table.rows() <= 0) {
                throw new IllegalArgumentException("Original OSS Blob APPEND requires its current accepted definition");
            }
            var snapshot = exactOriginalOssBlobSnapshot(connection, table);
            requireExecutionOwner(connection, expected);
            return Optional.of(snapshot);
        });
    }

    @Override public SourceSnapshot reopenOriginalOssBlobReadDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, long version) {
        if (version <= 0) throw new IllegalArgumentException("Historical OSS Blob requires a positive version");
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var table = head(connection, key, true);
            if (table == null || !table.datasetUri().startsWith("oss://") || version > table.version()) {
                throw new IllegalArgumentException("Historical OSS Blob version is not part of its visible table");
            }
            var requested = new SourceTableState(key, table.tableId(), table.datasetUri(), table.generation(),
                    table.revision(), version, table.rows(), table.schemaSha256(), table.payload());
            var historical = retainedSnapshot(connection, requested);
            requireStableIncarnation(table, historical.table());
            requireOriginalOssBlobSeal(connection, historical.reference(), true);
            requireExecutionOwner(connection, expected);
            return historical;
        });
    }

    @Override public SourceSnapshot pinOriginalOssBlobMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity) {
        return originalOssBlobMedia(scope, identity, SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()),
                RetainedSourceSnapshotOperation.PIN, (connection, held) -> held);
    }

    @Override public LanceBlobStageEvidence.AcceptedField pinOriginalOssBlobWindow(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity) {
        return originalOssBlobMedia(scope, identity, SnapshotPinOwner.forBlobRead(scope.executionId()),
                RetainedSourceSnapshotOperation.PIN,
                (connection, held) -> JdbcLanceBlobStages.acceptedField(connection, held.reference()));
    }

    @Override public SourceSnapshot validateOriginalOssBlobMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            SnapshotPinOwner owner) {
        if (!owner.equals(SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()))
                && !owner.equals(SnapshotPinOwner.forBlobRead(scope.executionId()))) {
            throw new IllegalArgumentException("OSS Blob hold differs from its current query owner");
        }
        return originalOssBlobMedia(scope, identity, owner, RetainedSourceSnapshotOperation.VALIDATE,
                (connection, held) -> held);
    }

    @FunctionalInterface
    private interface HeldBlobRead<T> {
        T read(Connection connection, SourceSnapshot held) throws SQLException;
    }

    private <T> T originalOssBlobMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            SnapshotPinOwner owner, RetainedSourceSnapshotOperation operation, HeldBlobRead<T> read) {
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var reads = new JdbcRetainedSourceSnapshotAuthority.ReadAccess(
                    (c, selected) -> head(c, selected, false), this::mapSnapshot,
                    (c, selected) -> requireOriginalOssBlobSeal(c, selected.reference(), true));
            var hold = new JdbcRetainedSourceSnapshotAuthority.Hold(key, owner, operation);
            // Historical reads and current-parent write inputs retain separate owners and policies.
            var held = owner.equals(SnapshotPinOwner.forBlobRead(scope.executionId()))
                    ? JdbcRetainedSourceSnapshotAuthority.byHistoricalOriginalOssBlob(
                            connection, deployment, hold, identity, reads)
                    : JdbcRetainedSourceSnapshotAuthority.byCurrentOriginalOssBlob(
                            connection, deployment, hold, identity, reads);
            var result = read.read(connection, held);
            requireExecutionOwner(connection, expected);
            return result;
        });
    }

    private SourceTableKey initialOssDefinitionKey(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        if (!deployment.catalog().equals(scope.table().catalog())) {
            throw new IllegalArgumentException("Original private definition belongs to another catalog");
        }
        return new SourceTableKey(scope.tenant(), new org.pangrova.connector.api.metadata.table.SchemaTableName(
                scope.table().schema(), scope.table().table()));
    }

    @Override public void create(SourceTableState table) {
        if (table.version() != 0 || table.revision() != 1 || table.generation() != 1 || table.rows() != 0) {
            throw new IllegalArgumentException("New source head must be an empty first generation");
        }
        transaction(connection -> {
            guard.requireCatalog(connection, table.key().tenant());
            JdbcSourceNamespace.requireCurrent(connection, deployment, table.datasetUri());
            try (var statement = connection.prepareStatement("INSERT INTO managed_source_heads VALUES "
                + "(?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
                bindHead(statement, table);
                statement.executeUpdate();
            }
            return null;
        });
    }

    @Override public void replaceUnpublishedDefinition(SourceTableState expected, SourceTableState next) {
        JdbcUnpublishedSourceDefinition.requireTransition(expected, next);
        transaction(connection -> {
            guard.requireCatalog(connection, expected.key().tenant());
            requireBase(head(connection, expected.key(), true), expected);
            JdbcSourceNamespace.requireCurrent(connection, deployment, expected.datasetUri());
            JdbcUnpublishedSourceDefinition.replace(connection, deployment, expected, next);
            return null;
        });
    }

    @Override public Optional<SourceTableState> load(SourceTableKey key) {
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            var table = head(connection, key, false);
            if (table != null) JdbcSourceNamespace.requireCurrent(connection, deployment, table.datasetUri());
            return Optional.ofNullable(table);
        });
    }

    @Override public void drop(SourceTableState expected) {
        transaction(connection -> {
            guard.requireCatalog(connection, expected.key().tenant());
            requireBase(head(connection, expected.key(), true), expected);
            JdbcSourceNamespace.requireCurrent(connection, deployment, expected.datasetUri());
            try (var statement = connection.prepareStatement(
                "DELETE FROM managed_source_heads WHERE " + HEAD_KEY)) {
                bindKey(statement, expected.key());
                if (statement.executeUpdate() != 1) throw new IllegalStateException("Source head disappeared");
            }
            // Historical memberships and reservations retain all referenced objects after a SQL drop.
            return null;
        });
    }

    @Override public SourceSnapshot snapshot(SourceTableState selector) {
        if (selector.version() <= 0) throw new IllegalArgumentException("SourceSnapshot requires a positive version");
        return transaction(connection -> {
            guard.requireCatalog(connection, selector.key().tenant());
            var current = head(connection, selector.key(), false);
            requireStableIncarnation(current, selector);
            if (selector.version() > current.version()) {
                throw new IllegalStateException("Selected source version is not visible");
            }
            JdbcSourceNamespace.requireCurrent(connection, deployment, selector.datasetUri());
            var historical = exactSnapshot(connection, selector);
            requireStableIncarnation(historical.table(), selector);
            return historical;
        });
    }

    @Override public void recordSchemaEvolutionIntent(SourceSchemaEvolutionIntent intent) {
        var expected = schemaIntentOwner(intent.executionId(), intent.base());
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            requireSchemaIntentBase(connection, intent.base());
            JdbcSourceMutationIntents.record(connection, intent, expected);
            requireExecutionOwner(connection, expected);
            return null;
        });
    }

    @Override public Optional<SourceSchemaEvolutionIntent> reopenSchemaEvolutionIntent(String executionId,
            SourceSnapshot base) {
        var expected = schemaIntentOwner(executionId, base);
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var accepted = requireSchemaIntentBase(connection, base);
            var intent = JdbcSourceMutationIntents.reopenSchema(connection, executionId, accepted, expected);
            requireExecutionOwner(connection, expected);
            return intent;
        });
    }

    private ExecutionAnchor schemaIntentOwner(String executionId, SourceSnapshot base) {
        if (!deployment.equals(base.reference().deployment())) {
            throw new IllegalArgumentException("Schema evolution intent belongs to another catalog deployment");
        }
        var expected = currentOwner.apply(executionId);
        if (!expected.executionId().equals(executionId)) {
            throw new IllegalStateException("Schema evolution intent execution owner differs");
        }
        return expected;
    }

    private SourceSnapshot requireSchemaIntentBase(Connection connection, SourceSnapshot selected) throws SQLException {
        var base = selected.table();
        guard.requireCatalog(connection, base.key().tenant());
        var current = head(connection, base.key(), true);
        requireBase(current, base);
        JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
        var accepted = exactSnapshot(connection, base);
        if (!sameReference(accepted.reference(), selected.reference())
                || accepted.table().revision() != base.revision() || accepted.table().rows() != base.rows()
                || current.rows() != base.rows() || !Arrays.equals(accepted.table().payload(), base.payload())) {
            throw new IllegalStateException("Schema evolution intent differs from the exact accepted base");
        }
        return accepted;
    }

    @Override public Issuance issueSchema(SourceSchemaEvolutionIntent intent,
            Request request, String workerEndpoint, byte[] authorizationScope) {
        request.requireSchema(intent);
        ExecutionAnchor expected = currentOwner.apply(intent.executionId());
        return schemaMutationTransaction(intent, expected, connection -> {
            var previous = reopenMutation(connection, intent, expected);
            if (previous.isPresent()) {
                var stored = previous.orElseThrow();
                if (!stored.issued().request().same(request)
                        || !Arrays.equals(stored.authorizationScope(), authorizationScope)) {
                    throw new IllegalArgumentException("Schema mutation differs from original durable request");
                }
                return stored.issued();
            }
            requireMutationLease(request, expected);
            guard.requireSchemaMutationAuthority(connection, request.principal(),
                    intent.base().table().key(), authorizationScope);
            requireCurrentSchemaMutationBase(connection, intent);
            requireOriginalMutationSource(connection, intent.base(), request);
            JdbcSourceMutationIntents.record(connection, intent, expected);
            var reservation = schemaMutationReservation(intent,
                    request.fingerprint());
            insertMutationReservation(connection, reservation, expected);
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, expected, 0, "",
                    workerEndpoint, request.digest());
            JdbcSourceMutationPreparations.insert(connection, reservation, invocation, request,
                    authorizationScope);
            return new Issuance(reservation, invocation, request, Optional.empty(), true);
        });
    }

    @Override public Optional<Issuance> reopenSchema(SourceSchemaEvolutionIntent intent) {
        ExecutionAnchor expected = currentOwner.apply(intent.executionId());
        return schemaMutationTransaction(intent, expected, connection ->
                reopenMutation(connection, intent, expected).map(JdbcSourceMutationPreparations.Stored::issued));
    }

    @Override public Issuance joinSchema(SourceSchemaEvolutionIntent intent, Issuance issued,
            Response result) {
        issued.request().requireResponse(result);
        ExecutionAnchor expected = currentOwner.apply(intent.executionId());
        return schemaMutationTransaction(intent, expected, connection -> {
            var original = requireOriginalMutation(connection, intent, expected, issued);
            if (original.joined().isPresent()) {
                if (!original.joined().orElseThrow().same(result)) {
                    throw new IllegalArgumentException("Schema mutation differs from original joined result");
                }
                return original;
            }
            requireCurrentSchemaMutationBase(connection, intent);
            JdbcSourceMutationPreparations.join(connection, original, result);
            return original.joined(result);
        });
    }

    /** Row deletion and reserved scalar indexing require the original DATA-only OSS parent. */
    private <T> T dataMutationTransaction(String executionId, SourceSnapshot selected, ExecutionAnchor expected,
            SqlOperation<T> operation) {
        if (!selected.table().datasetUri().startsWith("oss://")) {
            return sourceMutationTransaction(executionId, selected, expected, operation);
        }
        return sourceMutationTransaction(executionId, selected, expected, operation, connection -> {
            var base = selected.table();
            var original = exactSnapshot(connection, base, true);
            requireBase(original.table(), base);
            if (original.table().rows() != base.rows() || !sameReference(original.reference(), selected.reference())) {
                throw new IllegalStateException("OSS mutation differs from the exact accepted base");
            }
            JdbcSourceExactClosures.requireOrdinaryOssParent(connection, original.reference());
            return null;
        });
    }

    private void requireCurrentRowBase(Connection connection, SourceSnapshot selected) throws SQLException {
        if (selected.table().datasetUri().startsWith("oss://")) {
            // dataMutationTransaction has already reopened the exact immutable base under the locked head.
            requireBase(head(connection, selected.table().key(), true), selected.table());
        } else {
            requireCurrentMutationBase(connection, selected);
        }
    }

    @Override public Issuance issueRow(SourceRowDeletionIntent intent,
            Request request, String workerEndpoint, byte[] authorizationScope) {
        request.requireRow(intent);
        var expected = currentOwner.apply(intent.executionId());
        return dataMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var previous = reopenRowDeletion(connection, intent, expected);
            if (previous.isPresent()) {
                var stored = previous.orElseThrow();
                if (!stored.issued().request().same(request)
                        || !Arrays.equals(stored.authorizationScope(), authorizationScope)) {
                    throw new IllegalArgumentException("Row deletion differs from original durable request");
                }
                return stored.issued();
            }
            requireMutationLease(request, expected);
            guard.requireRowDeletionAuthority(connection, request.principal(),
                    intent.base().table().key(), authorizationScope);
            requireCurrentRowBase(connection, intent.base());
            requireOriginalMutationSource(connection, intent.base(), request);
            JdbcSourceMutationIntents.record(connection, intent, expected);
            var reservation = mutationReservation(intent.executionId(), intent.base(),
                    request.fingerprint());
            insertMutationReservation(connection, reservation, expected);
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, expected, 0, "",
                    workerEndpoint, request.digest());
            JdbcSourceMutationPreparations.insert(connection, reservation, invocation, request, authorizationScope);
            return new Issuance(reservation, invocation, request, Optional.empty(), true);
        });
    }

    @Override public Optional<Issuance> reopenRow(SourceRowDeletionIntent intent) {
        var expected = currentOwner.apply(intent.executionId());
        return dataMutationTransaction(intent.executionId(), intent.base(), expected, connection ->
                reopenRowDeletion(connection, intent, expected)
                        .map(JdbcSourceMutationPreparations.RowDeletionStored::issued));
    }

    /** Read the originally admitted selection under the same durable owner and authorization scope. */
    @Override public Optional<SourceRowDeletionIntent> reopenRowDeletionIntent(String executionId, SourceSnapshot base,
            String principal, byte[] originalAuthorizationScope) {
        var expected = currentOwner.apply(executionId);
        return dataMutationTransaction(executionId, base, expected, connection -> {
            guard.requireRowDeletionAuthority(connection, principal, base.table().key(), originalAuthorizationScope);
            var intent = JdbcSourceMutationIntents.reopenRows(connection, executionId, base, expected);
            if (intent.isEmpty()) return Optional.empty();
            var recovered = intent.orElseThrow();
            var stored = reopenRowDeletion(connection, recovered, expected).orElseThrow();
            if (!stored.principal().equals(principal)
                    || !java.security.MessageDigest.isEqual(stored.authorizationScope(), originalAuthorizationScope)) {
                throw new IllegalArgumentException("Row recovery differs from its original durable authorization");
            }
            requireOriginalMutationSource(connection, base, stored.issued().request());
            return intent;
        });
    }

    @Override public Issuance joinRow(SourceRowDeletionIntent intent,
            Issuance issued, Response result) {
        issued.request().requireResponse(result);
        var expected = currentOwner.apply(intent.executionId());
        return dataMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRowDeletion(connection, intent, expected, issued);
            if (original.joined().isPresent()) {
                if (!original.joined().orElseThrow().same(result)) {
                    throw new IllegalArgumentException("Row deletion differs from original joined result");
                }
                return original;
            }
            requireCurrentRowBase(connection, intent.base());
            JdbcSourceMutationPreparations.join(connection, original, result);
            return original.joined(result);
        });
    }

    private Optional<JdbcSourceMutationPreparations.RowDeletionStored> reopenRowDeletion(Connection connection,
            SourceRowDeletionIntent intent, ExecutionAnchor expected) throws SQLException {
        var fingerprint = JdbcSourceMutationPreparations.fingerprint(connection, intent.executionId());
        if (fingerprint.isEmpty()) return Optional.empty();
        JdbcSourceMutationIntents.requireRecorded(connection, intent, expected);
        var reservation = mutationReservation(intent.executionId(), intent.base(), fingerprint.orElseThrow());
        var stored = JdbcSourceMutationPreparations.readRowDeletion(connection, reservation, intent).orElseThrow();
        stored.issued().request().requireRow(intent);
        guard.requireRowDeletionAuthority(connection, stored.principal(), intent.base().table().key(),
                stored.authorizationScope());
        return Optional.of(stored);
    }

    private Issuance requireOriginalRowDeletion(Connection connection,
            SourceRowDeletionIntent intent, ExecutionAnchor owner, Issuance issued)
            throws SQLException {
        var original = reopenRowDeletion(connection, intent, owner).orElseThrow().issued();
        if (!original.request().same(issued.request())
                || !sameMutationInvocation(original.invocation(), issued.invocation())) {
            throw new IllegalArgumentException("Row deletion belongs to another durable invocation");
        }
        return original;
    }

    private static void requireMutationLease(Request request, ExecutionAnchor expected) {
        if (request.fencingToken() != expected.fencingToken()
                || !request.ownerId().equals(expected.ownerId())
                || !request.ownerIncarnation().equals(expected.ownerIncarnation())
                || request.deadlineEpochMs() <= System.currentTimeMillis()
                || request.deadlineEpochMs() > expected.expiresAt().toEpochMilli()) {
            throw new IllegalStateException("Source mutation request lacks the current execution lease");
        }
    }

    private static boolean sameMutationInvocation(SourcePrepareInvocation original, SourcePrepareInvocation proposed) {
        return original.invocationId().equals(proposed.invocationId())
                && original.workerEndpoint().equals(proposed.workerEndpoint())
                && Arrays.equals(original.requestSha256(), proposed.requestSha256());
    }

    @Override public Optional<SourceMutationOutput.Recorded> inspectSchemaOutput(SourceSchemaEvolutionIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return schemaOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.read(c, output));
    }

    @Override public SourceMutationOutput.Recorded reserveSchemaOutput(SourceSchemaEvolutionIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return schemaOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.reserve(c, output));
    }

    @Override public void startSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued,
            SourceMutationOutput output) {
        schemaOutputTransaction(intent, issued, output, c -> {
            requireCurrentSchemaMutationBase(c, intent);
            JdbcSourceMutationOutputs.start(c, output);
            return null;
        });
    }

    @Override public void acknowledgeSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued,
            SourceMutationOutput output, ExactObjectRevision revision) {
        JdbcObjectAcknowledgement.record(recorded -> schemaOutputTransaction(intent, issued, output, c -> {
            JdbcSourceMutationOutputs.acknowledge(c, output, revision);
            return new PendingAcknowledgement(revision, recorded);
        }), () -> acknowledgedSchemaOutput(intent, issued, output));
    }

    @Override public ExactObjectRevision acknowledgedSchemaOutput(SourceSchemaEvolutionIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return schemaOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.acknowledged(c, output));
    }

    @Override public CatalogObjectMembership.ExactReceipt confirmSchemaOutput(SourceSchemaEvolutionIntent intent,
            Issuance issued, SourceMutationOutput output,
            ExactObjectRevision revision, String observedSha256) {
        return schemaOutputTransaction(intent, issued, output,
                c -> JdbcSourceMutationOutputs.confirm(c, output, revision, observedSha256));
    }

    private <T> T schemaOutputTransaction(SourceSchemaEvolutionIntent intent,
            Issuance issued,
            SourceMutationOutput output, SqlOperation<T> operation) {
        var expected = currentOwner.apply(intent.executionId());
        return schemaMutationTransaction(intent, expected, connection -> {
            var original = requireOriginalMutation(connection, intent, expected, issued);
            if (!original.expectedSchemaOutput(output.kind()).equals(output)) {
                throw new IllegalArgumentException("Mutation output differs from the durable original candidate");
            }
            return operation.execute(connection);
        });
    }

    @Override public Optional<SourceMutationOutput.Recorded> inspectRowOutput(SourceRowDeletionIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return rowOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.read(c, output));
    }

    @Override public SourceMutationOutput.Recorded reserveRowOutput(SourceRowDeletionIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return rowOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.reserve(c, output));
    }

    @Override public void startRowOutput(SourceRowDeletionIntent intent, Issuance issued,
            SourceMutationOutput output) {
        rowOutputTransaction(intent, issued, output, c -> {
            requireCurrentRowBase(c, intent.base());
            JdbcSourceMutationOutputs.start(c, output);
            return null;
        });
    }

    @Override public void acknowledgeRowOutput(SourceRowDeletionIntent intent, Issuance issued,
            SourceMutationOutput output, ExactObjectRevision revision) {
        JdbcObjectAcknowledgement.record(recorded -> rowOutputTransaction(intent, issued, output, c -> {
            JdbcSourceMutationOutputs.acknowledge(c, output, revision);
            return new PendingAcknowledgement(revision, recorded);
        }), () -> acknowledgedRowOutput(intent, issued, output));
    }

    @Override public ExactObjectRevision acknowledgedRowOutput(SourceRowDeletionIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return rowOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.acknowledged(c, output));
    }

    @Override public CatalogObjectMembership.ExactReceipt confirmRowOutput(SourceRowDeletionIntent intent,
            Issuance issued, SourceMutationOutput output,
            ExactObjectRevision revision, String observedSha256) {
        return rowOutputTransaction(intent, issued, output,
                c -> JdbcSourceMutationOutputs.confirm(c, output, revision, observedSha256));
    }

    private <T> T rowOutputTransaction(SourceRowDeletionIntent intent,
            Issuance issued,
            SourceMutationOutput output, SqlOperation<T> operation) {
        var expected = currentOwner.apply(intent.executionId());
        return dataMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRowDeletion(connection, intent, expected, issued);
            if (!original.expectedRowOutput(output.kind()).equals(output)) {
                throw new IllegalArgumentException("Mutation output differs from the durable original candidate");
            }
            return operation.execute(connection);
        });
    }

    @Override public SourceSnapshot adoptSchemaMutation(SourceSchemaEvolutionIntent intent, Issuance issued,
            LanceSchemaEvolutionCandidateProof proof) {
        ExecutionAnchor expected = currentOwner.apply(intent.executionId());
        return schemaMutationTransaction(intent, expected, connection -> {
            var original = requireOriginalMutation(connection, intent, expected, issued);
            var reservation = original.reservation();
            JdbcSourceMutationIntents.requireRecorded(connection, proof.intent(), expected);
            LanceSchemaEvolutionCandidateProof.requireExactScope(intent, reservation);
            if (!reservation.fingerprint().equals(proof.candidateFingerprint())) {
                throw new IllegalArgumentException("Schema observation differs from original candidate reservation");
            }
            var result = original.joined().orElseThrow(() ->
                    new IllegalStateException("Mutation requires its actual joined producer response"));
            original.request().requireResponse(result);
            result.requireSchemaOutputProof(proof);
            JdbcSourceMutationOutputs.requireVerified(connection,
                    original.expectedSchemaOutput(SourceMutationOutputKind.MANIFEST),
                    proof.targetManifest());
            JdbcSourceMutationOutputs.requireVerified(connection,
                    original.expectedSchemaOutput(SourceMutationOutputKind.TRANSACTION),
                    proof.targetTransaction());
            if (proof.rewrittenData().isPresent()
                    != (intent.change() instanceof SourceSchemaEvolutionIntent.ChangeColumnType)) {
                throw new IllegalArgumentException("Schema intent and replacement DATA evidence differ");
            }
            Optional<SourceObjectPage.ObjectReference> data = Optional.empty();
            if (proof.rewrittenData().isPresent()) {
                var output = original.expectedSchemaOutput(SourceMutationOutputKind.DATA);
                JdbcSourceMutationOutputs.requireVerified(connection, output, proof.rewrittenData().orElseThrow());
                data = Optional.of(new SourceObjectPage.ObjectReference(output.relativePath(),
                        output.target().sizeBytes(), SourceObjectPurpose.SOURCE));
            }
            var next = intent.target();
            var reference = new AcceptedSourceSnapshot(deployment, next.key().tenant(), next.tableId(),
                    next.generation(), next.datasetUri(), next.version(), reservation.manifestRelativePath(),
                    result.manifestDigest(), next.schemaSha256(),
                    proof.targetManifest().revision().sizeBytes(), intent.base().reference().namingScheme(),
                    reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
            var accepted = byFingerprint(connection, reservation.base(), reservation.fingerprint());
            if (accepted.isPresent()) {
                if (!sameReference(accepted.orElseThrow().reference(), reference)
                        || !Arrays.equals(accepted.orElseThrow().table().payload(), next.payload())) {
                    throw new IllegalStateException("Schema mutation differs from durable accepted publication");
                }
                JdbcSourceMutationPreparations.retainTransaction(connection, original,
                        result.transactionRelativePath(), proof.targetTransaction());
                return accepted.orElseThrow();
            }
            requireCurrentSchemaMutationBase(connection, intent);
            var prepared = registerMutationOutputs(connection, reservation, reference, next.rows(),
                    proof.targetManifest(), proof.targetTransaction(), result.transactionRelativePath(), data);
            var responseDigest = result.digest();
            JdbcSourceExactClosures.adoptSchemaClosure(connection, reservation, prepared,
                    original.invocation(), responseDigest, proof);
            JdbcSourceMutationPreparations.retainTransaction(connection, original,
                    result.transactionRelativePath(), proof.targetTransaction());
            acceptCandidate(connection, reservation, prepared, next);
            updateMutationHead(connection, intent.base().table(), next);
            return new SourceSnapshot(next, reference);
        });
    }

    @Override public SourceSnapshot adoptRowDeletion(SourceRowDeletionIntent intent, Issuance issued,
            QualifiedObservation observation) {
        var expected = currentOwner.apply(intent.executionId());
        return dataMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRowDeletion(connection, intent, expected, issued);
            var reservation = original.reservation();
            observation.requireOriginal(original);
            var proof = observation.proof();
            var next = intent.target();
            if (proof.rows() != next.rows()) {
                throw new IllegalArgumentException("Observed row count differs from original selected target");
            }
            JdbcSourceMutationOutputs.requireVerified(connection,
                    original.expectedRowOutput(SourceMutationOutputKind.MANIFEST), proof.manifest());
            JdbcSourceMutationOutputs.requireVerified(connection,
                    original.expectedRowOutput(SourceMutationOutputKind.TRANSACTION), proof.transaction());
            var result = original.joined().orElseThrow();
            var reference = new AcceptedSourceSnapshot(deployment, next.key().tenant(), next.tableId(),
                    next.generation(), next.datasetUri(), next.version(), reservation.manifestRelativePath(),
                    result.manifestDigest(), next.schemaSha256(), proof.manifest().revision().sizeBytes(),
                    intent.base().reference().namingScheme(), reservation.fingerprint(), deployment.revision(),
                    reservation.exactRevisionScopeSha256());
            var accepted = retainedFingerprint(connection, reservation.base(), reservation.fingerprint());
            if (accepted.isPresent()) {
                requireOriginalOrdinaryClosureRead(connection, accepted.orElseThrow().reference());
                if (!sameReference(accepted.orElseThrow().reference(), reference)
                        || accepted.orElseThrow().table().rows() != next.rows()
                        || !Arrays.equals(accepted.orElseThrow().table().payload(), next.payload())) {
                    throw new IllegalStateException("Row mutation differs from durable accepted publication");
                }
                JdbcSourceMutationPreparations.requireRowObservation(connection, original, observation);
                return accepted.orElseThrow();
            }
            requireCurrentRowBase(connection, intent.base());
            requireCurrentObservationOwner(observation, expected);
            JdbcSourceMutationPreparations.retainRowObservation(connection, original, observation);
            var prepared = registerMutationOutputs(connection, reservation, reference, next.rows(), proof.manifest(),
                    proof.transaction(), result.transactionRelativePath(), Optional.empty());
            JdbcSourceExactClosures.adoptInlineRowClosure(connection, reservation, prepared, original.invocation(),
                    result.digest(), observation);
            JdbcSourceMutationPreparations.retainTransaction(connection, original,
                    result.transactionRelativePath(), proof.transaction());
            acceptCandidate(connection, reservation, prepared, next);
            updateMutationHead(connection, intent.base().table(), next);
            return new SourceSnapshot(next, reference);
        });
    }

    private static void requireCurrentObservationOwner(QualifiedObservation observation, ExecutionAnchor expected) {
        if (observation.fencingToken() != expected.fencingToken()
                || !observation.ownerId().equals(expected.ownerId())
                || !observation.ownerIncarnation().equals(expected.ownerIncarnation())
                || observation.deadlineEpochMs() > expected.expiresAt().toEpochMilli()) {
            throw new IllegalStateException("Row observation requires the current catalog mutation owner");
        }
    }

    private PreparedSourcePublication registerMutationOutputs(Connection connection,
            SourcePublicationReservation reservation, AcceptedSourceSnapshot reference, long rows,
            ExactReceipt manifest, ExactReceipt transaction, String transactionPath,
            Optional<SourceObjectPage.ObjectReference> data) throws SQLException {
        var metadata = List.of(new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(),
                        manifest.revision().sizeBytes(), SourceObjectPurpose.SOURCE),
                new SourceObjectPage.ObjectReference(transactionPath,
                        transaction.revision().sizeBytes(), SourceObjectPurpose.SOURCE));
        var objects = java.util.stream.Stream.concat(metadata.stream(), data.stream())
                .sorted(java.util.Comparator.comparing(SourceObjectPage.ObjectReference::relativePath))
                .toList();
        byte[] inventory = SourceObjectPage.digest(objects);
        var prepared = new PreparedSourcePublication(reference, rows, objects.size(), inventory,
                reservation.baseSnapshot().orElseThrow().membershipId());
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                new SourceObjectPage(0, "", objects, inventory, true));
        return prepared;
    }

    private static void requireScalarLayout(LanceScalarIndexProposal proposal) {
        if (proposal.source().table().datasetUri().startsWith("oss://")
                && (proposal.kind() != org.pangrova.connector.api.enums.SourceScalarIndexKind.BTREE
                    || proposal.segmentCount() != 1 || !proposal.sdkFragments().isEmpty()
                    || proposal.sdkResidual().isPresent())) {
            throw new IllegalArgumentException("OSS requires the original single-segment reserved BTree");
        }
    }

    private <T> T scalarMutationTransaction(LanceScalarIndexProposal proposal, ExecutionAnchor owner,
            SqlOperation<T> operation) {
        requireScalarLayout(proposal);
        return dataMutationTransaction(proposal.executionId(), proposal.source(), owner, operation);
    }

    private Optional<SourceSnapshot> scalarFingerprint(Connection connection, SourceTableState table, String id)
            throws SQLException {
        if (!table.datasetUri().startsWith("oss://")) return byFingerprint(connection, table, id);
        var selected = retainedFingerprint(connection, table, id);
        if (selected.isPresent()) {
            var source = selected.orElseThrow();
            requireStableIncarnation(source.table(), table);
            requireOriginalOrdinaryClosureRead(connection, source.reference());
        }
        return selected;
    }

    @Override public void requireIndexSchemaProof(LanceScalarIndexCommandProof.Schema proof) {
        var reference = proof.source();
        if (!deployment.equals(reference.deployment())) throw new SecurityException("Scalar schema deployment changed");
        String execution = proof.request().getOriginalOssSelectedOwner().getExecutionId();
        var owner = currentOwner.apply(execution);
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, owner);
            requireIndexLease(proof.lease(), owner);
            guard.requireCatalog(connection, reference.tenant());
            var current = requireCurrentOssMutationTarget(connection, reference);
            guard.requireScalarIndexAuthority(connection, proof.request().getSecurity().getPrincipal(),
                    current.table().key(), proof.request().getOriginalSchemaAuthorizationScope().toByteArray());
            var closure = JdbcSourceExactClosures.accepted(connection, reference).orElseThrow();
            proof.requireClosure(closure);
            requireExecutionOwner(connection, owner);
            return null;
        });
    }

    @Override public void requireIndexCommandProof(LanceScalarIndexCommandProof proof) {
        var reference = proof.source();
        if (!deployment.equals(reference.deployment())) {
            throw new SecurityException("Scalar index command belongs to another deployment");
        }
        var owner = currentOwner.apply(proof.executionId());
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, owner);
            requireIndexLease(proof.lease(), owner);
            guard.requireCatalog(connection, reference.tenant());
            var intent = JdbcSourceMutationIntents.indexTarget(connection, proof.executionId(), proof.fingerprint(),
                    reference);
            var target = intent.target();
            requireStableIncarnation(head(connection, target.key(), true), target);
            var source = scalarFingerprint(connection, target, reference.membershipId()).orElseThrow();
            if (reference.datasetUri().startsWith("oss://")) {
                JdbcSourceExactClosures.requireOrdinaryOssParent(connection, source.reference());
            } else {
                JdbcSourceNamespace.requireCurrent(connection, deployment, reference.datasetUri());
                JdbcSourceNamespace.requireCurrentScope(connection, deployment, reference.datasetUri(),
                        reference.exactRevisionScopeSha256());
            }
            if (!sameReference(source.reference(), reference)) {
                throw new IllegalStateException("Scalar index command differs from its original accepted source");
            }
            var inventory = completeCompactionInventory(connection, source.reference());
            var proposal = new LanceScalarIndexProposal(proof.executionId(), proof.principal(), source,
                    target, inventory.closure(), inventory.data(), intent.fieldId(), intent.fieldName(),
                    intent.indexName(), proof.kind(), proof.budget());
            var exact = JdbcSourceMutationPreparations.reopenIndexLayout(connection, proposal).orElseThrow();
            var original = reopenIndex(connection, exact, owner).orElseThrow().issued();
            proof.requireOriginal(original);
            if (proof.operation() != LanceIndexCommandOperation.RETIRE) {
                requireCurrentRowBase(connection, source);
            }
            requireIndexStageProof(connection, owner, original, proof);
            requireExecutionOwner(connection, owner);
            return null;
        });
    }

    /** The original V194 and V192 owners independently retain the only eligible command states. */
    private void requireIndexStageProof(Connection connection, ExecutionAnchor owner,
            LanceScalarIndexAuthority.Issued original, LanceScalarIndexCommandProof proof) throws SQLException {
        var reservation = original.request().reservation();
        var state = requireReservation(connection, reservation, false);
        requireScopedReservation(connection, reservation);
        if (!(proof.operation() == LanceIndexCommandOperation.RETIRE
                ? "ACCEPTED".equals(state) : "PREPARING".equals(state))) {
            throw new IllegalStateException("Scalar index command is outside its original publication state");
        }
        switch (proof.operation()) {
            case PREPARE -> {
                if (original.joined().isPresent()) {
                    throw new IllegalStateException("Original scalar index preparation has already joined");
                }
                JdbcSourcePreparationInvocations.requirePendingIndex(connection, original.invocation(), owner);
            }
            case MEMBER -> {
                var prepared = original.joined().orElseThrow();
                var retained = JdbcSourceIndexOutputs.memberForProof(connection, prepared, proof.slot(),
                        proof.ordinal());
                var required = proof.reopensAcknowledgement()
                        ? org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.ACKNOWLEDGED
                        : org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.STARTED;
                if (retained.state() != required) {
                    throw new IllegalStateException("Scalar index member lacks its original transfer state");
                }
                proof.requireMember(prepared, retained.revision());
            }
            case OBSERVE -> {
                var observation = JdbcSourceMutationPreparations.readIndexObservation(connection, original,
                        verifiedIndex(connection, original)).orElseThrow();
                if (observation.joined().isPresent()) {
                    throw new IllegalStateException("Original scalar index observation has already joined");
                }
                proof.requireObservation(observation);
                JdbcSourcePreparationInvocations.requirePendingIndex(connection, observation.invocation(), owner);
            }
            case RETIRE -> {
                var observation = JdbcSourceMutationPreparations.readIndexObservation(connection, original,
                        verifiedIndex(connection, original)).orElseThrow();
                proof.requireRetirement(observation);
                var accepted = scalarFingerprint(connection, reservation.base(), reservation.fingerprint())
                        .orElseThrow();
                if (accepted.reference().version() != original.request().proposal().target().version()) {
                    throw new IllegalStateException("Original scalar index retirement lacks accepted publication");
                }
                JdbcSourceExactClosures.accepted(connection, accepted.reference()).orElseThrow();
            }
            default -> throw new IllegalArgumentException("Missing original scalar index command phase");
        }
    }

    @Override
    public InvalidatedBtree requireInvalidatedBtree(SourceSnapshot selected, String name) {
        var reference = selected.reference();
        var key = selected.table().key();
        if (!deployment.equals(reference.deployment()) || !reference.datasetUri().startsWith("s3://")
                || reference.exactRevisionScopeSha256().isEmpty() || !reference.tenant().equals(key.tenant())) {
            throw new IllegalArgumentException("B-tree rebuild requires the original S3 source deployment");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            JdbcSourceNamespace.requireCurrent(connection, deployment, reference.datasetUri());
            requireCurrentMutationBase(connection, selected);
            try (var statement = connection.prepareStatement("""
                    SELECT indexed_column,field_id FROM managed_lance_btree_invalidations
                    WHERE invalidated_membership=? AND invalidated_version=? AND index_name=?
                      AND tenant_id=? AND catalog_name=? AND schema_name=? AND table_name=? AND table_id=?
                      AND status='INVALIDATED' AND covered_rows=0
                    """)) {
                statement.setString(1, reference.membershipId());
                statement.setLong(2, reference.version());
                statement.setString(3, name);
                statement.setString(4, key.tenant());
                statement.setString(5, deployment.catalog());
                statement.setString(6, key.table().schema());
                statement.setString(7, key.table().table());
                statement.setString(8, reference.tableId());
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        throw new IllegalArgumentException("Current snapshot has no such invalidated B-tree");
                    }
                    int fieldId = rows.getInt("field_id");
                    if (rows.wasNull()) throw new IllegalStateException("Missing invalidated B-tree field ID");
                    String field = rows.getString("indexed_column");
                    if (rows.next()) throw new IllegalStateException("Ambiguous invalidated B-tree");
                    JdbcLanceOrdinaryFinalSlots.requireSealed(connection, reference);
                    return new InvalidatedBtree(SourceRetentionIdentity.from(reference), name, fieldId, field);
                }
            }
        });
    }

    @Override public LanceScalarIndexAuthority.Issued issueIndex(LanceScalarIndexEvidence.Request request,
            String endpoint, byte[] authorizationScope) {
        var proposal = request.proposal();
        var owner = currentOwner.apply(proposal.executionId());
        return scalarMutationTransaction(proposal, owner, connection -> {
            var prior = reopenIndex(connection, proposal, owner);
            if (prior.isPresent()) {
                var original = prior.orElseThrow();
                if (!java.security.MessageDigest.isEqual(original.issued().request().digest(), request.digest())
                        || !Arrays.equals(original.authorizationScope(), authorizationScope)
                        || !original.issued().invocation().workerEndpoint().equals(endpoint)) {
                    throw new IllegalArgumentException("Scalar index differs from its original preparation");
                }
                return original.issued();
            }
            requireIndexLease(request.lease(), owner);
            guard.requireScalarIndexAuthority(connection, proposal.principal(), proposal.source().table().key(),
                    authorizationScope);
            requireCurrentRowBase(connection, proposal.source());
            requireIndexSource(connection, proposal);
            JdbcSourceMutationIntents.record(connection, proposal, owner);
            var reservation = request.reservation();
            insertMutationReservation(connection, reservation, owner);
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, owner, 0, "",
                    endpoint, request.digest());
            JdbcSourceMutationPreparations.insertIndex(connection, request, invocation, authorizationScope);
            return new LanceScalarIndexAuthority.Issued(request, invocation, Optional.empty(), true);
        });
    }

    @Override public Optional<LanceScalarIndexAuthority.Issued> reopenIndex(LanceScalarIndexProposal proposal) {
        var owner = currentOwner.apply(proposal.executionId());
        return scalarMutationTransaction(proposal, owner, connection ->
                reopenIndex(connection, proposal, owner).map(JdbcSourceMutationPreparations.IndexStored::issued));
    }

    @Override public Optional<LanceScalarIndexAuthority.Issued> reopenIssuedIndex(LanceScalarIndexProposal proposal) {
        var owner = currentOwner.apply(proposal.executionId());
        return scalarMutationTransaction(proposal, owner, connection -> {
            var exact = JdbcSourceMutationPreparations.reopenIndexLayout(connection, proposal);
            if (exact.isEmpty()) return Optional.empty();
            return Optional.of(reopenIndex(connection, exact.orElseThrow(), owner).orElseThrow().issued());
        });
    }

    private Optional<JdbcSourceMutationPreparations.IndexStored> reopenIndex(Connection connection,
            LanceScalarIndexProposal proposal, ExecutionAnchor owner) throws SQLException {
        if (JdbcSourceMutationPreparations.fingerprint(connection, proposal.executionId()).isEmpty()) {
            return Optional.empty();
        }
        requireScalarLayout(proposal);
        JdbcSourceMutationIntents.requireRecorded(connection, proposal, owner);
        var stored = JdbcSourceMutationPreparations.readIndex(connection, proposal).orElseThrow();
        guard.requireScalarIndexAuthority(connection, proposal.principal(), proposal.source().table().key(),
                stored.authorizationScope());
        requireIndexSource(connection, proposal);
        return Optional.of(stored);
    }

    private static void requireIndexSource(Connection connection, LanceScalarIndexProposal proposal)
            throws SQLException {
        var selected = proposal.sourceData().stream()
                .map(receipt -> new CatalogObjectMembership.Required(receipt.uri(), receipt.revision().sizeBytes()))
                .toList();
        var durable = JdbcSourceExactClosures.selectAcceptedMembers(connection, proposal.source().reference(),
                selected);
        if (!durable.closure().equals(proposal.closure()) || !durable.receipts().equals(proposal.sourceData())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(durable.selectedMembershipSha256(),
                        proposal.closure().dataMembershipSha256())) {
            throw new IllegalStateException("Index preparation differs from the original complete accepted source");
        }
    }

    private static void requireIndexLease(LanceScalarIndexEvidence.Lease lease, ExecutionAnchor owner) {
        if (!lease.ownerId().equals(owner.ownerId()) || !lease.ownerIncarnation().equals(owner.ownerIncarnation())
                || lease.ownerToken() != owner.fencingToken() || lease.deadlineMs() <= System.currentTimeMillis()
                || lease.deadlineMs() > owner.expiresAt().toEpochMilli()) {
            throw new IllegalStateException("Scalar index requires the current original source execution owner");
        }
    }

    private LanceScalarIndexAuthority.Issued requireOriginalIndex(Connection connection,
            LanceScalarIndexAuthority.Issued proposed, ExecutionAnchor owner) throws SQLException {
        var original = reopenIndex(connection, proposed.request().proposal(), owner).orElseThrow().issued();
        if (!java.security.MessageDigest.isEqual(original.request().digest(), proposed.request().digest())
                || !sameMutationInvocation(original.invocation(), proposed.invocation())) {
            throw new IllegalArgumentException("Scalar index differs from its original durable invocation");
        }
        return original;
    }

    private <T> T indexTransaction(LanceScalarIndexAuthority.Issued issued,
            IndexOperation<T> operation) {
        var proposal = issued.request().proposal();
        var owner = currentOwner.apply(proposal.executionId());
        return scalarMutationTransaction(proposal, owner, connection ->
                operation.execute(connection, requireOriginalIndex(connection, issued, owner), owner));
    }

    @FunctionalInterface
    private interface IndexOperation<T> {
        T execute(Connection connection, LanceScalarIndexAuthority.Issued issued, ExecutionAnchor owner)
                throws SQLException;
    }

    @Override public LanceScalarIndexAuthority.Issued joinIndex(LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexEvidence.Prepared actual) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var result = LanceScalarIndexEvidence.reopenPrepared(original.request(), actual.bytes());
            if (original.joined().isPresent()) {
                if (!java.security.MessageDigest.isEqual(original.joined().orElseThrow().digest(), result.digest())) {
                    throw new IllegalArgumentException("Scalar index differs from its original joined SDK output");
                }
                return original;
            }
            requireIndexLease(original.request().lease(), owner);
            requireCurrentRowBase(connection, original.request().proposal().source());
            JdbcSourceMutationPreparations.joinIndex(connection, original, result);
            return new LanceScalarIndexAuthority.Issued(original.request(), original.invocation(),
                    Optional.of(result), false);
        });
    }

    @Override public List<LanceScalarIndexAuthority.Recorded> reserveIndexOutputs(
            LanceScalarIndexAuthority.Issued issued) {
        return indexOutputs(issued, JdbcSourceIndexOutputs::reserve);
    }

    @Override public void startIndexOutput(LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.Slot slot) {
        indexOutputs(issued, (connection, prepared) -> {
            JdbcSourceIndexOutputs.start(connection, prepared, slot);
            return null;
        });
    }

    @Override public void acknowledgeIndexOutput(LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.Slot slot, ExactObjectRevision exact) {
        JdbcObjectAcknowledgement.<ExactObjectRevision>record(recorded -> indexOutputs(issued,
                (connection, prepared) -> {
                    JdbcSourceIndexOutputs.acknowledge(connection, prepared, slot, exact);
                    return new PendingAcknowledgement(exact, recorded);
                }), () -> indexOutputs(issued, (connection, prepared) ->
                        JdbcSourceIndexOutputs.acknowledged(connection, prepared, slot)));
    }

    @Override public ExactReceipt confirmIndexOutput(LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.Slot slot, ExactObjectRevision exact, String observedSha256) {
        return indexOutputs(issued, (connection, prepared) ->
                JdbcSourceIndexOutputs.confirm(connection, prepared, slot, exact, observedSha256));
    }

    @Override public List<ExactReceipt> verifiedIndexOutputs(LanceScalarIndexAuthority.Issued issued) {
        return indexTransaction(issued, (connection, original, owner) ->
                JdbcSourceIndexOutputs.verified(connection, original.joined().orElseThrow()));
    }

    private <T> T indexOutputs(LanceScalarIndexAuthority.Issued issued, IndexOutputOperation<T> operation) {
        return indexTransaction(issued, (connection, original, owner) -> {
            requireCurrentRowBase(connection, original.request().proposal().source());
            return operation.execute(connection, original.joined().orElseThrow());
        });
    }

    @FunctionalInterface
    private interface IndexOutputOperation<T> {
        T execute(Connection connection, LanceScalarIndexEvidence.Prepared prepared) throws SQLException;
    }

    private static LanceScalarIndexEvidence.Verified verifiedIndex(Connection connection,
            LanceScalarIndexAuthority.Issued issued) throws SQLException {
        var prepared = issued.joined().orElseThrow();
        return LanceScalarIndexEvidence.requireVerified(prepared,
                JdbcSourceIndexOutputs.verified(connection, prepared));
    }

    @Override public LanceScalarIndexAuthority.ObservationIssued issueIndexObservation(
            LanceScalarIndexAuthority.Issued issued, LanceScalarIndexEvidence.Observe proposed, String endpoint) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var verified = verifiedIndex(connection, original);
            var prior = JdbcSourceMutationPreparations.readIndexObservation(connection, original, verified);
            var request = LanceScalarIndexEvidence.reopenObserve(original.joined().orElseThrow(), verified,
                    proposed.bytes());
            if (prior.isPresent()) {
                var observed = prior.orElseThrow();
                if (!java.security.MessageDigest.isEqual(observed.request().digest(), request.digest())
                        || !observed.invocation().workerEndpoint().equals(endpoint)) {
                    throw new IllegalArgumentException("Index observation differs from its original durable issuance");
                }
                return observed;
            }
            requireIndexLease(request.lease(), owner);
            requireCurrentRowBase(connection, original.request().proposal().source());
            var reservation = original.request().reservation();
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, owner, 1,
                    reservation.manifestRelativePath(), endpoint, request.digest());
            var observation = new LanceScalarIndexAuthority.ObservationIssued(request, invocation, Optional.empty(),
                    true);
            JdbcSourceMutationPreparations.issueIndexObservation(connection, original, observation);
            return observation;
        });
    }

    @Override public Optional<LanceScalarIndexAuthority.ObservationIssued> reopenIndexObservation(
            LanceScalarIndexAuthority.Issued issued) {
        return indexTransaction(issued, (connection, original, owner) ->
                JdbcSourceMutationPreparations.hasIndexObservation(connection, original)
                        ? JdbcSourceMutationPreparations.readIndexObservation(connection, original,
                                verifiedIndex(connection, original)) : Optional.empty());
    }

    private static LanceScalarIndexAuthority.ObservationIssued requireIndexObservation(Connection connection,
            LanceScalarIndexAuthority.Issued issued, LanceScalarIndexAuthority.ObservationIssued proposed)
            throws SQLException {
        var original = JdbcSourceMutationPreparations.readIndexObservation(connection, issued,
                verifiedIndex(connection, issued)).orElseThrow();
        if (!java.security.MessageDigest.isEqual(original.request().digest(), proposed.request().digest())
                || !sameMutationInvocation(original.invocation(), proposed.invocation())) {
            throw new IllegalArgumentException("Scalar index observation differs from its original invocation");
        }
        return original;
    }

    @Override public LanceScalarIndexAuthority.ObservationIssued joinIndexObservation(
            LanceScalarIndexAuthority.Issued issued, LanceScalarIndexAuthority.ObservationIssued proposed,
            LanceScalarIndexEvidence.Observed actual) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var observation = requireIndexObservation(connection, original, proposed);
            var result = LanceScalarIndexEvidence.reopenObserved(observation.request(), actual.bytes());
            if (observation.joined().isPresent()) {
                if (!java.security.MessageDigest.isEqual(observation.joined().orElseThrow().digest(),
                        result.digest())) {
                    throw new IllegalArgumentException("Scalar index observation differs from original joined result");
                }
                return observation;
            }
            requireIndexLease(observation.request().lease(), owner);
            requireCurrentRowBase(connection, original.request().proposal().source());
            JdbcSourceMutationPreparations.joinIndexObservation(connection, original, observation, result);
            return new LanceScalarIndexAuthority.ObservationIssued(observation.request(), observation.invocation(),
                    Optional.of(result), false);
        });
    }

    @Override public SourceSnapshot adoptIndex(LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.ObservationIssued proposed) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var observation = requireIndexObservation(connection, original, proposed);
            observation.joined().orElseThrow();
            var reservation = original.request().reservation();
            var proposal = original.request().proposal();
            var next = proposal.target();
            var verified = observation.request().verified();
            var reference = new AcceptedSourceSnapshot(deployment, next.key().tenant(), next.tableId(),
                    next.generation(), next.datasetUri(), next.version(), reservation.manifestRelativePath(),
                    java.util.HexFormat.of().parseHex(verified.manifest().sha256()), next.schemaSha256(),
                    verified.manifest().revision().sizeBytes(), proposal.source().reference().namingScheme(),
                    reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
            var accepted = scalarFingerprint(connection, reservation.base(), reservation.fingerprint());
            if (accepted.isPresent()) {
                if (!sameReference(accepted.orElseThrow().reference(), reference)
                        || !Arrays.equals(accepted.orElseThrow().table().payload(), next.payload())
                        || accepted.orElseThrow().table().rows() != next.rows()) {
                    throw new IllegalStateException("Scalar index differs from its original accepted publication");
                }
                return accepted.orElseThrow();
            }
            requireCurrentRowBase(connection, proposal.source());
            var prepared = registerIndexOutputs(connection, reservation, reference, original.joined().orElseThrow(),
                    next.rows());
            JdbcSourceMutationPreparations.retainIndexTransaction(connection, original, verified.transaction());
            JdbcSourceExactClosures.adoptIndexClosure(connection, original, observation, prepared);
            acceptCandidate(connection, reservation, prepared, next);
            updateMutationHead(connection, reservation.base(), next);
            return new SourceSnapshot(next, reference);
        });
    }

    private PreparedSourcePublication registerIndexOutputs(Connection connection,
            SourcePublicationReservation reservation, AcceptedSourceSnapshot reference,
            LanceScalarIndexEvidence.Prepared candidate, long rows) throws SQLException {
        var objects = candidate.candidate().outputs().stream().map(output ->
                new SourceObjectPage.ObjectReference(output.relativePath(), output.target().sizeBytes(),
                        SourceObjectPurpose.SOURCE)).sorted(java.util.Comparator.comparing(
                                SourceObjectPage.ObjectReference::relativePath)).toList();
        byte[] inventory = SourceObjectPage.digest(objects);
        var prepared = new PreparedSourcePublication(reference, rows, objects.size(), inventory,
                reservation.baseSnapshot().orElseThrow().membershipId());
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                new SourceObjectPage(0, "", objects, inventory, true));
        return prepared;
    }

    @Override public void requireIndexCommandProof(LanceOfficialIndexCommandProof proof) {
        var reference = proof.source();
        if (!deployment.equals(reference.deployment())) {
            throw new SecurityException("Official index command belongs to another deployment");
        }
        var owner = currentOwner.apply(proof.executionId());
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, owner);
            requireIndexLease(proof.lease(), owner);
            guard.requireCatalog(connection, reference.tenant());
            var intent = JdbcSourceMutationIntents.officialIndexTarget(connection, proof.executionId(),
                    proof.fingerprint(), reference);
            var target = intent.target();
            requireStableIncarnation(head(connection, target.key(), true), target);
            JdbcSourceNamespace.requireCurrent(connection, deployment, reference.datasetUri());
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, reference.datasetUri(),
                    reference.exactRevisionScopeSha256());
            var source = byFingerprint(connection, target, reference.membershipId()).orElseThrow();
            if (!sameReference(source.reference(), reference)) {
                throw new IllegalStateException("Official index command differs from its original accepted source");
            }
            var inventory = completeCompactionInventory(connection, source.reference());
            var proposal = new LanceOfficialIndexProposal(proof.executionId(), proof.principal(), source,
                    target, inventory.closure(), inventory.data(), intent.fieldId(), intent.fieldName(),
                    intent.indexName(), proof.spec(), proof.budget());
            var original = reopenIndex(connection, proposal, owner).orElseThrow().issued();
            proof.requireOriginal(original);
            if (proof.operation() != LanceIndexCommandOperation.RETIRE) {
                requireCurrentMutationBase(connection, source);
            }
            requireIndexStageProof(connection, owner, original, proof);
            requireExecutionOwner(connection, owner);
            return null;
        });
    }

    /** The original V194 and V192 owners independently retain the only eligible command states. */
    private void requireIndexStageProof(Connection connection, ExecutionAnchor owner,
            LanceOfficialIndexAuthority.Issued original, LanceOfficialIndexCommandProof proof) throws SQLException {
        var reservation = original.request().reservation();
        var state = requireReservation(connection, reservation, false);
        requireScopedReservation(connection, reservation);
        if (!(proof.operation() == LanceIndexCommandOperation.RETIRE
                ? "ACCEPTED".equals(state) : "PREPARING".equals(state))) {
            throw new IllegalStateException("Official index command is outside its original publication state");
        }
        switch (proof.operation()) {
            case PREPARE -> {
                if (original.joined().isPresent()) {
                    throw new IllegalStateException("Original official index preparation has already joined");
                }
                JdbcSourcePreparationInvocations.requirePendingIndex(connection, original.invocation(), owner);
            }
            case MEMBER -> {
                var prepared = original.joined().orElseThrow();
                var retained = JdbcSourceIndexOutputs.memberForProof(connection, prepared, proof.slot(),
                        proof.ordinal());
                var required = proof.reopensAcknowledgement()
                        ? org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.ACKNOWLEDGED
                        : org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.STARTED;
                if (retained.state() != required) {
                    throw new IllegalStateException("Official index member lacks its original transfer state");
                }
                proof.requireMember(prepared, retained.revision());
            }
            case OBSERVE -> {
                var observation = JdbcSourceMutationPreparations.readIndexObservation(connection, original,
                        verifiedIndex(connection, original)).orElseThrow();
                if (observation.joined().isPresent()) {
                    throw new IllegalStateException("Original official index observation has already joined");
                }
                proof.requireObservation(observation);
                JdbcSourcePreparationInvocations.requirePendingIndex(connection, observation.invocation(), owner);
            }
            case RETIRE -> {
                var observation = JdbcSourceMutationPreparations.readIndexObservation(connection, original,
                        verifiedIndex(connection, original)).orElseThrow();
                proof.requireRetirement(observation);
                var accepted = byFingerprint(connection, reservation.base(), reservation.fingerprint())
                        .orElseThrow();
                if (accepted.reference().version() != original.request().proposal().target().version()) {
                    throw new IllegalStateException("Original official index retirement lacks accepted publication");
                }
                JdbcSourceExactClosures.accepted(connection, accepted.reference()).orElseThrow();
            }
            default -> throw new IllegalArgumentException("Missing original official index command phase");
        }
    }

    @Override public LanceOfficialIndexAuthority.Issued issueIndex(LanceOfficialIndexEvidence.Request request,
            String endpoint, byte[] authorizationScope) {
        var proposal = request.proposal();
        var owner = currentOwner.apply(proposal.executionId());
        return sourceMutationTransaction(proposal.executionId(), proposal.source(), owner, connection -> {
            var prior = reopenIndex(connection, proposal, owner);
            if (prior.isPresent()) {
                var original = prior.orElseThrow();
                if (!java.security.MessageDigest.isEqual(original.issued().request().digest(), request.digest())
                        || !Arrays.equals(original.authorizationScope(), authorizationScope)
                        || !original.issued().invocation().workerEndpoint().equals(endpoint)) {
                    throw new IllegalArgumentException("Official index differs from its original preparation");
                }
                return original.issued();
            }
            requireIndexLease(request.lease(), owner);
            guard.requireScalarIndexAuthority(connection, proposal.principal(), proposal.source().table().key(),
                    authorizationScope);
            requireCurrentMutationBase(connection, proposal.source());
            requireIndexSource(connection, proposal);
            JdbcSourceMutationIntents.record(connection, proposal, owner);
            var reservation = request.reservation();
            insertMutationReservation(connection, reservation, owner);
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, owner, 0, "",
                    endpoint, request.digest());
            JdbcSourceMutationPreparations.insertIndex(connection, request, invocation, authorizationScope);
            return new LanceOfficialIndexAuthority.Issued(request, invocation, Optional.empty(), true);
        });
    }

    @Override public Optional<LanceOfficialIndexAuthority.Issued> reopenIndex(LanceOfficialIndexProposal proposal) {
        var owner = currentOwner.apply(proposal.executionId());
        return sourceMutationTransaction(proposal.executionId(), proposal.source(), owner, connection ->
                reopenIndex(connection, proposal, owner)
                        .map(JdbcSourceMutationPreparations.OfficialIndexStored::issued));
    }

    private Optional<JdbcSourceMutationPreparations.OfficialIndexStored> reopenIndex(Connection connection,
            LanceOfficialIndexProposal proposal, ExecutionAnchor owner) throws SQLException {
        if (JdbcSourceMutationPreparations.fingerprint(connection, proposal.executionId()).isEmpty()) {
            return Optional.empty();
        }
        JdbcSourceMutationIntents.requireRecorded(connection, proposal, owner);
        var stored = JdbcSourceMutationPreparations.readIndex(connection, proposal).orElseThrow();
        guard.requireScalarIndexAuthority(connection, proposal.principal(), proposal.source().table().key(),
                stored.authorizationScope());
        requireIndexSource(connection, proposal);
        return Optional.of(stored);
    }

    private static void requireIndexSource(Connection connection, LanceOfficialIndexProposal proposal)
            throws SQLException {
        var source = proposal.source().reference();
        var retained = proposal.retainedIndexMembers();
        if (!retained.isEmpty()) {
            var prior = JdbcAcceptedLanceIndex.find(connection, proposal.source().table().key(),
                    source, Optional.empty(), "CREATE_OFFICIAL_INDEX").orElseThrow(() ->
                        new IllegalStateException("Original INDEX members lack their prior independent observation"));
            if (prior.fieldId() == proposal.fieldId() || !prior.officialMembers(source).equals(retained)) {
                throw new IllegalStateException("Official CREATE differs from its original immutable prior index");
            }
        }
        var selected = proposal.sourceMembers().stream()
                .map(receipt -> new CatalogObjectMembership.Required(receipt.uri(), receipt.revision().sizeBytes()))
                .toList();
        var durable = JdbcSourceExactClosures.selectAcceptedMembers(connection, proposal.source().reference(),
                selected);
        if (!durable.closure().equals(proposal.closure()) || !durable.receipts().equals(proposal.sourceMembers())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(durable.selectedMembershipSha256(),
                        proposal.closure().dataMembershipSha256())) {
            throw new IllegalStateException("Index preparation differs from the original complete accepted source");
        }
    }

    private static void requireIndexLease(LanceOfficialIndexEvidence.Lease lease, ExecutionAnchor owner) {
        if (!lease.ownerId().equals(owner.ownerId()) || !lease.ownerIncarnation().equals(owner.ownerIncarnation())
                || lease.ownerToken() != owner.fencingToken() || lease.deadlineMs() <= System.currentTimeMillis()
                || lease.deadlineMs() > owner.expiresAt().toEpochMilli()) {
            throw new IllegalStateException("Official index requires the current original source execution owner");
        }
    }

    private LanceOfficialIndexAuthority.Issued requireOriginalIndex(Connection connection,
            LanceOfficialIndexAuthority.Issued proposed, ExecutionAnchor owner) throws SQLException {
        var original = reopenIndex(connection, proposed.request().proposal(), owner).orElseThrow().issued();
        if (!java.security.MessageDigest.isEqual(original.request().digest(), proposed.request().digest())
                || !sameMutationInvocation(original.invocation(), proposed.invocation())) {
            throw new IllegalArgumentException("Official index differs from its original durable invocation");
        }
        return original;
    }

    private <T> T indexTransaction(LanceOfficialIndexAuthority.Issued issued,
            OfficialIndexOperation<T> operation) {
        var proposal = issued.request().proposal();
        var owner = currentOwner.apply(proposal.executionId());
        return sourceMutationTransaction(proposal.executionId(), proposal.source(), owner, connection ->
                operation.execute(connection, requireOriginalIndex(connection, issued, owner), owner));
    }

    @FunctionalInterface
    private interface OfficialIndexOperation<T> {
        T execute(Connection connection, LanceOfficialIndexAuthority.Issued issued, ExecutionAnchor owner)
                throws SQLException;
    }

    @Override public LanceOfficialIndexAuthority.Issued joinIndex(LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexEvidence.Prepared actual) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var result = LanceOfficialIndexEvidence.reopenPrepared(original.request(), actual.bytes());
            if (original.joined().isPresent()) {
                if (!java.security.MessageDigest.isEqual(original.joined().orElseThrow().digest(), result.digest())) {
                    throw new IllegalArgumentException("Official index differs from its original joined SDK output");
                }
                return original;
            }
            requireIndexLease(original.request().lease(), owner);
            requireCurrentMutationBase(connection, original.request().proposal().source());
            JdbcSourceMutationPreparations.joinIndex(connection, original, result);
            return new LanceOfficialIndexAuthority.Issued(original.request(), original.invocation(),
                    Optional.of(result), false);
        });
    }

    @Override public List<LanceOfficialIndexAuthority.Recorded> reserveIndexOutputs(
            LanceOfficialIndexAuthority.Issued issued) {
        return indexOutputs(issued, JdbcSourceIndexOutputs::reserve);
    }

    @Override public void startIndexOutput(LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.Slot slot) {
        indexOutputs(issued, (connection, prepared) -> {
            JdbcSourceIndexOutputs.start(connection, prepared, slot);
            return null;
        });
    }

    @Override public void acknowledgeIndexOutput(LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.Slot slot, ExactObjectRevision exact) {
        JdbcObjectAcknowledgement.<ExactObjectRevision>record(recorded -> indexOutputs(issued,
                (connection, prepared) -> {
                    JdbcSourceIndexOutputs.acknowledge(connection, prepared, slot, exact);
                    return new PendingAcknowledgement(exact, recorded);
                }), () -> indexOutputs(issued, (connection, prepared) ->
                        JdbcSourceIndexOutputs.acknowledged(connection, prepared, slot)));
    }

    @Override public ExactReceipt confirmIndexOutput(LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.Slot slot, ExactObjectRevision exact, String observedSha256) {
        return indexOutputs(issued, (connection, prepared) ->
                JdbcSourceIndexOutputs.confirm(connection, prepared, slot, exact, observedSha256));
    }

    @Override public List<ExactReceipt> verifiedIndexOutputs(LanceOfficialIndexAuthority.Issued issued) {
        return indexTransaction(issued, (connection, original, owner) ->
                JdbcSourceIndexOutputs.verified(connection, original.joined().orElseThrow()));
    }

    private <T> T indexOutputs(LanceOfficialIndexAuthority.Issued issued, OfficialIndexOutputOperation<T> operation) {
        return indexTransaction(issued, (connection, original, owner) -> {
            requireCurrentMutationBase(connection, original.request().proposal().source());
            return operation.execute(connection, original.joined().orElseThrow());
        });
    }

    @FunctionalInterface
    private interface OfficialIndexOutputOperation<T> {
        T execute(Connection connection, LanceOfficialIndexEvidence.Prepared prepared) throws SQLException;
    }

    private static LanceOfficialIndexEvidence.Verified verifiedIndex(Connection connection,
            LanceOfficialIndexAuthority.Issued issued) throws SQLException {
        var prepared = issued.joined().orElseThrow();
        return LanceOfficialIndexEvidence.requireVerified(prepared,
                JdbcSourceIndexOutputs.verified(connection, prepared));
    }

    @Override public LanceOfficialIndexAuthority.ObservationIssued issueIndexObservation(
            LanceOfficialIndexAuthority.Issued issued, LanceOfficialIndexEvidence.Observe proposed, String endpoint) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var verified = verifiedIndex(connection, original);
            var prior = JdbcSourceMutationPreparations.readIndexObservation(connection, original, verified);
            var request = LanceOfficialIndexEvidence.reopenObserve(original.joined().orElseThrow(), verified,
                    proposed.bytes());
            if (prior.isPresent()) {
                var observed = prior.orElseThrow();
                if (!java.security.MessageDigest.isEqual(observed.request().digest(), request.digest())
                        || !observed.invocation().workerEndpoint().equals(endpoint)) {
                    throw new IllegalArgumentException("Index observation differs from its original durable issuance");
                }
                return observed;
            }
            requireIndexLease(request.lease(), owner);
            requireCurrentMutationBase(connection, original.request().proposal().source());
            var reservation = original.request().reservation();
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, owner, 1,
                    reservation.manifestRelativePath(), endpoint, request.digest());
            var observation = new LanceOfficialIndexAuthority.ObservationIssued(request, invocation, Optional.empty(),
                    true);
            JdbcSourceMutationPreparations.issueIndexObservation(connection, original, observation);
            return observation;
        });
    }

    @Override public Optional<LanceOfficialIndexAuthority.ObservationIssued> reopenIndexObservation(
            LanceOfficialIndexAuthority.Issued issued) {
        return indexTransaction(issued, (connection, original, owner) ->
                JdbcSourceMutationPreparations.hasIndexObservation(connection, original)
                        ? JdbcSourceMutationPreparations.readIndexObservation(connection, original,
                                verifiedIndex(connection, original)) : Optional.empty());
    }

    private static LanceOfficialIndexAuthority.ObservationIssued requireIndexObservation(Connection connection,
            LanceOfficialIndexAuthority.Issued issued, LanceOfficialIndexAuthority.ObservationIssued proposed)
            throws SQLException {
        var original = JdbcSourceMutationPreparations.readIndexObservation(connection, issued,
                verifiedIndex(connection, issued)).orElseThrow();
        if (!java.security.MessageDigest.isEqual(original.request().digest(), proposed.request().digest())
                || !sameMutationInvocation(original.invocation(), proposed.invocation())) {
            throw new IllegalArgumentException("Official index observation differs from its original invocation");
        }
        return original;
    }

    @Override public LanceOfficialIndexAuthority.ObservationIssued joinIndexObservation(
            LanceOfficialIndexAuthority.Issued issued, LanceOfficialIndexAuthority.ObservationIssued proposed,
            LanceOfficialIndexEvidence.Observed actual) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var observation = requireIndexObservation(connection, original, proposed);
            var result = LanceOfficialIndexEvidence.reopenObserved(observation.request(), actual.bytes());
            if (observation.joined().isPresent()) {
                if (!java.security.MessageDigest.isEqual(observation.joined().orElseThrow().digest(),
                        result.digest())) {
                    throw new IllegalArgumentException(
                            "Official index observation differs from original joined result");
                }
                return observation;
            }
            requireIndexLease(observation.request().lease(), owner);
            requireCurrentMutationBase(connection, original.request().proposal().source());
            JdbcSourceMutationPreparations.joinIndexObservation(connection, original, observation, result);
            return new LanceOfficialIndexAuthority.ObservationIssued(observation.request(), observation.invocation(),
                    Optional.of(result), false);
        });
    }

    @Override public SourceSnapshot adoptIndex(LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.ObservationIssued proposed) {
        return indexTransaction(issued, (connection, original, owner) -> {
            var observation = requireIndexObservation(connection, original, proposed);
            observation.joined().orElseThrow();
            var reservation = original.request().reservation();
            var proposal = original.request().proposal();
            var next = proposal.target();
            var verified = observation.request().verified();
            var reference = new AcceptedSourceSnapshot(deployment, next.key().tenant(), next.tableId(),
                    next.generation(), next.datasetUri(), next.version(), reservation.manifestRelativePath(),
                    java.util.HexFormat.of().parseHex(verified.manifest().sha256()), next.schemaSha256(),
                    verified.manifest().revision().sizeBytes(), proposal.source().reference().namingScheme(),
                    reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
            var accepted = byFingerprint(connection, reservation.base(), reservation.fingerprint());
            if (accepted.isPresent()) {
                if (!sameReference(accepted.orElseThrow().reference(), reference)
                        || !Arrays.equals(accepted.orElseThrow().table().payload(), next.payload())
                        || accepted.orElseThrow().table().rows() != next.rows()) {
                    throw new IllegalStateException("Official index differs from its original accepted publication");
                }
                return accepted.orElseThrow();
            }
            requireCurrentMutationBase(connection, proposal.source());
            var prepared = registerIndexOutputs(connection, reservation, reference, original.joined().orElseThrow(),
                    next.rows());
            JdbcSourceMutationPreparations.retainIndexTransaction(connection, original, verified.transaction());
            JdbcSourceExactClosures.adoptIndexClosure(connection, original, observation, prepared);
            acceptCandidate(connection, reservation, prepared, next);
            updateMutationHead(connection, reservation.base(), next);
            return new SourceSnapshot(next, reference);
        });
    }

    private PreparedSourcePublication registerIndexOutputs(Connection connection,
            SourcePublicationReservation reservation, AcceptedSourceSnapshot reference,
            LanceOfficialIndexEvidence.Prepared candidate, long rows) throws SQLException {
        var objects = candidate.candidate().outputs().stream().map(output ->
                new SourceObjectPage.ObjectReference(output.relativePath(), output.target().sizeBytes(),
                        SourceObjectPurpose.SOURCE)).sorted(java.util.Comparator.comparing(
                                SourceObjectPage.ObjectReference::relativePath)).toList();
        byte[] inventory = SourceObjectPage.digest(objects);
        var prepared = new PreparedSourcePublication(reference, rows, objects.size(), inventory,
                reservation.baseSnapshot().orElseThrow().membershipId());
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                new SourceObjectPage(0, "", objects, inventory, true));
        return prepared;
    }

    /** Separately enrolled Worker maintenance; regular COMPACT cannot acquire a merge issuance. */
    @Override
    public RealtimeMergeAuthority realtimeMergeAuthority() {
        return new RealtimeMerge();
    }

    private final class RealtimeMerge implements RealtimeMergeAuthority {
        private <T> T withPlan(Generation generation, boolean create, SqlOperation<T> action) {
            var plan = generation.preparation();
            var owner = currentOwner.apply(plan.executionId());
            return sourceMutationTransaction(plan.executionId(), generation.source(), owner, c -> {
                JdbcRealtimeMergeCalls.requireLease(plan, owner);
                var base = generation.source().table();
                requireBase(head(c, base.key(), true), base);
                guard.requireRealtimeMergeAuthority(c, plan.principal(), base.key(),
                        generation.authorizationScope().toByteArray());
                requireInput(c, generation);
                var original = JdbcRealtimeMergeCalls.original(c, plan);
                if (original.isEmpty()) {
                    if (!create) throw new IllegalStateException("Missing original realtime merge enrollment");
                    var reservation = generation.reservation();
                    insertMutationReservation(c, reservation, owner);
                    JdbcSourceExactClosures.enroll(c, deployment, reservation);
                    JdbcRealtimeMergeCalls.register(c, generation);
                } else {
                    var stored = original.orElseThrow();
                    if (!Arrays.equals(stored.scope(), generation.authorizationScope().toByteArray())
                            || !Arrays.equals(stored.target(), generation.target().payload())) {
                        throw new IllegalStateException("Realtime merge differs from its original target or scope");
                    }
                }
                requireScopedReservation(c, generation.reservation());
                if (!"PREPARING".equals(requireReservation(c, generation.reservation(), false))) {
                    throw new IllegalStateException("Realtime merge has no pending publication");
                }
                return action.execute(c);
            });
        }

        private void requireInput(Connection c, Generation generation) throws SQLException {
            var selection = generation.selection();
            var base = generation.source().reference();
            var held = JdbcRetainedSourceSnapshotAuthority.byPublication(c, deployment,
                    new JdbcRetainedSourceSnapshotAuthority.Hold(selection.key(), selection.owner(),
                            RetainedSourceSnapshotOperation.VALIDATE),
                    SourceRetentionIdentity.from(base), retainedReads());
            var initialized = JdbcRealtimeEventAcceptedSource.initialized(c, deployment, base);
            var original = new JdbcRetainedRealtimeEventStages.Selection(selection.key(), base, selection.owner(),
                    selection.commitFingerprint(), selection.stream(), selection.checkpoint(), selection.source());
            var page = JdbcRetainedRealtimeEventStages.read(c, original, "", 1);
            if (!initialized.key().equals(selection.key()) || !sameReference(held.reference(), base)
                    || !page.nextStageSha256().isEmpty() || page.stages().size() != 1) {
                throw new IllegalStateException("Realtime merge must use the exact original singleton event stage");
            }
            var accepted = JdbcSourceExactClosures.accepted(c, base).orElseThrow();
            generation.requireInput(retainedEventStage(page.stages().get(0)), initialized.transaction(),
                    accepted.manifest());
        }

        @Override
        public Issued issueCommand(Generation generation, Command command, String endpoint) {
            command.requireGeneration(generation);
            var owner = currentOwner.apply(command.executionId());
            return withPlan(generation, command.preparing(), c ->
                    JdbcRealtimeMergeCalls.issue(c, generation, command, endpoint, owner));
        }

        @Override
        public void joinCommand(Generation generation, Reply reply) {
            reply.command().requireGeneration(generation);
            if (reply.command().writing()) {
                JdbcObjectAcknowledgement.record(recorded -> withPlan(generation, false, c -> {
                    JdbcRealtimeMergeCalls.join(c, generation, reply);
                    return new PendingAcknowledgement(reply.acknowledgedRevision(), recorded);
                }), () -> withPlan(generation, false, c -> JdbcRealtimeMergeCalls.acknowledged(c, generation, reply)));
                return;
            }
            withPlan(generation, false, c -> {
                JdbcRealtimeMergeCalls.join(c, generation, reply);
                return null;
            });
        }

        @Override
        public void requireCommandProof(Command plan) {
            var base = plan.source();
            var owner = currentOwner.apply(plan.executionId());
            transaction(c -> {
                AuthorizationTransactionGate.lockPublication(c);
                requireExecutionOwner(c, owner);
                JdbcRealtimeMergeCalls.requireLease(plan, owner);
                guard.requireCatalog(c, base.tenant());
                var key = JdbcRealtimeEventAcceptedSource.requireInitialized(c, deployment, base);
                var current = head(c, key, true);
                var accepted = retainedSnapshot(c, current);
                if (!sameReference(base, accepted.reference())) {
                    throw new IllegalStateException("Original realtime base changed before Worker entry");
                }
                var original = JdbcRealtimeMergeCalls.original(c, plan).orElseThrow();
                guard.requireRealtimeMergeAuthority(c, plan.principal(), key, original.scope());
                var reservation = mutationReservation(plan.executionId(), accepted,
                        plan.fingerprint());
                requireScopedReservation(c, reservation);
                var call = JdbcRealtimeMergeCalls.lookup(c, plan).orElseThrow();
                if (!"PREPARING".equals(requireReservation(c, reservation, false)) || call.reply().isPresent()) {
                    throw new IllegalStateException("Original realtime merge command has already joined");
                }
                JdbcSourcePreparationInvocations.requirePendingIndex(c, call.invocation(), owner);
                requireExecutionOwner(c, owner);
                return null;
            });
        }

        @Override
        public SourceMutationOutput.Transfer mergeMetadata(Prepared prepared) {
            return new MetadataTransfer(prepared);
        }

        private final class MetadataTransfer implements SourceMutationOutput.Transfer {
            private final Prepared prepared;

            MetadataTransfer(Prepared prepared) {
                this.prepared = prepared;
            }

            private <T> T access(SourceMutationOutput output, SqlOperation<T> operation) {
                return withPlan(prepared.generation(), false, c -> {
                    var original = JdbcRealtimeMergeCalls.prepared(c, prepared.generation());
                    if (!original.sameResult(prepared)
                            || !original.frozen(output.kind()).output().equals(output)) {
                        throw new IllegalArgumentException("Realtime output differs from its original metadata");
                    }
                    return operation.execute(c);
                });
            }
            @Override public SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind) {
                return prepared.frozen(kind);
            }
            @Override public Optional<SourceMutationOutput.Recorded> inspect(SourceMutationOutput output) {
                return access(output, c -> JdbcSourceOutputSlots.REALTIME.read(c, output));
            }
            @Override public SourceMutationOutput.Recorded reserve(SourceMutationOutput output) {
                return access(output, c -> JdbcSourceOutputSlots.REALTIME.reserve(c, output));
            }
            @Override public void start(SourceMutationOutput output) {
                access(output, c -> {
                    JdbcSourceOutputSlots.REALTIME.start(c, output);
                    return null;
                });
            }
            @Override public void acknowledge(SourceMutationOutput output, ExactObjectRevision revision) {
                JdbcObjectAcknowledgement.record(recorded -> access(output, c -> {
                    JdbcSourceOutputSlots.REALTIME.acknowledge(c, output, revision);
                    return new PendingAcknowledgement(revision, recorded);
                }), () -> acknowledged(output));
            }
            @Override public ExactObjectRevision acknowledged(SourceMutationOutput output) {
                return access(output, c -> JdbcSourceOutputSlots.REALTIME.acknowledged(c, output));
            }
            @Override public ExactReceipt confirm(SourceMutationOutput output,
                    ExactObjectRevision revision, String digest) {
                return access(output, c -> JdbcSourceOutputSlots.REALTIME.confirm(c, output, revision, digest));
            }
        }

        @Override public SourceSnapshot adoptMerge(Generation generation) {
            return withPlan(generation, false, c -> {
                var prepared = JdbcRealtimeMergeCalls.prepared(c, generation);
                var outputs = JdbcRealtimeMergeCalls.outputs(c, prepared, true);
                var observer = JdbcRealtimeMergeCalls.observer(c, prepared, outputs);
                JdbcRealtimeMergeCalls.lookup(c, prepared.retirement()).orElseThrow().reply().orElseThrow();
                var next = generation.target();
                var reservation = generation.reservation();
                var manifest = outputs.manifest();
                var candidate = new AcceptedSourceSnapshot(deployment, next.key().tenant(), next.tableId(),
                        next.generation(), next.datasetUri(), next.version(), reservation.manifestRelativePath(),
                        java.util.HexFormat.of().parseHex(manifest.sha256()), next.schemaSha256(),
                        manifest.revision().sizeBytes(), generation.source().reference().namingScheme(),
                        generation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
                var objects = List.of(SourceMutationOutputKind.MANIFEST, SourceMutationOutputKind.TRANSACTION,
                        SourceMutationOutputKind.DATA).stream().map(kind -> kind == SourceMutationOutputKind.DATA
                                ? prepared.data() : prepared.frozen(kind).output())
                        .map(slot -> new SourceObjectPage.ObjectReference(slot.relativePath(),
                                slot.target().sizeBytes(), SourceObjectPurpose.SOURCE))
                        .sorted(java.util.Comparator.comparing(SourceObjectPage.ObjectReference::relativePath))
                        .toList();
                byte[] inventory = SourceObjectPage.digest(objects);
                var publication = new PreparedSourcePublication(candidate, next.rows(), objects.size(), inventory,
                        generation.source().reference().membershipId());
                JdbcSourceObjectRegistrar.register(c, deployment, reservation, publication,
                        new SourceObjectPage(0, "", objects, inventory, true));
                JdbcSourceExactClosures.adoptRealtimeMerge(c, reservation, publication, outputs, observer);
                acceptCandidate(c, reservation, publication, next);
                updateMutationHead(c, generation.source().table(), next);
                return new SourceSnapshot(next, candidate);
            });
        }
    }

    @Override public void requireRealtimeInitializationProof(RealtimeEventInitializationEvidence.CommandProof proof) {
        var reference = proof.source();
        if (!deployment.equals(reference.deployment())) {
            throw new IllegalArgumentException("Realtime initialization belongs to another original deployment");
        }
        var owner = currentOwner.apply(proof.executionId());
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, owner);
            if (proof.fencingToken() != owner.fencingToken() || !proof.ownerId().equals(owner.ownerId())
                    || !proof.ownerIncarnation().equals(owner.ownerIncarnation())
                    || proof.deadlineEpochMs() <= System.currentTimeMillis()
                    || proof.deadlineEpochMs() > owner.expiresAt().toEpochMilli()) {
                throw new IllegalStateException("Realtime command requires its current original mutation owner");
            }
            guard.requireCatalog(connection, reference.tenant());
            var target = JdbcSourceMutationIntents.eventTarget(
                    connection, proof.executionId(), proof.fingerprint(), reference);
            requireStableIncarnation(head(connection, target.key(), true), target);
            JdbcRealtimeEventAcceptedSource.require(connection, deployment, reference);
            var source = byRealtimeFingerprint(connection, target, reference.membershipId()).orElseThrow();
            if (!sameReference(source.reference(), reference)) {
                throw new IllegalStateException("Realtime command differs from original accepted source");
            }
            var intent = new SourceRealtimeEventInitializationIntent(proof.executionId(), source, target);
            var original = reopenRealtimeInitialization(connection, intent, owner).orElseThrow().issued();
            proof.requirePreparation(original);
            requireCurrentRealtimeBase(connection, source);
            var reservation = original.reservation();
            requireScopedReservation(connection, reservation);
            if (!"PREPARING".equals(requireReservation(connection, reservation, false))) {
                throw new IllegalStateException("Realtime command is outside its original publication state");
            }
            if (proof.operation() == RealtimeInitializationOperation.PREPARE) {
                if (original.joined().isPresent()) {
                    throw new IllegalStateException("Original realtime preparation has already joined");
                }
                JdbcSourcePreparationInvocations.requirePendingIndex(connection, original.invocation(), owner);
            } else {
                var outputs = proof.outputs();
                requireRealtimeOutputs(connection, original, outputs);
                var observation = JdbcSourceMutationPreparations.readEventObservation(
                        connection, original, outputs).orElseThrow();
                proof.requireObservation(observation.request());
                if (observation.joined().isPresent()) {
                    throw new IllegalStateException("Original realtime observation has already joined");
                }
                JdbcSourcePreparationInvocations.requirePendingIndex(connection, observation.invocation(), owner);
            }
            requireExecutionOwner(connection, owner);
            return null;
        });
    }

    @Override public SourceSnapshot reopenRealtimeInitializationSource(SourceTableState selector, String executionId,
            String principal, byte[] authorizationScope) {
        var owner = currentOwner.apply(executionId);
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, owner);
            guard.requireSchemaMutationAuthority(connection, principal, selector.key(), authorizationScope);
            guard.requireCatalog(connection, selector.key().tenant());
            var current = head(connection, selector.key(), true);
            requireStableIncarnation(current, selector);
            if (selector.version() > current.version()) {
                throw new IllegalStateException("Original realtime source version is not visible");
            }
            var retained = retainedSnapshot(connection, selector);
            requireStableIncarnation(retained.table(), selector);
            if (retained.table().revision() != selector.revision()
                    || !Arrays.equals(retained.table().payload(), selector.payload())) {
                throw new IllegalStateException("Original realtime source differs from its selected definition");
            }
            JdbcRealtimeEventAcceptedSource.require(connection, deployment, retained.reference());
            requireExecutionOwner(connection, owner);
            return retained;
        });
    }

    @Override public void requireAcceptedRealtimeInitialization(AcceptedSourceSnapshot reference, String executionId,
            String principal, byte[] authorizationScope) {
        if (!deployment.equals(reference.deployment()) || reference.version() != 2) {
            throw new IllegalArgumentException("Realtime verification requires the original initialized v2");
        }
        var owner = currentOwner.apply(executionId);
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, owner);
            guard.requireCatalog(connection, reference.tenant());
            var key = JdbcRealtimeEventAcceptedSource.requireInitialized(connection, deployment, reference);
            guard.requireSchemaMutationAuthority(connection, principal, key, authorizationScope);
            var current = head(connection, key, true);
            if (!sameReference(retainedSnapshot(connection, current).reference(), reference)) {
                throw new IllegalStateException("Realtime verification differs from original initialized v2");
            }
            requireExecutionOwner(connection, owner);
            return null;
        });
    }

    @Override public ExactReceipt realtimeOriginalTransaction(SourceRealtimeEventInitializationIntent intent) {
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            requireCurrentRealtimeBase(connection, intent.base());
            return JdbcLanceOrdinaryFinalSlots.sealedTransaction(connection, intent.base().reference());
        });
    }

    @Override public Issuance issueRealtimeInitialization(SourceRealtimeEventInitializationIntent intent,
            Request request, String endpoint, byte[] authorizationScope) {
        request.requireEvent(intent);
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var previous = reopenRealtimeInitialization(connection, intent, expected);
            if (previous.isPresent()) {
                var stored = previous.orElseThrow();
                if (!stored.issued().request().same(request)
                        || !Arrays.equals(stored.authorizationScope(), authorizationScope)) {
                    throw new IllegalArgumentException("Realtime initialization differs from original durable request");
                }
                return stored.issued();
            }
            requireMutationLease(request, expected);
            guard.requireSchemaMutationAuthority(connection, request.principal(),
                    intent.base().table().key(), authorizationScope);
            requireCurrentRealtimeBase(connection, intent.base());
            requireOriginalMutationSource(connection, intent.base(), request);
            request.requireOriginalEventTransaction(JdbcLanceOrdinaryFinalSlots.sealedTransaction(
                    connection, intent.base().reference()), intent);
            JdbcSourceMutationIntents.record(connection, intent, expected);
            var reservation = mutationReservation(intent.executionId(), intent.base(), request.fingerprint());
            insertMutationReservation(connection, reservation, expected);
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, expected, 0, "",
                    endpoint, request.digest());
            JdbcSourceMutationPreparations.insert(connection, reservation, invocation, request, authorizationScope);
            return new Issuance(reservation, invocation, request, Optional.empty(), true);
        });
    }

    @Override public Optional<Issuance> reopenRealtimeInitialization(SourceRealtimeEventInitializationIntent intent) {
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection ->
                reopenRealtimeInitialization(connection, intent, expected)
                        .map(JdbcSourceMutationPreparations.Stored::issued));
    }

    private Optional<JdbcSourceMutationPreparations.Stored> reopenRealtimeInitialization(Connection connection,
            SourceRealtimeEventInitializationIntent intent, ExecutionAnchor owner) throws SQLException {
        var fingerprint = JdbcSourceMutationPreparations.fingerprint(connection, intent.executionId());
        if (fingerprint.isEmpty()) return Optional.empty();
        JdbcSourceMutationIntents.requireRecorded(connection, intent, owner);
        var reservation = mutationReservation(intent.executionId(), intent.base(), fingerprint.orElseThrow());
        var stored = JdbcSourceMutationPreparations.readEvent(connection, reservation, intent).orElseThrow();
        guard.requireSchemaMutationAuthority(connection, stored.principal(), intent.base().table().key(),
                stored.authorizationScope());
        stored.issued().request().requireOriginalEventTransaction(JdbcLanceOrdinaryFinalSlots.sealedTransaction(
                connection, intent.base().reference()), intent);
        return Optional.of(stored);
    }

    private Issuance requireOriginalRealtimeInitialization(Connection connection,
            SourceRealtimeEventInitializationIntent intent, ExecutionAnchor owner, Issuance issued)
            throws SQLException {
        var original = reopenRealtimeInitialization(connection, intent, owner).orElseThrow().issued();
        if (!original.request().same(issued.request())
                || !sameMutationInvocation(original.invocation(), issued.invocation())) {
            throw new IllegalArgumentException("Realtime initialization belongs to another original invocation");
        }
        return original;
    }

    @Override public Issuance joinRealtimeInitialization(SourceRealtimeEventInitializationIntent intent,
            Issuance issued, Response result) {
        issued.request().requireResponse(result);
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRealtimeInitialization(connection, intent, expected, issued);
            if (original.joined().isPresent()) {
                if (!original.joined().orElseThrow().same(result)) {
                    throw new IllegalArgumentException("Realtime initialization differs from original joined result");
                }
                return original;
            }
            requireCurrentRealtimeBase(connection, intent.base());
            JdbcSourceMutationPreparations.join(connection, original, result);
            return original.joined(result);
        });
    }

    @Override public Optional<SourceMutationOutput.Recorded> inspectRealtimeOutput(
            SourceRealtimeEventInitializationIntent intent, Issuance issued, SourceMutationOutput output) {
        return realtimeOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.read(c, output));
    }

    @Override public SourceMutationOutput.Recorded reserveRealtimeOutput(SourceRealtimeEventInitializationIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return realtimeOutputTransaction(intent, issued, output, c -> JdbcSourceMutationOutputs.reserve(c, output));
    }

    @Override public void startRealtimeOutput(SourceRealtimeEventInitializationIntent intent, Issuance issued,
            SourceMutationOutput output) {
        realtimeOutputTransaction(intent, issued, output, c -> {
            requireCurrentMutationBase(c, intent.base());
            JdbcSourceMutationOutputs.start(c, output);
            return null;
        });
    }

    @Override public void acknowledgeRealtimeOutput(SourceRealtimeEventInitializationIntent intent, Issuance issued,
            SourceMutationOutput output, ExactObjectRevision revision) {
        JdbcObjectAcknowledgement.record(recorded -> realtimeOutputTransaction(intent, issued, output, c -> {
            JdbcSourceMutationOutputs.acknowledge(c, output, revision);
            return new PendingAcknowledgement(revision, recorded);
        }), () -> acknowledgedRealtimeOutput(intent, issued, output));
    }

    @Override public ExactObjectRevision acknowledgedRealtimeOutput(SourceRealtimeEventInitializationIntent intent,
            Issuance issued, SourceMutationOutput output) {
        return realtimeOutputTransaction(intent, issued, output,
                c -> JdbcSourceMutationOutputs.acknowledged(c, output));
    }

    @Override public ExactReceipt confirmRealtimeOutput(SourceRealtimeEventInitializationIntent intent, Issuance issued,
            SourceMutationOutput output, ExactObjectRevision revision, String observedSha256) {
        return realtimeOutputTransaction(intent, issued, output,
                c -> JdbcSourceMutationOutputs.confirm(c, output, revision, observedSha256));
    }

    private <T> T realtimeOutputTransaction(SourceRealtimeEventInitializationIntent intent,
            Issuance issued, SourceMutationOutput output, SqlOperation<T> operation) {
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRealtimeInitialization(connection, intent, expected, issued);
            if (!original.frozenEventOutput(output.kind()).output().equals(output)) {
                throw new IllegalArgumentException("Realtime output differs from the durable original candidate");
            }
            return operation.execute(connection);
        });
    }

    @Override public SourceRealtimeEventInitializationAuthority.ObservationIssued issueRealtimeObservation(
            SourceRealtimeEventInitializationIntent intent, Issuance issued,
            RealtimeEventInitializationEvidence.Verified outputs,
            RealtimeEventInitializationEvidence.Observation observation, String endpoint) {
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRealtimeInitialization(connection, intent, expected, issued);
            observation.requireOriginal(original);
            if (!observation.outputs().equals(outputs)) {
                throw new IllegalArgumentException(
                        "Realtime observation differs from the verified output receipt pair");
            }
            requireRealtimeOutputs(connection, original, outputs);
            var previous = JdbcSourceMutationPreparations.readEventObservation(connection, original, outputs);
            if (previous.isPresent()) return previous.orElseThrow();
            requireCurrentRealtimeBase(connection, intent.base());
            if (observation.fencingToken() != expected.fencingToken()
                    || !observation.ownerId().equals(expected.ownerId())
                    || !observation.ownerIncarnation().equals(expected.ownerIncarnation())
                    || observation.deadlineEpochMs() <= System.currentTimeMillis()
                    || observation.deadlineEpochMs() > expected.expiresAt().toEpochMilli()
                    || endpoint.equals(original.invocation().workerEndpoint())) {
                throw new IllegalStateException(
                        "Realtime observation requires an independent current original invocation");
            }
            var reservation = original.reservation();
            var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, expected, 1,
                    reservation.manifestRelativePath(), endpoint, observation.digest());
            var proposed = new SourceRealtimeEventInitializationAuthority.ObservationIssued(observation,
                    invocation, Optional.empty(), true);
            JdbcSourceMutationPreparations.issueEventObservation(connection, original, proposed);
            return proposed;
        });
    }

    private static void requireRealtimeOutputs(Connection connection, Issuance original,
            RealtimeEventInitializationEvidence.Verified outputs) throws SQLException {
        outputs.requireOriginal(original);
        JdbcSourceMutationOutputs.requireVerified(connection,
                original.frozenEventOutput(SourceMutationOutputKind.MANIFEST).output(), outputs.manifest());
        JdbcSourceMutationOutputs.requireVerified(connection,
                original.frozenEventOutput(SourceMutationOutputKind.TRANSACTION).output(), outputs.transaction());
    }

    @Override public SourceRealtimeEventInitializationAuthority.ObservationIssued joinRealtimeObservation(
            SourceRealtimeEventInitializationIntent intent, Issuance issued,
            SourceRealtimeEventInitializationAuthority.ObservationIssued observation,
            RealtimeEventInitializationEvidence.Observed response) {
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRealtimeInitialization(connection, intent, expected, issued);
            var retained = requireRealtimeObservation(connection, original, observation);
            response.requireOriginal(retained.request());
            if (retained.joined().isPresent()) {
                if (!retained.joined().orElseThrow().same(response)) {
                    throw new IllegalArgumentException("Realtime observation differs from its original joined result");
                }
                return retained;
            }
            requireCurrentRealtimeBase(connection, intent.base());
            JdbcSourceMutationPreparations.joinEventObservation(connection, original, retained, response);
            return retained.joined(response);
        });
    }

    private static SourceRealtimeEventInitializationAuthority.ObservationIssued requireRealtimeObservation(
            Connection connection, Issuance original,
            SourceRealtimeEventInitializationAuthority.ObservationIssued observation) throws SQLException {
        var verified = observation.request().outputs();
        requireRealtimeOutputs(connection, original, verified);
        var retained = JdbcSourceMutationPreparations.readEventObservation(connection, original, verified)
                .orElseThrow();
        if (!retained.request().same(observation.request())
                || !sameMutationInvocation(retained.invocation(), observation.invocation())) {
            throw new IllegalArgumentException("Realtime observation differs from its durable original issuance");
        }
        return retained;
    }

    @Override public SourceSnapshot adoptRealtimeInitialization(SourceRealtimeEventInitializationIntent intent,
            Issuance issued, SourceRealtimeEventInitializationAuthority.ObservationIssued observation) {
        var expected = currentOwner.apply(intent.executionId());
        return realtimeMutationTransaction(intent.executionId(), intent.base(), expected, connection -> {
            var original = requireOriginalRealtimeInitialization(connection, intent, expected, issued);
            var retained = requireRealtimeObservation(connection, original, observation);
            retained.joined().orElseThrow().requireOriginal(retained.request());
            var outputs = retained.request().outputs();
            var reservation = original.reservation();
            var next = intent.target();
            var result = original.joined().orElseThrow();
            var reference = new AcceptedSourceSnapshot(deployment, next.key().tenant(), next.tableId(),
                    next.generation(), next.datasetUri(), next.version(), reservation.manifestRelativePath(),
                    result.manifestDigest(), next.schemaSha256(), outputs.manifest().revision().sizeBytes(),
                    intent.base().reference().namingScheme(), reservation.fingerprint(), deployment.revision(),
                    reservation.exactRevisionScopeSha256());
            var accepted = byRealtimeFingerprint(connection, reservation.base(), reservation.fingerprint());
            if (accepted.isPresent()) {
                if (!sameReference(accepted.orElseThrow().reference(), reference)
                        || accepted.orElseThrow().table().rows() != 0
                        || !Arrays.equals(accepted.orElseThrow().table().payload(), next.payload())) {
                    throw new IllegalStateException(
                            "Realtime initialization differs from original accepted publication");
                }
                return accepted.orElseThrow();
            }
            requireCurrentRealtimeBase(connection, intent.base());
            var prepared = registerMutationOutputs(connection, reservation, reference, 0, outputs.manifest(),
                    outputs.transaction(), result.transactionRelativePath(), Optional.empty());
            JdbcSourceMutationPreparations.retainTransaction(connection, original,
                    result.transactionRelativePath(), outputs.transaction());
            JdbcSourceExactClosures.adoptRealtimeEventClosure(connection, original, prepared, retained);
            acceptCandidate(connection, reservation, prepared, next);
            updateMutationHead(connection, intent.base().table(), next);
            return new SourceSnapshot(next, reference);
        });
    }

    private void requireCurrentRealtimeBase(Connection connection, SourceSnapshot selected) throws SQLException {
        var base = selected.table();
        requireBase(head(connection, base.key(), true), base);
        var original = retainedSnapshot(connection, base);
        if (!sameReference(original.reference(), selected.reference()) || base.version() != 1) {
            throw new IllegalStateException("Realtime mutation requires its original accepted empty v1");
        }
        JdbcRealtimeEventAcceptedSource.require(connection, deployment, original.reference());
    }

    private Optional<SourceSnapshot> byRealtimeFingerprint(Connection connection, SourceTableState base,
            String fingerprint) throws SQLException {
        var snapshot = retainedFingerprint(connection, base, fingerprint);
        if (snapshot.isPresent()) {
            JdbcRealtimeEventAcceptedSource.require(connection, deployment, snapshot.orElseThrow().reference());
        }
        return snapshot;
    }

    private <T> T realtimeMutationTransaction(String executionId, SourceSnapshot selected, ExecutionAnchor expected,
            SqlOperation<T> operation) {
        return sourceMutationTransaction(executionId, selected, expected, operation, connection -> {
            if (selected.reference().version() != 1) {
                throw new IllegalStateException("Realtime initialization requires its original empty CREATE");
            }
            JdbcRealtimeEventAcceptedSource.require(connection, deployment, selected.reference());
            return null;
        });
    }

    private <T> T schemaMutationTransaction(SourceSchemaEvolutionIntent intent, ExecutionAnchor expected,
            SqlOperation<T> operation) {
        return sourceMutationTransaction(intent.executionId(), intent.base(), expected, operation);
    }

    private <T> T sourceMutationTransaction(String executionId, SourceSnapshot selected, ExecutionAnchor expected,
            SqlOperation<T> operation) {
        return sourceMutationTransaction(executionId, selected, expected, operation, connection -> {
            var base = selected.table();
            JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, base.datasetUri(),
                    selected.reference().exactRevisionScopeSha256());
            return null;
        });
    }

    private <T> T sourceMutationTransaction(String executionId, SourceSnapshot selected, ExecutionAnchor expected,
            SqlOperation<T> operation, SqlOperation<Void> requireSource) {
        if (!executionId.equals(expected.executionId())
                || !deployment.equals(selected.reference().deployment())) {
            throw new IllegalArgumentException("Source mutation belongs to another owner or deployment");
        }
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var base = selected.table();
            guard.requireCatalog(connection, base.key().tenant());
            requireStableIncarnation(head(connection, base.key(), true), base);
            requireSource.execute(connection);
            T result = operation.execute(connection);
            requireExecutionOwner(connection, expected);
            return result;
        });
    }

    private Optional<JdbcSourceMutationPreparations.Stored> reopenMutation(Connection connection,
            SourceSchemaEvolutionIntent intent, ExecutionAnchor expected) throws SQLException {
        var fingerprint = JdbcSourceMutationPreparations.fingerprint(connection, intent.executionId());
        if (fingerprint.isEmpty()) {
            return Optional.empty();
        }
        JdbcSourceMutationIntents.requireRecorded(connection, intent, expected);
        var reservation = schemaMutationReservation(intent, fingerprint.orElseThrow());
        var stored = JdbcSourceMutationPreparations.read(connection, reservation, intent).orElseThrow();
        stored.issued().request().requireSchema(intent);
        guard.requireSchemaMutationAuthority(connection, stored.principal(), intent.base().table().key(),
                stored.authorizationScope());
        return Optional.of(stored);
    }

    private Issuance requireOriginalMutation(Connection connection,
            SourceSchemaEvolutionIntent intent,
            ExecutionAnchor owner, Issuance issued) throws SQLException {
        var original = reopenMutation(connection, intent, owner).orElseThrow().issued();
        if (!original.request().same(issued.request())
                || !sameMutationInvocation(original.invocation(), issued.invocation())) {
            throw new IllegalArgumentException("Schema mutation belongs to another durable invocation");
        }
        return original;
    }

    private void requireCurrentSchemaMutationBase(Connection connection, SourceSchemaEvolutionIntent intent)
            throws SQLException {
        requireCurrentMutationBase(connection, intent.base());
    }

    private void requireCurrentMutationBase(Connection connection, SourceSnapshot selected) throws SQLException {
        var base = selected.table();
        requireBase(head(connection, base.key(), true), base);
        var accepted = exactSnapshot(connection, base);
        if (!sameReference(accepted.reference(), selected.reference())
                || JdbcSourceExactClosures.accepted(connection, accepted.reference()).isEmpty()) {
            throw new IllegalStateException("Source mutation requires its original accepted exact source");
        }
    }

    private static void requireOriginalMutationSource(Connection connection, SourceSnapshot selected, Request request)
            throws SQLException {
        request.requireOriginalClosure(
                JdbcSourceExactClosures.accepted(connection, selected.reference()).orElseThrow());
    }

    private static SourcePublicationReservation schemaMutationReservation(SourceSchemaEvolutionIntent intent,
            String fingerprint) {
        return mutationReservation(intent.executionId(), intent.base(), fingerprint);
    }

    private static SourcePublicationReservation mutationReservation(String executionId, SourceSnapshot selected,
            String fingerprint) {
        return new SourcePublicationReservation(selected.table(), executionId, fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest", Optional.of(selected.reference()),
                selected.reference().exactRevisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private void insertMutationReservation(Connection connection, SourcePublicationReservation reservation,
            ExecutionAnchor owner) throws SQLException {
        var base = reservation.base();
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,intent_owner_id,
                    intent_owner_incarnation,intent_owner_token,inherited_membership,
                    exact_revision_scope_sha256,exact_receipt_protocol)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'PREPARING',?,?,?,?,?,?,?,?,?)
                """)) {
            int p = 1;
            statement.setString(p++, reservation.fingerprint());
            statement.setString(p++, reservation.executionId());
            statement.setString(p++, deployment.catalog());
            statement.setString(p++, deployment.incarnation());
            statement.setLong(p++, deployment.revision());
            statement.setString(p++, base.key().tenant());
            statement.setString(p++, base.key().table().schema());
            statement.setString(p++, base.key().table().table());
            statement.setString(p++, base.tableId());
            statement.setString(p++, base.datasetUri());
            statement.setLong(p++, base.generation());
            statement.setLong(p++, base.revision());
            statement.setLong(p++, base.version());
            statement.setString(p++, reservation.manifestRelativePath());
            statement.setLong(p++, Math.addExact(base.version(), 1));
            statement.setBytes(p++, base.schemaSha256());
            statement.setString(p++, owner.ownerId());
            statement.setString(p++, owner.ownerIncarnation());
            statement.setLong(p++, owner.fencingToken());
            statement.setString(p++, reservation.baseSnapshot().orElseThrow().membershipId());
            statement.setString(p++, reservation.exactRevisionScopeSha256());
            statement.setInt(p, reservation.receiptProtocol());
            statement.executeUpdate();
        }
    }

    private void updateMutationHead(Connection connection, SourceTableState previous, SourceTableState next)
            throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE managed_source_heads SET revision=?,visible_version=?,"
                + "row_count=?,schema_sha256=?,payload=? WHERE " + HEAD_KEY
                + " AND revision=? AND visible_version=?")) {
            int p = 1;
            statement.setLong(p++, next.revision());
            statement.setLong(p++, next.version());
            statement.setLong(p++, next.rows());
            statement.setBytes(p++, next.schemaSha256());
            statement.setBytes(p++, next.payload());
            statement.setString(p++, deployment.catalog());
            statement.setString(p++, deployment.incarnation());
            statement.setString(p++, next.key().tenant());
            statement.setString(p++, next.key().table().schema());
            statement.setString(p++, next.key().table().table());
            statement.setLong(p++, previous.revision());
            statement.setLong(p, previous.version());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Source mutation lost its original head CAS");
            }
        }
    }

    /** Private read-only evidence authority bound to this catalog deployment's external registrations. */
    public JdbcExternalLanceEvidence externalLanceEvidence() {
        return new JdbcExternalLanceEvidence(dataSource, deployment, executionFence);
    }

    /** Independent metadata-only original format registration; no managed publication or Lance evidence. */
    public JdbcExternalTableMetadata externalTableMetadata() {
        return new JdbcExternalTableMetadata(dataSource, deployment, executionFence);
    }

    @Override public void registerExternal(ExternalSourceRegistration registration) {
        transaction(connection -> {
            guard.requireCatalog(connection, registration.key().tenant());
            externalSources.register(connection, registration);
            return null;
        });
    }

    @Override public Optional<ExternalSourceRegistration> loadExternal(SourceTableKey key) {
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            return externalSources.load(connection, key);
        });
    }

    @Override public void unregisterExternal(ExternalSourceRegistration expected) {
        transaction(connection -> {
            guard.requireCatalog(connection, expected.key().tenant());
            externalSources.unregister(connection, expected);
            return null;
        });
    }

    /** Original DDL retirement releases only the exact reference under its own transaction fence. */
    public void unregisterExternal(ExternalSourceRegistration expected, ExecutionAnchor owner, Runnable requireLocal) {
        Objects.requireNonNull(requireLocal);
        transaction(connection -> {
            requireExecutionOwner(connection, owner);
            requireLocal.run();
            guard.requireCatalog(connection, expected.key().tenant());
            externalSources.unregister(connection, expected);
            requireExecutionOwner(connection, owner);
            requireLocal.run();
            return null;
        });
    }

    @Override
    public Optional<SourceSnapshot> retainedGenerationOutput(SourceTableKey key,
            org.pangrova.connector.api.metadata.RetainedGenerationOutput.Receipt receipt) {
        if (!key.table().equals(receipt.table())) {
            throw new IllegalArgumentException("Generation retention lookup differs from its original table");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            return JdbcRetainedSourceSnapshotAuthority.generationOutput(
                    connection, deployment, key, receipt, retainedReads());
        });
    }

    @Override
    public Optional<GenerationOutputRetirement> generationOutputRetirement(SourceTableKey key,
            org.pangrova.connector.api.metadata.RetainedGenerationOutput.Receipt receipt) {
        if (!key.table().equals(receipt.table())) {
            throw new IllegalArgumentException("Generation retirement lookup differs from its original table");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            return JdbcRetainedSourceSnapshotAuthority.generationRetirement(
                    connection, deployment, key, receipt, retainedReads());
        });
    }

    @Override public SourceSnapshot pinRetainedSnapshot(SourceTableKey key, long version,
            TableIdentity identity,
            SnapshotPinOwner owner) {
        return retainedSnapshot(key, version, identity, owner, RetainedSourceSnapshotOperation.PIN);
    }

    @Override public SourceSnapshot validateRetainedSnapshot(SourceTableKey key, long version,
            TableIdentity identity,
            SnapshotPinOwner owner) {
        return retainedSnapshot(key, version, identity, owner, RetainedSourceSnapshotOperation.VALIDATE);
    }

    @Override public void unpinRetainedSnapshot(SourceTableKey key, long version,
            TableIdentity identity,
            SnapshotPinOwner owner) {
        retainedSnapshot(key, version, identity, owner, RetainedSourceSnapshotOperation.RELEASE);
    }

    private SourceSnapshot retainedSnapshot(SourceTableKey key, long version,
            TableIdentity identity, SnapshotPinOwner owner, RetainedSourceSnapshotOperation operation) {
        if (version <= 0 || !identity.format().equals("LANCE") || !identity.hasFormatUuid()) {
            throw new IllegalArgumentException("Retained Lance snapshot requires an exact positive version");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            return JdbcRetainedSourceSnapshotAuthority.byTable(connection, deployment,
                    new JdbcRetainedSourceSnapshotAuthority.Hold(key, owner, operation), version, identity,
                    retainedReads(owner, operation));
        });
    }

    @Override public SourceSnapshot pinRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            SnapshotPinOwner owner) {
        return retainedPublication(key, identity, owner, RetainedSourceSnapshotOperation.PIN);
    }

    @Override public SourceSnapshot validateRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            SnapshotPinOwner owner) {
        return retainedPublication(key, identity, owner, RetainedSourceSnapshotOperation.VALIDATE);
    }

    @Override public void unpinRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            SnapshotPinOwner owner) {
        retainedPublication(key, identity, owner, RetainedSourceSnapshotOperation.RELEASE);
    }

    @Override
    public LanceBlobStageEvidence.AcceptedField retainedBlobField(SourceTableKey key,
            SnapshotPinOwner owner, AcceptedSourceSnapshot source) {
        if (!source.deployment().equals(deployment) || !source.tenant().equals(key.tenant())) {
            throw new IllegalArgumentException("Retained Blob differs from source deployment");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            requireHeldMedia(connection, new JdbcRetainedSourceSnapshotAuthority.Hold(key, owner,
                    RetainedSourceSnapshotOperation.VALIDATE), source);
            return JdbcLanceBlobStages.acceptedField(connection, source);
        });
    }

    @Override
    public org.pangrova.protocol.catalog.OriginalRetainedFile pinRetainedStageFile(
            StageFileSnapshotAuthority.Publication publication) {
        var source = publication.snapshot();
        if (!source.deployment().equals(deployment)) {
            throw new IllegalArgumentException("Managed FILE differs from its selected catalog deployment");
        }
        return transaction(connection -> {
            requireExecutionOwner(connection, publication.owner());
            guard.requireCatalog(connection, publication.key().tenant());
            requireHeldMedia(connection, new JdbcRetainedSourceSnapshotAuthority.Hold(publication.key(),
                    publication.pin(), RetainedSourceSnapshotOperation.PIN), source);
            var resolved = JdbcRetainedStageFile.resolve(connection, publication);
            requireExecutionOwner(connection, publication.owner());
            return resolved;
        });
    }

    @Override
    public ExactObjectRevision pinRetainedStageFile(StageFileSnapshotAuthority.Selection selection) {
        return retainedStageFile(selection, RetainedSourceSnapshotOperation.PIN);
    }

    @Override
    public ExactObjectRevision requireRetainedStageFile(StageFileSnapshotAuthority.Selection selection) {
        return retainedStageFile(selection, RetainedSourceSnapshotOperation.VALIDATE);
    }

    private ExactObjectRevision retainedStageFile(StageFileSnapshotAuthority.Selection selection,
            RetainedSourceSnapshotOperation operation) {
        var source = selection.snapshot();
        if (!source.deployment().equals(deployment)) {
            throw new IllegalArgumentException("Retained Stage FILE differs from its original catalog deployment");
        }
        return transaction(connection -> {
            requireExecutionOwner(connection, selection.owner());
            guard.requireCatalog(connection, selection.key().tenant());
            requireHeldMedia(connection, new JdbcRetainedSourceSnapshotAuthority.Hold(selection.key(),
                    selection.pin(), operation), source);
            // If there is no positive Stage FILE root, even a new pin rolls back with this transaction.
            var revision = JdbcRetainedStageFile.requireOriginal(connection, selection);
            requireExecutionOwner(connection, selection.owner());
            return revision;
        });
    }

    private void requireHeldMedia(Connection connection, JdbcRetainedSourceSnapshotAuthority.Hold hold,
            AcceptedSourceSnapshot expected) throws SQLException {
        var held = JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment, hold,
                SourceRetentionIdentity.from(expected), retainedReads());
        if (!sameReference(held.reference(), expected)) {
            throw new IllegalStateException("Retained media differs from its exact accepted snapshot");
        }
    }

    @Override
    public Optional<SourceSnapshot> reopenRealtimeMergedBase(SourceTableState selected) {
        if (selected.version() != 3 || !selected.datasetUri().startsWith("s3://")) return Optional.empty();
        return transaction(connection -> {
            guard.requireCatalog(connection, selected.key().tenant());
            var current = head(connection, selected.key(), false);
            requireStableIncarnation(current, selected);
            if (selected.version() > current.version()) {
                throw new IllegalStateException("Realtime merge version is not visible");
            }
            var retained = retainedSnapshot(connection, selected);
            requireBase(retained.table(), selected);
            if (retained.table().rows() != selected.rows()) {
                throw new IllegalStateException("Realtime merge differs from its accepted row count");
            }
            var merged = JdbcRealtimeEventAcceptedSource.merged(connection, deployment, retained.reference());
            if (merged.isEmpty()) return Optional.empty();
            if (!merged.orElseThrow().key().equals(selected.key())) {
                throw new IllegalStateException("Retained realtime generation belongs to another table");
            }
            return Optional.of(retained);
        });
    }

    @Override
    public RealtimeEventHistoryAuthority.Page readRetainedEventStagePage(
            RealtimeEventHistoryAuthority.Selection selection, String afterStageSha256, int limit) {
        var base = selection.base();
        if (!base.deployment().equals(deployment)) {
            throw new IllegalArgumentException("Realtime event history differs from its original catalog deployment");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, selection.key().tenant());
            var expected = SourceRetentionIdentity.from(base);
            JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment,
                    new JdbcRetainedSourceSnapshotAuthority.Hold(selection.key(), selection.owner(),
                            RetainedSourceSnapshotOperation.VALIDATE), expected, retainedReads());
            var selected = new JdbcRetainedRealtimeEventStages.Selection(selection.key(), base, selection.owner(),
                    selection.commitFingerprint(), selection.stream(), selection.checkpoint(), selection.source());
            var page = JdbcRetainedRealtimeEventStages.read(connection, selected, afterStageSha256, limit);
            var retained = JdbcRealtimeEventAcceptedSource.retained(connection, deployment, base);
            if (!retained.key().equals(selection.key())) {
                throw new IllegalStateException("Original realtime transaction belongs to another table");
            }
            return new RealtimeEventHistoryAuthority.Page(selection.commitFingerprint(), expected, selection.source(),
                    selection.stream(), selection.checkpoint(), page.stages().stream()
                        .map(JdbcManagedSourceCatalog::retainedEventStage).toList(), page.nextStageSha256(),
                    retained.transaction(), retained.data());
        });
    }

    private static RealtimeEventHistoryAuthority.Stage retainedEventStage(JdbcRetainedRealtimeEventStages.Stage stage) {
        var terminal = stage.terminal();
        var extent = stage.extent();
        return new RealtimeEventHistoryAuthority.Stage(terminal.stageSha256(), terminal.fragmentSha256(),
                terminal.eventStoreIncarnation(), terminal.shardId(), terminal.shardVersion(), terminal.writerEpoch(),
                extent.topic(), extent.partition(), extent.firstOffset(), extent.lastOffsetExclusive(), extent.rows(),
                stage.original(), stage.originalObjectReadBytes());
    }

    /** Pin only the exact accepted original S3 publication with an independently observed B-tree. */
    public Optional<Integer> pinObservedScalarIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner owner) {
        return pinObservedScalarIndex(key, source, field, queryId, owner, 1);
    }

    /** Match the admitted scalar read profile before taking its original query hold. */
    public Optional<Integer> pinObservedScalarIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner owner, int segments) {
        if (segments < 1 || segments > 3) {
            throw new IllegalArgumentException("Unsupported original scalar index read profile");
        }
        return pinObservedIndex(key, source, field, queryId, owner, "CREATE_SCALAR_INDEX", segments, false)
                .map(ObservedIndexAdmission::fieldId);
    }

    /** No alternate source or newly observed object can supply partial coverage. */
    public Optional<ObservedIndexAdmission> pinObservedResidualScalarIndex(SourceTableKey key,
            AcceptedSourceSnapshot source, String field, String queryId, SnapshotPinOwner owner) {
        return pinObservedIndex(key, source, field, queryId, owner, "CREATE_SCALAR_INDEX", 2, true);
    }

    public record ObservedIndexAdmission(int fieldId, String residualSha256Hex) {
        public com.google.protobuf.ByteString residualSha256() {
            return com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(residualSha256Hex));
        }
    }

    /** Require an independently observed vector or text publication before an exact ranked read. */
    public Optional<Integer> pinObservedSearchIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner owner) {
        return pinObservedIndex(key, source, field, queryId, owner, "CREATE_OFFICIAL_INDEX", 0, false)
                .map(ObservedIndexAdmission::fieldId);
    }

    private Optional<ObservedIndexAdmission> pinObservedIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner owner, String operation, int scalarSegments,
            boolean residual) {
        boolean oss = source.datasetUri().startsWith("oss://");
        if (!source.deployment().equals(deployment) || !source.tenant().equals(key.tenant())
                || !(source.datasetUri().startsWith("s3://") || (oss && "CREATE_SCALAR_INDEX".equals(operation)
                    && scalarSegments == 1 && !residual))) {
            throw new IllegalArgumentException("Index selection differs from source deployment");
        }
        if (!owner.equals(new SnapshotPinOwner("index-read:" + queryId, 0, source.membershipId()))) {
            throw new IllegalArgumentException("Index selection differs from the original query hold");
        }
        var expected = currentOwner.apply(queryId);
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var observed = JdbcAcceptedLanceIndex.find(connection, key, source, Optional.of(field), operation);
            if (observed.isEmpty()) {
                if (scalarSegments == 0) {
                    return pinRetainedOfficialIndex(connection, key, source, field, owner);
                }
                if (oss || scalarSegments != 1 || residual) return Optional.empty();
                var remapped = JdbcAcceptedLanceIndex.selectRemappedField(connection, key, source, field);
                if (remapped.isEmpty()) return Optional.empty();
                pinQualifiedIndex(connection, key, source, owner);
                return remapped.map(value -> new ObservedIndexAdmission(value, ""));
            }
            var index = observed.orElseThrow();
            String residualSha = "";
            if (scalarSegments == 0) {
                var originalMembers = index.officialMembers(source);
                var required = originalMembers.stream().map(receipt -> new CatalogObjectMembership.Required(
                        receipt.uri(), receipt.revision().sizeBytes())).toList();
                var retained = JdbcSourceExactClosures.selectAcceptedMembers(connection, source, required);
                if (!originalMembers.equals(retained.receipts())) {
                    throw new IllegalStateException(
                            "Accepted official index differs from its original object versions");
                }
            } else {
                if (index.isResidual() != residual) return Optional.empty();
                var coverage = index.coverage(source, residual);
                if (coverage.segments().size() != scalarSegments) return Optional.empty();
                var retained = JdbcSourceExactClosures.selectAcceptedMembers(
                        connection, source, coverage.requiredMembers());
                coverage.requireOriginalMembers(retained.receipts());
                if (residual) {
                    residualSha = java.util.HexFormat.of().formatHex(coverage.residualSha256().toByteArray());
                }
            }
            pinQualifiedIndex(connection, key, source, owner);
            return Optional.of(new ObservedIndexAdmission(index.fieldId(), residualSha));
        });
    }

    private Optional<ObservedIndexAdmission> pinRetainedOfficialIndex(Connection connection, SourceTableKey key,
            AcceptedSourceSnapshot source, String field, SnapshotPinOwner owner) throws SQLException {
        var current = JdbcAcceptedLanceIndex.find(connection, key, source, Optional.empty(), "CREATE_OFFICIAL_INDEX");
        if (current.isEmpty()) return Optional.empty();
        try (var statement = connection.prepareStatement("""
                SELECT parent.* FROM managed_source_publications child
                JOIN managed_source_publications parent ON parent.fingerprint=child.inherited_membership
                    AND parent.catalog_name=child.catalog_name AND parent.catalog_incarnation=child.catalog_incarnation
                    AND parent.tenant_id=child.tenant_id AND parent.table_id=child.table_id
                    AND parent.schema_name=child.schema_name AND parent.table_name=child.table_name
                    AND parent.generation=child.generation AND parent.dataset_uri=child.dataset_uri
                    AND parent.exact_revision_scope_sha256=child.exact_revision_scope_sha256
                    AND parent.published_version=child.base_version AND parent.state='ACCEPTED'
                WHERE child.fingerprint=? AND child.catalog_name=? AND child.catalog_incarnation=?
                    AND child.tenant_id=? AND child.table_id=? AND child.published_version=?
                    AND child.state='ACCEPTED' AND child.base_version=child.published_version-1
                """)) {
            statement.setString(1, source.membershipId());
            statement.setString(2, source.deployment().catalog());
            statement.setString(3, source.deployment().incarnation());
            statement.setString(4, key.tenant());
            statement.setString(5, source.tableId());
            statement.setLong(6, source.version());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var parent = mapSnapshot(rows).reference();
                var historical = JdbcAcceptedLanceIndex.find(connection, key, parent,
                        Optional.of(field), "CREATE_OFFICIAL_INDEX");
                if (historical.isEmpty()) return Optional.empty();
                var previous = historical.orElseThrow();
                var originals = previous.officialMembers(parent);
                var required = originals.stream().map(receipt -> new CatalogObjectMembership.Required(
                        receipt.uri(), receipt.revision().sizeBytes())).toList();
                var retained = JdbcSourceExactClosures.selectAcceptedMembers(connection, source, required);
                current.orElseThrow().requireOfficialRetention(source, parent, retained.closure(), originals);
                if (current.orElseThrow().fieldId() == previous.fieldId() || !originals.equals(retained.receipts())) {
                    throw new IllegalStateException("Current official index hold changes retained object identity");
                }
                pinQualifiedIndex(connection, key, source, owner);
                return Optional.of(new ObservedIndexAdmission(previous.fieldId(), ""));
            }
        }
    }

    private void pinQualifiedIndex(Connection connection, SourceTableKey key, AcceptedSourceSnapshot source,
            SnapshotPinOwner owner) throws SQLException {
        var hold = new JdbcRetainedSourceSnapshotAuthority.Hold(key, owner, RetainedSourceSnapshotOperation.PIN);
        if (source.datasetUri().startsWith("oss://")) {
            JdbcRetainedSourceSnapshotAuthority.byObservedOssBtree(connection, deployment, hold,
                    SourceRetentionIdentity.from(source), ossIndexReads());
        } else {
            JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment, hold,
                    SourceRetentionIdentity.from(source), retainedReads());
        }
    }

    private JdbcRetainedSourceSnapshotAuthority.ReadAccess ossIndexReads() {
        return new JdbcRetainedSourceSnapshotAuthority.ReadAccess(
                (connection, key) -> head(connection, key, false), this::mapSnapshot,
                (connection, snapshot) -> requireOriginalOrdinaryClosureRead(connection, snapshot.reference()));
    }

    private SourceSnapshot retainedPublication(SourceTableKey key, SourceRetentionIdentity expected,
            SnapshotPinOwner owner, RetainedSourceSnapshotOperation operation) {
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            var hold = new JdbcRetainedSourceSnapshotAuthority.Hold(key, owner, operation);
            if (operation == RetainedSourceSnapshotOperation.VALIDATE && owner.indexId().startsWith("index-read:")
                    && owner.generation() == 0 && expected.membershipId().equals(owner.attemptId())) {
                var current = head(connection, key, false);
                if (current != null && current.datasetUri().startsWith("oss://")) {
                    return JdbcRetainedSourceSnapshotAuthority.byObservedOssBtree(connection, deployment,
                            hold, expected, ossIndexReads());
                }
            }
            return JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment, hold, expected,
                    retainedReads(owner, operation));
        });
    }

    @Override public void pinIcebergScalarOwner(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.PhysicalSourceOwner physical) {
        transaction(c -> {
            JdbcIcebergScalarPins.bind(c, deployment, key, publication, owner, physical, false);
            return null;
        });
    }

    @Override public void verifyIcebergScalarRelease(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.PhysicalSourceOwner physical) {
        transaction(c -> {
            JdbcIcebergScalarPins.bind(c, deployment, key, publication, owner, physical, true);
            return null;
        });
    }

    @Override public List<org.pangrova.connector.api.index.SnapshotPinReference> icebergScalarPins(
            SourceTableKey key, Optional<String> index) {
        return transaction(c -> JdbcIcebergScalarPins.list(c, deployment, key, index));
    }

    @Override public void pinIcebergRetainedOwner(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            SnapshotPinOwner owner) {
        transaction(connection -> {
            JdbcIcebergRetainedOwners.pin(connection, deployment, key, publication, owner);
            return null;
        });
    }

    @Override public void validateIcebergRetainedOwner(SourceTableKey key,
            RetainedIcebergSnapshot.Identity publication, SnapshotPinOwner owner) {
        transaction(connection -> {
            JdbcIcebergRetainedOwners.validate(connection, deployment, key, publication, owner);
            return null;
        });
    }

    @Override public Optional<Boolean> retireIcebergRetainedOwner(SourceTableKey key, long snapshot,
            TableIdentity table, SnapshotPinOwner owner, boolean uncertain) {
        return transaction(connection -> JdbcIcebergRetainedOwners.retire(
                connection, deployment, key, snapshot, table, owner, uncertain));
    }

    private JdbcRetainedSourceSnapshotAuthority.ReadAccess retainedReads() {
        return new JdbcRetainedSourceSnapshotAuthority.ReadAccess(
                (connection, key) -> head(connection, key, false), this::mapSnapshot, this::requireSnapshotScope);
    }

    private JdbcRetainedSourceSnapshotAuthority.ReadAccess retainedReads(SnapshotPinOwner owner,
            RetainedSourceSnapshotOperation operation) {
        if (!owner.isTrainingDataset()) return retainedReads();
        return new JdbcRetainedSourceSnapshotAuthority.ReadAccess(
                (connection, key) -> head(connection, key, false), this::mapSnapshot, (connection, accepted) -> {
                    var reference = accepted.reference();
                    if (JdbcLanceBlobExtentParents.acceptedExtentIfEnrolled(connection, reference)) {
                        if (operation == RetainedSourceSnapshotOperation.PIN) {
                            throw new IllegalStateException(
                                    "Typed extent Dataset requires its independently qualified owner");
                        }
                        requireOriginalExtentSeal(connection, reference, true);
                        return;
                    }
                    if (reference.datasetUri().startsWith("oss://")) {
                        if (reference.exactRevisionScopeSha256().isEmpty()
                                || JdbcLanceBlobStages.hasOriginalOssSeal(connection, reference, false)) {
                            throw new SecurityException("Dataset hold requires an exact ordinary OSS publication");
                        }
                        // A separate signed reader must still confirm the hold before reading any object.
                        requireOriginalOrdinaryClosureRead(connection, reference);
                    } else {
                        requireSnapshotScope(connection, accepted);
                    }
                });
    }

    @Override public Optional<RetainedLogicalRowIdentity> retainedLogicalRowIdentity(SourceTableState base) {
        return transaction(connection -> {
            guard.requireCatalog(connection, base.key().tenant());
            requireBase(head(connection, base.key(), false), base);
            JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
            if (base.version() == 0) return Optional.empty();
            return JdbcLogicalRowIdentityAuthority.identity(connection, deployment, exactSnapshot(connection, base));
        });
    }

    @Override public LogicalRowIdRange reserveLogicalRowIds(SourceTableState base, String executionId,
            String logicalWriterId, int rangeSequence, LogicalRowIdOperation operation, long count) {
        ExecutionAnchor expected = currentOwner.apply(executionId);
        if (!expected.executionId().equals(executionId)) {
            throw new SecurityException("Logical row identity execution owner differs");
        }
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, base.key().tenant());
            requireBase(head(connection, base.key(), true), base);
            JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
            if (base.version() == 0) throw new IllegalStateException("Logical row identity requires an accepted base");
            var range = JdbcLogicalRowIdentityAuthority.reserve(connection, deployment, exactSnapshot(connection, base),
                    expected, logicalWriterId, rangeSequence, operation, count);
            requireExecutionOwner(connection, expected);
            return range;
        });
    }

    @Override public SourcePublicationReservation reserve(SourceTableState base, List<byte[]> fragments,
        DistributedWriteCommitContext context) {
        ExecutionAnchor expected = currentOwner.apply(context.executionId());
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, context.executionId());
            requireIntent(intent, base, context, fragments);
            if (intent.state() == WriteCommitState.ABORTED) {
                throw new IllegalStateException("Source has an abort barrier");
            }
            requireProvenanceOwner(intent, expected);
            guard.requireWriteAuthority(connection, intent);
            guard.requireCatalog(connection, base.key().tenant());
            requireBase(head(connection, base.key(), true), base);
            boolean originalBlob = originalOssBlob(intent);
            if (JdbcLanceOrdinaryWinners.ordinary(intent)) {
                JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                        base.key().tenant(), base.datasetUri());
            } else if (originalBlob) {
                JdbcSourceNamespace.projectManagedOssWriteLocation(connection, deployment,
                        base.key().tenant(), base.datasetUri());
            } else {
                JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
            }
            var baseSnapshot = base.version() == 0 ? Optional.<AcceptedSourceSnapshot>empty()
                : Optional.of((originalOssExtentAppend(intent) ? exactOriginalOssExtentSnapshot(connection, base)
                        : originalBlob ? exactOriginalOssBlobSnapshot(connection, base)
                        : exactSnapshot(connection, base, JdbcLanceOrdinaryWinners.ordinary(intent))).reference());
            var authority = JdbcSourceRevisionReceipts.findAuthority(connection, context.commitFingerprint());
            var originalAuthority = authority.orElse(null);
            if (originalAuthority == null) {
                String scope = JdbcLanceOrdinaryWinners.ordinary(intent)
                        ? JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                                base.key().tenant(), base.datasetUri()).revisionScopeSha256()
                        : originalBlob ? JdbcSourceNamespace.projectManagedOssWriteLocation(connection, deployment,
                                base.key().tenant(), base.datasetUri()).revisionScopeSha256()
                                : JdbcSourceNamespace.exactRevisionScope(connection, deployment, base.datasetUri());
                originalAuthority = JdbcSourceRevisionReceipts.Authority.newReservation(scope);
            }
            var reservation = new SourcePublicationReservation(base, context.executionId(),
                context.commitFingerprint(),
                "_pangrova/prepared/" + context.commitFingerprint() + ".manifest", baseSnapshot,
                originalAuthority.scope(), originalAuthority.protocol());
            var ordinary = JdbcLanceOrdinaryWinners.ordinary(intent)
                    ? JdbcLanceOrdinaryWinners.require(connection, intent, reservation) : null;
            insertReservation(connection, reservation, intent);
            // Historical V1/V2 reservations retain their original proof protocol on recovery.
            var stored = JdbcSourceRevisionReceipts.requireAuthority(connection, reservation.fingerprint());
            var original = reservation.withRevisionAuthority(stored.scope(), stored.protocol());
            requireReservation(connection, original, false);
            requireScopedReservation(connection, original);
            if (ordinary != null) {
                JdbcSourceExactClosures.enroll(connection, deployment, original);
                JdbcWriteCommitJournal.markOrdinarySourcePublication(connection, intent, expected.fencingToken());
                JdbcLanceOrdinaryWinners.enrollPublication(connection, ordinary);
            }
            requireExecutionOwner(connection, expected);
            return original;
        });
    }

    @Override
    public Optional<SourceSnapshot> currentObservedOssBtree(SourceTableKey key) {
        return transaction(c -> {
            guard.requireCatalog(c, key.tenant());
            var current = head(c, key, false);
            if (current == null || current.version() <= 0 || !current.datasetUri().startsWith("oss://")
                    || !"lance".equals(guard.currentDeclaration(c).provider())) {
                return Optional.empty();
            }
            var snapshot = retainedSnapshot(c, current);
            if (!JdbcSourceExactClosures.isObservedOssBtree(c, snapshot.reference())) return Optional.empty();
            requireOriginalOrdinaryClosureRead(c, snapshot.reference());
            return Optional.of(snapshot);
        });
    }

    @Override
    public Optional<SourceSnapshot> currentOssMutationTarget(SourceTableKey key) {
        return transaction(c -> {
            guard.requireCatalog(c, key.tenant());
            var current = head(c, key, false);
            if (current == null || current.version() <= 0 || !current.datasetUri().startsWith("oss://")
                    || !"lance".equals(guard.currentDeclaration(c).provider())) {
                return Optional.empty();
            }
            return Optional.of(exactSnapshot(c, current, true));
        });
    }

    @Override
    public SourceSnapshot requireCurrentOssMutationTarget(AcceptedSourceSnapshot expected) {
        if (!expected.deployment().equals(deployment) || !expected.datasetUri().startsWith("oss://")
                || expected.version() <= 0 || expected.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Expected the original current OSS mutation target");
        }
        return transaction(c -> requireCurrentOssMutationTarget(c, expected));
    }

    private SourceSnapshot requireCurrentOssMutationTarget(Connection c, AcceptedSourceSnapshot expected)
            throws SQLException {
        guard.requireCatalog(c, expected.tenant());
        try (var statement = c.prepareStatement("""
                SELECT * FROM managed_source_heads
                WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND table_id=?
                  AND generation=? AND visible_version=? AND dataset_uri=? FOR SHARE
                """)) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setString(3, expected.tenant());
            statement.setString(4, expected.tableId());
            statement.setLong(5, expected.generation());
            statement.setLong(6, expected.version());
            statement.setString(7, expected.datasetUri());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original OSS mutation head changed");
                var current = mapHead(rows);
                if (rows.next()) throw new IllegalStateException("Ambiguous OSS mutation target");
                var held = exactSnapshot(c, current, true);
                if (!sameReference(expected, held.reference())) {
                    throw new IllegalStateException("Original OSS mutation membership changed");
                }
                return held;
            }
        }
    }

    @Override
    public LanceSourceDefinitions.AppendBase reopenOrdinaryAppendBase(SourceTableState original) {
        if (org.pangrova.common.file.StorageObjectScope.remoteProvider(original.datasetUri()).isEmpty()
                || original.version() <= 0) {
            throw new IllegalArgumentException("Ordinary APPEND requires its original accepted remote head");
        }
        return transaction(connection -> {
            guard.requireCatalog(connection, original.key().tenant());
            requireBase(head(connection, original.key(), false), original);
            var accepted = exactSnapshot(connection, original, true);
            var manifest = JdbcLanceOrdinaryFinalSlots.appendParent(connection, accepted.reference()).manifest();
            return new LanceSourceDefinitions.AppendBase(accepted, manifest);
        });
    }

    @Override
    public LanceOrdinaryPublication reopenOrdinaryPublication(SourcePublicationReservation reservation) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, connection -> {
            String state = requireReservation(connection, reservation, false);
            if (!("PREPARING".equals(state) || "PREPARED".equals(state))) {
                throw new IllegalStateException("Ordinary publication requires its exact unpublished reservation");
            }
            requireScopedReservation(connection, reservation);
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            return JdbcLanceOrdinaryWinners.require(connection, intent, reservation);
        });
    }

    @Override
    public Optional<FrozenStagePreparation> frozenStagePreparation(String executionId, String tenant,
            String principal, SourcePublicationReservation reservation,
            FrozenStageCatalog catalog) {
        return transaction(c -> JdbcFrozenStagePreparation.read(c, executionId, tenant, principal, reservation,
                catalog));
    }

    @Override
    public SourcePrepareInvocation issueOrdinaryPreparation(SourcePublicationReservation reservation,
            LanceOrdinaryPreparationRequest original, String endpoint) {
        var expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, c -> {
            requireReservation(c, reservation, false);
            requireScopedReservation(c, reservation);
            requireBase(head(c, reservation.base().key(), true), reservation.base());
            var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
            JdbcLanceOrdinaryWinners.require(c, intent, reservation);
            JdbcLanceOrdinaryPreparation.requirePublicationOwner(c, reservation);
            JdbcLanceOrdinaryPreparation.requireOriginal(original, reservation, intent, expected);
            var frozenStage = JdbcFrozenStagePreparation.read(c, original.executionId(), intent.tenantId(),
                    intent.principal(), reservation, FrozenStageCatalog.from(original.catalog()));
            original.requireFrozenStage(frozenStage);
            JdbcFrozenStagePreparation.requireRegisteredInventory(c, frozenStage);
            if (!original.invocationId().isEmpty()
                    || !endpoint.equals(JdbcLanceOrdinaryPreparation.registeredEndpoint(c, original))) {
                throw new IllegalArgumentException("Ordinary preparation target differs from its registration");
            }
            JdbcLanceOrdinaryPreparation.requireFirstInvocation(c, reservation);
            return JdbcSourcePreparationInvocations.issue(c, reservation, expected, 0, "", endpoint,
                    original.digest());
        });
    }

    @Override
    public LanceOrdinaryPublicationInvocation reopenOrdinaryPreparation(
            LanceOrdinaryPreparationRequest.Authenticated authenticated) {
        var original = authenticated.original();
        var expected = currentOwner.apply(original.executionId());
        return transaction(c -> requireIssuedOrdinaryPreparation(c, original, expected));
    }

    private LanceOrdinaryPublicationInvocation requireIssuedOrdinaryPreparation(Connection c,
            LanceOrdinaryPreparationRequest original, ExecutionAnchor expected) throws SQLException {
        return requireOrdinaryPreparation(c, original, expected, null);
    }

    private LanceOrdinaryPublicationInvocation requireOrdinaryPreparation(Connection c,
            LanceOrdinaryPreparationRequest original, ExecutionAnchor expected, byte[] joinedCandidate)
            throws SQLException {
        AuthorizationTransactionGate.lockPublication(c);
        requireExecutionOwner(c, expected);
        var intent = JdbcWriteCommitJournal.lockIntent(c, original.executionId());
        var key = JdbcLanceOrdinaryPreparation.publicationKey(c, original);
        var base = head(c, key, true);
        var authority = JdbcSourceRevisionReceipts.requireAuthority(c, original.fingerprint());
        var reservation = new SourcePublicationReservation(base, original.executionId(),
                original.fingerprint(), "_pangrova/prepared/" + original.fingerprint()
                    + ".manifest", base.version() == 0 ? Optional.empty()
                            : Optional.of(exactSnapshot(c, base, true).reference()),
                authority.scope(), authority.protocol());
        requireReservationIntent(reservation, intent);
        requireProvenanceOwner(intent, expected);
        guard.requireWriteAuthority(c, intent);
        guard.requireCatalog(c, key.tenant());
        requireReservation(c, reservation, false);
        requireScopedReservation(c, reservation);
        var publication = JdbcLanceOrdinaryWinners.require(c, intent, reservation);
        JdbcLanceOrdinaryPreparation.requirePublicationOwner(c, reservation);
        JdbcLanceOrdinaryPreparation.requireOriginal(original, reservation, intent, expected);
        var frozenStage = JdbcFrozenStagePreparation.read(c, original.executionId(), intent.tenantId(),
                intent.principal(), reservation, FrozenStageCatalog.from(original.catalog()));
        original.requireFrozenStage(frozenStage);
        JdbcFrozenStagePreparation.requireRegisteredInventory(c, frozenStage);
        var issuance = JdbcSourcePreparationInvocations.requireOrdinaryCandidate(c, reservation, expected,
                original.invocationId(), JdbcLanceOrdinaryPreparation.registeredEndpoint(c, original),
                original.digest(), joinedCandidate);
        requireExecutionOwner(c, expected);
        return new LanceOrdinaryPublicationInvocation(issuance, publication);
    }

    @Override
    public LanceOrdinaryFinalObjects.Session openOrdinaryFinalObjects(
            LanceOrdinaryPreparationRequest.Authenticated authenticated,
            LanceOrdinaryFinalObjects.Candidate candidate) {
        var original = authenticated.original();
        var expected = currentOwner.apply(original.executionId());
        original.requireObservedProjection(candidate);
        byte[] joined = candidate.joinedSha256();
        return transaction(c -> {
            var confirmed = requireOrdinaryPreparation(c, original, expected, joined);
            // Receipt arrives after the actual SDK and all its reads join, before final provider I/O.
            // Its immutable digest remains real even if the subsequent physical publication is interrupted.
            candidate.outputs(confirmed.publication());
            JdbcSourcePreparationInvocations.acknowledge(c, confirmed.publication().reservation(),
                    confirmed.issuance(), joined, candidate.observedStageProjection(), candidate.removedDataPaths());
            var table = JdbcLanceOrdinaryFinalSlots.requireTable(c, deployment, confirmed.publication());
            return new JdbcLanceOrdinaryFinalSlots(confirmed, candidate, deployment, table,
                    new JdbcLanceOrdinaryFileSlots.Transactions() {
                        @Override
                        public <T> T run(JdbcLanceOrdinaryFileSlots.Operation<T> operation) {
                            return transaction(connection -> {
                                var current = requireOrdinaryPreparation(connection, original, expected, joined);
                                JdbcSourcePreparationInvocations.requireJoinedResponse(connection,
                                        current.issuance(), joined);
                                T result = operation.run(connection);
                                requireExecutionOwner(connection, expected);
                                return result;
                            });
                        }
                    }, new JdbcLanceOrdinaryFileSlots.Transactions() {
                        @Override
                        public <T> T run(JdbcLanceOrdinaryFileSlots.Operation<T> operation) {
                            return transaction(connection -> {
                                requireRetainedFinalAcknowledgement(connection, confirmed, expected, joined);
                                return operation.run(connection);
                            });
                        }
                    });
        });
    }

    /** Preserve an actual already-started original provider receipt; never re-open execution authority here. */
    private void requireRetainedFinalAcknowledgement(Connection c, LanceOrdinaryPublicationInvocation confirmed,
            ExecutionAnchor issuedOwner, byte[] joined) throws SQLException {
        var reservation = confirmed.publication().reservation();
        var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
        requireReservation(c, reservation, true);
        requireReservationIntent(reservation, intent);
        requireProvenanceOwner(intent, issuedOwner);
        if (!JdbcLanceOrdinaryWinners.ordinary(intent)) {
            throw new IllegalStateException("Original final acknowledgement lacks its ordinary retained intent");
        }
        var authority = JdbcSourceRevisionReceipts.requireAuthority(c, reservation.fingerprint());
        if (!authority.scope().equals(reservation.exactRevisionScopeSha256())
                || authority.protocol() != reservation.receiptProtocol()) {
            throw new IllegalStateException("Original final acknowledgement differs from its retained scope");
        }
        var invocation = confirmed.issuance();
        JdbcSourcePreparationInvocations.requireOrdinaryCandidate(c, reservation, issuedOwner,
                invocation.invocationId(), invocation.workerEndpoint(), invocation.requestSha256(), joined);
        JdbcSourcePreparationInvocations.requireJoinedResponse(c, invocation, joined);
    }

    @Override
    public LanceOrdinaryFinalObjects.RecoveryDecision recoverOrdinaryFinalObjects(
            SourcePublicationReservation reservation) {
        var expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, c -> {
            var publication = requireOrdinaryRecoveryOwner(c, reservation);
            var original = JdbcSourcePreparationInvocations.originalOrdinary(c, reservation);
            if (original.isEmpty()) return new LanceOrdinaryFinalObjects.RecoveryDecision(false, Optional.empty());
            var retained = original.orElseThrow();
            if (retained.joined().isEmpty()) {
                return new LanceOrdinaryFinalObjects.RecoveryDecision(true, Optional.empty());
            }
            var invocation = new LanceOrdinaryPublicationInvocation(retained.issuance(), publication);
            var table = JdbcLanceOrdinaryFinalSlots.requireTable(c, deployment, publication);
            var plan = JdbcLanceOrdinaryFinalSlots.recovery(c, invocation, deployment, table,
                    retained.joined().orElseThrow(), retained.observedStage(), retained.removedDataPaths());
            return new LanceOrdinaryFinalObjects.RecoveryDecision(true,
                    plan.map(value -> recoverySession(reservation, expected, value)));
        });
    }

    private LanceOrdinaryPublication requireOrdinaryRecoveryOwner(Connection c,
            SourcePublicationReservation reservation) throws SQLException {
        requireScopedReservation(c, reservation);
        requireBase(head(c, reservation.base().key(), true), reservation.base());
        if (!"PREPARING".equals(requireReservation(c, reservation, false))) {
            throw new IllegalStateException("Ordinary recovery requires its original unpublished candidate");
        }
        var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
        var publication = JdbcLanceOrdinaryWinners.require(c, intent, reservation);
        JdbcLanceOrdinaryPreparation.requirePublicationOwner(c, reservation);
        return publication;
    }

    private LanceOrdinaryFinalObjects.RecoverySession recoverySession(SourcePublicationReservation reservation,
            ExecutionAnchor expected, LanceOrdinaryFinalObjects.RecoveryPlan plan) {
        var transactions = new JdbcLanceOrdinaryFileSlots.Transactions() {
            @Override public <T> T run(JdbcLanceOrdinaryFileSlots.Operation<T> operation) {
                return preparationTransaction(reservation, expected, c -> {
                    requireSameOrdinaryRecovery(c, reservation, plan);
                    return operation.run(c);
                });
            }
        };
        return new LanceOrdinaryFinalObjects.RecoverySession() {
            @Override public LanceOrdinaryFinalObjects.RecoveryPlan plan() { return plan; }
            @Override public void requireCurrent() { transactions.run(c -> null); }
            @Override public PreparedSourcePublication finish(LanceOrdinaryFinalObjects.Candidate candidate,
                    List<CatalogObjectMembership.ExactReceipt> observed) {
                plan.requireCandidate(candidate);
                var verified = List.copyOf(observed);
                if (verified.size() != plan.objects().size()) {
                    throw new IllegalArgumentException("Original recovery lacks both independent observations");
                }
                var table = transactions.run(c -> JdbcLanceOrdinaryFinalSlots.requireTable(c, deployment,
                        plan.original().publication()));
                var slots = new JdbcLanceOrdinaryFinalSlots(plan.original(), candidate, deployment, table,
                        transactions, transactions);
                for (int index = 0; index < verified.size(); index++) {
                    var row = plan.objects().get(index);
                    var revision = row.revision().orElseThrow();
                    var receipt = verified.get(index);
                    if (!receipt.revision().equals(revision)
                            || !Sha256Digests.equalSha256(receipt.sha256(), row.slot().output().sha256())
                            || !receipt.uri().equals(reservation.base().datasetUri() + "/"
                                    + row.slot().output().relativePath())) {
                        throw new IllegalArgumentException("Recovery observation differs from retained version");
                    }
                    slots.confirm(row.slot(), receipt.revision(), receipt.sha256());
                }
                // No reserve/start/acknowledge or new producer invocation is available on this path.
                return slots.seal();
            }
        };
    }

    private void requireSameOrdinaryRecovery(Connection c, SourcePublicationReservation reservation,
            LanceOrdinaryFinalObjects.RecoveryPlan plan) throws SQLException {
        var publication = requireOrdinaryRecoveryOwner(c, reservation);
        var retained = JdbcSourcePreparationInvocations.originalOrdinary(c, reservation).orElseThrow();
        var previous = plan.original().issuance();
        if (!retained.issuance().invocationId().equals(previous.invocationId())
                || !retained.issuance().workerEndpoint().equals(previous.workerEndpoint())
                || !Arrays.equals(retained.issuance().requestSha256(), previous.requestSha256())
                || !Arrays.equals(retained.joined().orElseThrow(), plan.joinedSha256())
                || !retained.observedStage().equals(plan.observedStageProjection())
                || !retained.removedDataPaths().equals(plan.removedDataPaths())
                || !publication.winners().equals(plan.original().publication().winners())
                || !publication.baseManifest().equals(plan.original().publication().baseManifest())) {
            throw new IllegalStateException("Original ordinary recovery differs from its retained joined cohort");
        }
        var table = JdbcLanceOrdinaryFinalSlots.requireTable(c, deployment, publication);
        var current = JdbcLanceOrdinaryFinalSlots.recovery(c, plan.original(), deployment, table,
                plan.joinedSha256(), plan.observedStageProjection(), plan.removedDataPaths()).orElseThrow();
        for (int index = 0; index < current.objects().size(); index++) {
            var actual = current.objects().get(index);
            var original = plan.objects().get(index);
            if (!actual.slot().equals(original.slot()) || !actual.revision().equals(original.revision())) {
                throw new IllegalStateException("Original recovery slot changed after its observation");
            }
        }
    }

    @Override
    public Optional<PreparedSourcePublication> preparedOrdinaryPublication(SourcePublicationReservation reservation) {
        var expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, c -> {
            requireScopedReservation(c, reservation);
            requireBase(head(c, reservation.base().key(), true), reservation.base());
            var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
            JdbcLanceOrdinaryWinners.require(c, intent, reservation);
            String state = requireReservation(c, reservation, false);
            if ("PREPARING".equals(state)) return Optional.empty();
            if (!"PREPARED".equals(state)) {
                throw new IllegalStateException("Expected original sealed unpublished ordinary publication");
            }
            try (var read = c.prepareStatement("SELECT * FROM managed_source_publications WHERE fingerprint=?")) {
                read.setString(1, reservation.fingerprint());
                try (var row = read.executeQuery()) {
                    if (!row.next()) throw new IllegalStateException("Original ordinary preparation is absent");
                    var base = reservation.base();
                    var reference = new AcceptedSourceSnapshot(deployment, base.key().tenant(), base.tableId(),
                            base.generation(), base.datasetUri(), row.getLong("published_version"),
                            row.getString("manifest_relative_path"), row.getBytes("manifest_sha256"),
                            row.getBytes("schema_sha256"), row.getLong("manifest_size"), row.getString("naming_scheme"),
                            reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
                    JdbcLanceOrdinaryFinalSlots.requireSealed(c, reference);
                    var prepared = new PreparedSourcePublication(reference, row.getLong("row_count"),
                            row.getLong("object_count"), row.getBytes("objects_sha256"),
                            java.util.Objects.toString(row.getString("inherited_membership"), ""));
                    JdbcSourceObjectRegistrar.requireHeader(c, reservation, prepared, true);
                    return Optional.of(prepared);
                }
            }
        });
    }

    @Override public org.pangrova.connector.api.metadata.SourcePrepareInvocation issuePreparation(
        SourcePublicationReservation reservation, int pageIndex, String afterPath, String workerEndpoint,
        byte[] requestSha256) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, connection -> {
            String state = requireReservation(connection, reservation, true);
            requireScopedReservation(connection, reservation);
            if (!(state.equals("PREPARING") || state.equals("PREPARED"))) {
                throw new IllegalStateException("Preparation cannot cross source publication or abort barrier");
            }
            JdbcSourceExactClosures.requireLegacyProducer(connection, reservation);
            return JdbcSourcePreparationInvocations.issue(connection, reservation,
                expected, pageIndex, afterPath, workerEndpoint, requestSha256);
        });
    }

    @Override public void acknowledgePreparation(SourcePublicationReservation reservation,
        org.pangrova.connector.api.metadata.SourcePrepareInvocation invocation, byte[] responseSha256) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        preparationTransaction(reservation, expected, connection -> {
            requireReservation(connection, reservation, true);
            requireScopedReservation(connection, reservation);
            JdbcSourcePreparationInvocations.acknowledge(connection, reservation, invocation, responseSha256);
            return null;
        });
    }

    @Override public org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest originalBlobInputRequest(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) {
        return blobStageTransaction(reservation, connection -> {
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            return JdbcLanceOriginalInputs.reopen(connection, intent, reservation, grant);
        });
    }

    @Override public int originalClosureEnrollment(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation,
                c -> JdbcSourceExactClosures.originalClosureEnrollment(c, reservation));
    }

    @Override public void enrollOriginalExtentConversion(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected) {
        blobStageTransaction(reservation, c -> {
            var original = originalExtentInput(c, reservation, expected);
            if (!(original.origin() instanceof LanceBlobExtentStageSeal.PriorExtent)) {
                throw new IllegalArgumentException("Original extent conversion requires an accepted APPEND parent");
            }
            JdbcSourceExactClosures.enrollExtent(c, deployment, reservation);
            return null;
        });
    }

    @Override public void enrollOriginalExtentCreation(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected) {
        blobStageTransaction(reservation, c -> {
            var original = originalExtentInput(c, reservation, expected);
            if (!(original.origin() instanceof LanceBlobExtentStageSeal.Genesis)) {
                throw new IllegalArgumentException("Original extent CREATE requires the original empty source");
            }
            JdbcSourceExactClosures.enrollExtentCreation(c, deployment, reservation);
            return null;
        });
    }

    @Override public LanceBlobStageAuthority.ExtentInput originalExtentBlobInputRequest(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected) {
        return blobStageTransaction(reservation, c -> originalExtentInput(c, reservation, expected));
    }

    @Override public LanceBlobStageAuthority.StageGrant issueExtentBlobStage(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, String endpoint, byte[] requestSha256) {
        ExecutionAnchor owner = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, owner, c -> {
            requireScopedReservation(c, reservation);
            var original = originalExtentInput(c, reservation, grant);
            if (!java.security.MessageDigest.isEqual(requestSha256, original.request().sha256())) {
                throw new IllegalArgumentException("Extent stage differs from the original elected input");
            }
            return JdbcLanceBlobStages.issueExtent(c, deployment, reservation, owner, grant, endpoint, requestSha256);
        });
    }

    @Override public Optional<LanceBlobStageAuthority.StageGrant> reopenExtentBlobStage(
            SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.reopenExtentStage(c, reservation));
    }

    @Override public ExtentReadSnapshot originalExtentAppendParent(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant) {
        return blobStageTransaction(reservation, c -> {
            var held = originalExtentAppendWitness(c, reservation, grant);
            return held.snapshot();
        });
    }

    @Override public ExtentSelectedMembers selectOriginalExtentAppendMembers(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, List<org.pangrova.protocol.v2.LanceBlobMemberProof> proofs) {
        var selection = List.copyOf(proofs);
        if (selection.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Original extent append tail exceeds its bounded selected cohort");
        }
        return blobStageTransaction(reservation, c -> {
            var held = originalExtentAppendWitness(c, reservation, grant);
            if (held.parent().prior().rows() % 256 == 0 && !selection.isEmpty()) {
                throw new IllegalArgumentException("Original aligned extent append has no inherited tail members");
            }
            return new ExtentSelectedMembers(held.snapshot(), selection, JdbcLanceBlobExtentSelectedMembers.lookup(
                    c, held.snapshot().snapshot().reference(), held.parent(), selection));
        });
    }

    @Override public org.pangrova.protocol.v2.LanceBlobExtentPackReference resolveOriginalExtentAppendAncestor(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.LanceBlobExtentPriorNeed need) {
        if (!need.getUnknownFields().asMap().isEmpty() || need.getReceiptSha256().size() != 32
                || need.getPageSha256().size() != 32) {
            throw new IllegalArgumentException("Invalid original extent append ancestor link");
        }
        var hex = java.util.HexFormat.of();
        var link = new JdbcLanceBlobAncestorPacks.PriorPackRange(need.getVersion(), "",
                hex.formatHex(need.getReceiptSha256().toByteArray()), need.getOffset(), need.getLength(),
                hex.formatHex(need.getPageSha256().toByteArray()));
        return blobStageTransaction(reservation, c -> {
            var held = originalExtentAppendWitness(c, reservation, grant);
            if (!held.catalog().equals(catalog)) {
                throw new IllegalArgumentException("Original extent append ancestor differs from elected catalog");
            }
            var ancestor = JdbcLanceBlobAncestorPacks.resolve(c, held.snapshot().snapshot().reference(),
                    held.parent(), link);
            return org.pangrova.protocol.v2.LanceBlobExtentPackReference.newBuilder()
                    .setSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(
                            ancestor.reference(), catalog))
                    .setRoot(ancestor.closure().extentPack().root()).setPack(ancestor.receipt()).build();
        });
    }

    private record OriginalExtentAppendWitness(ExtentReadSnapshot snapshot,
            JdbcLanceBlobExtentParents.ExtentParent parent, org.pangrova.protocol.v2.CatalogExecutionBinding catalog) {}

    /**
     * The original PREPARING write reservation itself protects this accepted parent.
     * This private metadata proof operation has no Query pin, standalone read grant or second writer.
     * Revalidate the exact pending write, elected input, typed root, route and any issued stage
     * under the original authorization and current execution-owner transaction.
     */
    private OriginalExtentAppendWitness originalExtentAppendWitness(Connection c,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        if (JdbcSourceExactClosures.originalClosureEnrollment(c, reservation) != 2) {
            throw new IllegalStateException("Original extent append witness requires its enrolled typed write");
        }
        var input = originalExtentInput(c, reservation, grant);
        var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
        if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
            throw new IllegalStateException("Original extent append witness requires its pending write");
        }
        var issued = JdbcLanceBlobStages.reopenExtentStage(c, reservation);
        if (issued.isPresent() && (!issued.orElseThrow().expected().equals(grant)
                || !java.security.MessageDigest.isEqual(issued.orElseThrow().invocation().requestSha256(),
                        input.request().sha256()))) {
            throw new IllegalArgumentException("Original extent append witness differs from its issued stage");
        }
        var base = input.request().wireRequest().getAppendBase();
        if (base.getClosureProfileValue() != 2 || !base.hasExtentRoot() || !base.hasExtentPack()) {
            throw new IllegalStateException("Original extent append witness requires a typed accepted parent");
        }
        var parent = JdbcLanceBlobExtentParents.original(c, reservation);
        if (!parent.prior().equals(input.origin())
                || !parent.closure().extentPack().root().equals(base.getExtentRoot())) {
            throw new IllegalStateException("Original extent append witness differs from actual accepted root");
        }
        var reference = reservation.baseSnapshot().orElseThrow();
        JdbcLanceBlobRetention.requireReadable(c, reference.membershipId());
        if (reference.datasetUri().startsWith("oss://")) {
            requireOriginalOssBlobRoute(c, reference);
        } else {
            JdbcSourceNamespace.requireCurrentScope(c, deployment, reference.datasetUri(),
                    reference.exactRevisionScopeSha256());
        }
        var snapshot = new ExtentReadSnapshot(new SourceSnapshot(reservation.base(), reference),
                parent.closure(), parent.prior().semanticSchema());
        return new OriginalExtentAppendWitness(snapshot, parent, base.getSnapshot().getCatalog());
    }

    private LanceBlobStageAuthority.ExtentInput originalExtentInput(Connection c,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected) throws SQLException {
        if (!"PREPARING".equals(requireReservation(c, reservation, false))) {
            throw new IllegalStateException("Extent stage requires its original PREPARING reservation");
        }
        requireBase(head(c, reservation.base().key(), true), reservation.base());
        var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
        var original = JdbcLanceOriginalInputs.reopenExtent(c, intent, reservation, expected);
        if (!original.request().datasetUri().equals(reservation.base().datasetUri())) {
            throw new IllegalArgumentException("Extent stage differs from original source allocation");
        }
        return original;
    }

    private record OriginalExtentStage(LanceBlobStageAuthority.StageGrant grant,
            LanceBlobStageAuthority.ExtentInput input) {}

    private OriginalExtentStage originalExtentStage(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        var grant = JdbcLanceBlobStages.reopenExtentStage(c, reservation).orElseThrow();
        String state = requireReservation(c, reservation, false);
        var original = "PREPARED".equals(state)
                ? JdbcLanceOriginalInputs.reopenExtent(c, JdbcWriteCommitJournal.lockIntent(c,
                        reservation.executionId()),
                        reservation, grant.expected())
                : originalExtentInput(c, reservation, grant.expected());
        requireBase(head(c, reservation.base().key(), true), reservation.base());
        if (!java.security.MessageDigest.isEqual(grant.invocation().requestSha256(), original.request().sha256())) {
            throw new IllegalStateException("Retained extent stage differs from the original elected input");
        }
        return new OriginalExtentStage(grant, original);
    }

    private static void requireExtentInventory(SourcePublicationReservation reservation,
            OriginalExtentStage original, LanceBlobStageInventory wire) {
        if (wire.getRows() != Math.addExact(reservation.base().rows(), original.input().request().rows())) {
            throw new IllegalArgumentException("Extent stage rows differ from the original elected input");
        }
        var allocation = original.input().request().wireRequest().getAllocation();
        if (allocation.hasRetainedMedia() && allocation.getRetainedMedia().getExternalReference()
                && wire.getMembersList().stream().anyMatch(member ->
                        member.getRole() == LanceBlobStageInventory.Member.Role.MEDIA)) {
            throw new IllegalArgumentException("Original external media must not issue a newly copied member");
        }
    }

    @Override public LanceBlobExtentStageSeal.Initial observeExtentBlobInitial(
            SourcePublicationReservation reservation, SourcePrepareInvocation invocation, byte[] raw) {
        return blobStageTransaction(reservation, c -> {
            var stage = originalExtentStage(c, reservation);
            var initial = JdbcLanceBlobStages.observeExtentInitial(c, reservation, invocation,
                    stage.input().origin(), raw);
            requireExtentInventory(reservation, stage, initial.inventory());
            return initial;
        });
    }

    @Override public Optional<LanceBlobStageInventory> reopenExtentBlobInventory(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> {
            var stage = originalExtentStage(c, reservation);
            var wire = JdbcLanceBlobStages.reopenExtentInventory(c, reservation);
            if (wire.isPresent()) {
                var inventory = wire.orElseThrow();
                requireExtentInventory(reservation, stage, inventory);
                if (inventory.hasProducerExtentRoot()) {
                    JdbcLanceBlobStages.verifiedExtentPrefix(c, reservation, stage.grant().invocation(),
                            stage.input().origin());
                } else {
                    LanceBlobExtentStageSeal.initial(reservation, stage.grant().expected(), stage.input().origin(),
                            inventory.toByteArray());
                }
            }
            return wire;
        });
    }

    @Override public LanceBlobStageAuthority.ExtentPrefix verifiedExtentBlobPrefix(
            SourcePublicationReservation reservation, SourcePrepareInvocation invocation) {
        return blobStageTransaction(reservation, c -> {
            var stage = originalExtentStage(c, reservation);
            var prefix = JdbcLanceBlobStages.verifiedExtentPrefix(c, reservation, invocation, stage.input().origin());
            requireExtentInventory(reservation, stage, prefix.initial().inventory());
            return new LanceBlobStageAuthority.ExtentPrefix(prefix.initial(), prefix.verified(), prefix.terminal());
        });
    }

    @Override public LanceBlobStageInventory finalizeExtentBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] raw) {
        return blobStageTransaction(reservation, c -> {
            var stage = originalExtentStage(c, reservation);
            var terminal = JdbcLanceBlobStages.finalizeExtent(c, reservation, invocation, stage.input().origin(), raw);
            requireExtentInventory(reservation, stage, terminal);
            return terminal;
        });
    }

    @Override public byte[] retireExtentBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalRetirement) {
        return blobStageTransaction(reservation, c -> {
            var stage = originalExtentStage(c, reservation);
            return JdbcLanceBlobStages.retireExtent(c, reservation, invocation, stage.input().origin(),
                    originalRetirement);
        });
    }

    @Override public Optional<byte[]> reopenExtentBlobRetirement(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> {
            originalExtentStage(c, reservation);
            return JdbcLanceBlobStages.retirement(c, reservation);
        });
    }

    @Override public org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalSelection
            originalExtentCandidateSelection(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.extentSelection(c, reservation,
                originalExtentStage(c, reservation).input()));
    }

    @Override public LanceBlobStageAuthority.ObserverGrant issueExtentBlobCandidateObserver(
            SourcePublicationReservation reservation,
            org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalObserverCall original,
            String workerEndpoint) {
        var expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, c -> {
            requireScopedReservation(c, reservation);
            var stage = originalExtentStage(c, reservation);
            var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
            if (!original.ownedBy(expected.ownerId(), expected.ownerIncarnation(), expected.fencingToken(),
                    intent.tenantId(), intent.principal(), deployment)) {
                throw new IllegalArgumentException("Extent observer requires its current original owner");
            }
            return JdbcLanceBlobStages.issueExtentObserver(c, reservation, expected, original, workerEndpoint,
                    stage.input());
        });
    }

    @Override public Optional<LanceBlobStageAuthority.ObserverGrant> reopenExtentBlobCandidateObserver(
            SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> {
            originalExtentStage(c, reservation);
            return JdbcLanceBlobStages.observer(c, reservation);
        });
    }

    @Override public org.pangrova.protocol.v2.LanceBlobCandidateObserveResult observeExtentBlobCandidate(
            SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalObserverCall original, byte[] response) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.observeExtentCandidate(c, reservation,
                invocation, original, response, originalExtentStage(c, reservation).input()));
    }

    @Override public Optional<org.pangrova.protocol.v2.LanceBlobCandidateObserveResult> reopenExtentBlobCandidate(
            SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.reopenExtentStage(c, reservation).isEmpty()
                ? Optional.empty() : JdbcLanceBlobStages.extentCandidate(c, reservation,
                        originalExtentStage(c, reservation).input()));
    }

    @Override public LanceBlobStageAuthority.StageGrant issueBlobStage(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, String workerEndpoint, byte[] requestSha256) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, connection -> {
            requireScopedReservation(connection, reservation);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            var original = JdbcLanceOriginalInputs.reopen(connection, intent, reservation, grant);
            if (!java.security.MessageDigest.isEqual(requestSha256,
                    original.sha256())) {
                throw new IllegalArgumentException("Blob stage dispatch differs from the durable original input");
            }
            if (!original.datasetUri().equals(reservation.base().datasetUri())) {
                throw new IllegalArgumentException("Blob write differs from the original source allocation");
            }
            if (!"PREPARING".equals(requireReservation(connection, reservation, false))) {
                throw new IllegalStateException("Blob stage issuance requires PREPARING");
            }
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            return JdbcLanceBlobStages.issue(connection, deployment, reservation, expected, grant,
                    workerEndpoint, requestSha256);
        });
    }

    @Override public Optional<LanceBlobStageAuthority.StageGrant> reopenBlobStage(
            SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.reopenLegacyStage(c, reservation));
    }

    @Override public LanceBlobStageEvidence observeBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalResponse) {
        return blobStageTransaction(reservation, connection -> {
            var issued = JdbcLanceBlobStages.reopen(connection, reservation).orElseThrow();
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            var original = JdbcLanceOriginalInputs.reopen(connection, intent, reservation, issued.expected());
            if (!java.security.MessageDigest.isEqual(issued.invocation().requestSha256(),
                    original.sha256())) {
                throw new IllegalStateException("Retained Blob stage differs from the original elected input");
            }
            var evidence = JdbcLanceBlobStages.observe(connection, reservation, invocation, originalResponse);
            original.appendParent().ifPresent(evidence::requireAppendParent);
            if (evidence.rows() != Math.addExact(reservation.base().rows(), original.rows())) {
                throw new IllegalArgumentException("Blob stage rows differ from the original elected input");
            }
            return evidence;
        });
    }

    @Override public Optional<LanceBlobStageEvidence> reopenBlobInventory(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.inventory(c, reservation));
    }

    @Override public LanceBlobStageAuthority.Progress reopenBlobMember(
            SourcePublicationReservation reservation, int ordinal) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.progress(c, reservation, ordinal));
    }

    @Override public void startBlobMember(SourcePublicationReservation reservation, int ordinal) {
        blobStageTransaction(reservation, c -> {
            if (!"PREPARING".equals(requireReservation(c, reservation, false))) {
                throw new IllegalStateException("Blob member START requires PREPARING");
            }
            requireBase(head(c, reservation.base().key(), true), reservation.base());
            JdbcLanceBlobStages.start(c, reservation, ordinal);
            return null;
        });
    }

    @Override public void acknowledgeBlobMember(SourcePublicationReservation reservation, int ordinal,
            ExactObjectRevision revision) {
        JdbcObjectAcknowledgement.record(recorded -> blobStageTransaction(reservation, c -> {
            JdbcLanceBlobStages.acknowledge(c, reservation, ordinal, revision);
            return new PendingAcknowledgement(revision, recorded);
        }), () -> acknowledgedBlobMember(reservation, ordinal).orElseThrow(() ->
                new IllegalStateException("Original Blob member acknowledgement is unknown")));
    }

    @Override public Optional<ExactObjectRevision> acknowledgedBlobMember(
            SourcePublicationReservation reservation, int ordinal) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.acknowledged(c, reservation, ordinal));
    }

    @Override public LanceBlobStageAuthority.Member confirmBlobMember(SourcePublicationReservation reservation,
            int ordinal, ExactObjectRevision revision, String observedSha256) {
        return blobStageTransaction(reservation, c -> new LanceBlobStageAuthority.Member(ordinal,
                JdbcLanceBlobStages.confirm(c, reservation, ordinal, revision, observedSha256)));
    }

    @Override public LanceBlobStageEvidence.StageReceipts verifiedBlobStage(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.verified(c, reservation));
    }

    @Override public byte[] retireBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalRetirement) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.retire(c, reservation,
                invocation, originalRetirement));
    }

    @Override public Optional<byte[]> reopenBlobRetirement(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.retirement(c, reservation));
    }

    @Override
    public LanceBlobStageAuthority.ObserverGrant issueBlobCandidateObserver(
            SourcePublicationReservation reservation,
            org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalObserverCall original,
            String workerEndpoint) {
        var expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, c -> {
            if (!"PREPARING".equals(requireReservation(c, reservation, true))) {
                throw new IllegalStateException("Blob observer issuance requires PREPARING");
            }
            requireScopedReservation(c, reservation);
            requireBase(head(c, reservation.base().key(), true), reservation.base());
            var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
            if (!original.ownedBy(expected.ownerId(), expected.ownerIncarnation(), expected.fencingToken(),
                    intent.tenantId(), intent.principal(), deployment)) {
                throw new IllegalArgumentException("Blob observer requires its actual current original owner");
            }
            return JdbcLanceBlobStages.issueObserver(c, reservation, expected, original, workerEndpoint);
        });
    }

    @Override
    public Optional<LanceBlobStageAuthority.ObserverGrant> reopenBlobCandidateObserver(
            SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.observer(c, reservation));
    }

    @Override public LanceBlobStageAuthority.ObservedCandidate observeBlobCandidate(
            SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalObserverCall original,
            byte[] originalObservation) {
        return blobStageTransaction(reservation, c -> {
            if (!"PREPARING".equals(requireReservation(c, reservation, false))) {
                throw new IllegalStateException("Blob candidate observation requires PREPARING");
            }
            requireBase(head(c, reservation.base().key(), true), reservation.base());
            return JdbcLanceBlobStages.observeCandidate(c, reservation, invocation,
                    original, originalObservation);
        });
    }

    @Override public Optional<LanceBlobStageAuthority.ObservedCandidate> reopenBlobCandidate(
            SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, c -> JdbcLanceBlobStages.candidate(c, reservation));
    }

    @Override public PreparedSourcePublication prepareExtentBlobPublication(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, connection -> {
            String state = requireReservation(connection, reservation, false);
            if (!("PREPARING".equals(state) || "PREPARED".equals(state))) {
                throw new IllegalStateException("Extent publication requires its original unpublished candidate");
            }
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
                throw new IllegalStateException("Extent publication requires its original pending write");
            }
            var stage = JdbcLanceBlobStages.reopenExtentStage(connection, reservation).orElseThrow();
            var input = JdbcLanceOriginalInputs.reopenExtent(connection, intent, reservation, stage.expected());
            if (!java.security.MessageDigest.isEqual(stage.invocation().requestSha256(), input.request().sha256())) {
                throw new IllegalStateException("Extent publication differs from original elected producer");
            }
            var prepared = JdbcLanceBlobPublication.prepareExtent(connection, deployment, reservation, stage, input);
            requireCandidateReference(reservation, prepared);
            if (prepared.rows() != Math.addExact(reservation.base().rows(), input.request().rows())) {
                throw new IllegalStateException("Extent publication differs from original elected row count");
            }
            return prepared;
        });
    }

    @Override public PreparedSourcePublication prepareBlobPublication(SourcePublicationReservation reservation) {
        return blobStageTransaction(reservation, connection -> {
            String state = requireReservation(connection, reservation, false);
            if (!("PREPARING".equals(state) || "PREPARED".equals(state))) {
                throw new IllegalStateException("Blob publication requires its original unpublished candidate");
            }
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
                throw new IllegalStateException("Blob publication requires its original pending write");
            }
            var stage = JdbcLanceBlobStages.reopen(connection, reservation).orElseThrow();
            var input = JdbcLanceOriginalInputs.reopen(connection, intent, reservation, stage.expected());
            if (!java.security.MessageDigest.isEqual(stage.invocation().requestSha256(),
                    input.sha256())) {
                throw new IllegalStateException("Blob publication differs from its original elected producer");
            }
            var prepared = JdbcLanceBlobPublication.prepare(connection, deployment, reservation, stage);
            requireCandidateReference(reservation, prepared);
            if (prepared.rows() != Math.addExact(reservation.base().rows(), input.rows())) {
                throw new IllegalStateException("Blob publication differs from its original elected row count");
            }
            return prepared;
        });
    }

    private <T> T blobStageTransaction(SourcePublicationReservation reservation, SqlOperation<T> operation) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, connection -> {
            requireReservation(connection, reservation, true);
            requireScopedReservation(connection, reservation);
            return operation.execute(connection);
        });
    }

    @Override
    public boolean releaseOriginalMediaBeforeWrite(SourceTableKey key,
            SourceRetentionIdentity identity, String executionId) {
        var pin = SnapshotPinOwner.forOriginalRetainedMedia(executionId);
        ExecutionAnchor expected = currentOwner.apply(executionId);
        if (expected == null) return false;
        return transaction(c -> {
            org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock.lock(c, executionId);
            AuthorizationTransactionGate.lockPublication(c);
            requireExecutionOwner(c, expected);
            guard.requireCatalog(c, key.tenant());
            if (!JdbcWriteCommitJournal.originalWriteNeverIssued(c, expected)) return false;
            // An original source reservation is itself durable work; do not
            // treat its missing or compacted stage row as never dispatched.
            try (var statement = c.prepareStatement(
                    "SELECT 1 FROM managed_source_publications WHERE execution_id=? LIMIT 1")) {
                statement.setString(1, executionId);
                try (var row = statement.executeQuery()) {
                    if (row.next()) return false;
                }
            }
            JdbcRetainedSourceSnapshotAuthority.byPublication(c, deployment,
                    new JdbcRetainedSourceSnapshotAuthority.Hold(key, pin, RetainedSourceSnapshotOperation.RELEASE),
                    identity, retainedReads());
            requireExecutionOwner(c, expected);
            return true;
        });
    }

    @Override public void enrollExactClosure(SourcePublicationReservation reservation) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        preparationTransaction(reservation, expected, connection -> {
            requireReservation(connection, reservation, false);
            requireScopedReservation(connection, reservation);
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            JdbcSourceExactClosures.enroll(connection, deployment, reservation);
            return null;
        });
    }

    @Override public void admitExactClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long dataCount, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts) {
        requireCandidateReference(reservation, prepared);
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        preparationTransaction(reservation, expected, connection -> {
            requireReservation(connection, reservation, false);
            requireScopedReservation(connection, reservation);
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            JdbcSourceExactClosures.admit(connection, reservation, prepared, invocation, manifest, dataCount,
                    dataSha256, selected, receipts);
            return null;
        });
    }

    @Override public Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot reference) {
        return transaction(connection -> {
            // A sealed private Blob candidate is still invisible until original CAS. The query
            // below returns no accepted receipt while it remains PREPARED.
            if (deployment.equals(reference.deployment()) && reference.datasetUri().startsWith("oss://")) {
                guard.requireCatalog(connection, reference.tenant());
                if (JdbcLanceBlobStages.hasOriginalOssSeal(connection, reference, false)) {
                    requireOriginalOssBlobRoute(connection, reference);
                    return JdbcSourceExactClosures.accepted(connection, reference);
                }
            }
            requireExactClosureRead(connection, reference);
            return JdbcSourceExactClosures.accepted(connection, reference);
        });
    }

    @Override public SelectedMembers selectAcceptedExactMembers(AcceptedSourceSnapshot reference, List<Required> selected) {
        return transaction(connection -> {
            requireExactClosureRead(connection, reference);
            return JdbcSourceExactClosures.selectAcceptedMembers(connection, reference, selected);
        });
    }

    @Override public org.pangrova.connector.api.metadata.OriginalBlobCreateScope originalBlobCreateScope(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceTableState selected) {
        var key = initialOssDefinitionKey(scope);
        if (!key.equals(selected.key()) || selected.version() != 0 || selected.rows() != 0) {
            throw new SecurityException("Original Blob CREATE requires its exact empty definition");
        }
        var owner = currentOwner.apply(scope.executionId());
        if (owner == null || !owner.executionId().equals(scope.executionId())) {
            throw new SecurityException("Original Blob CREATE profile differs from its current Query owner");
        }
        return transaction(c -> {
            requireExecutionOwner(c, owner);
            guard.requireCatalog(c, key.tenant());
            var current = head(c, key, true);
            requireBase(current, selected);
            if (current.version() != 0 || current.rows() != 0) {
                throw new IllegalStateException("Original Blob CREATE requires its current empty definition");
            }
            var location = JdbcSourceNamespace.projectOrdinaryWriteLocation(c, deployment,
                    key.tenant(), current.datasetUri());
            var result = new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(
                    current, deployment, location.revisionScopeSha256());
            requireExecutionOwner(c, owner);
            return result;
        });
    }

    @Override public OriginalBlobAppendBase originalBlobAppendBase(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceTableState selected) {
        if (!initialOssDefinitionKey(scope).equals(selected.key())) {
            throw new SecurityException("Original Blob APPEND profile belongs to another target");
        }
        return currentOriginalBlobAppendBase(scope, Optional.of(selected)).orElseThrow();
    }

    @Override public Optional<OriginalBlobAppendBase> currentOriginalBlobAppendBase(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        return currentOriginalBlobAppendBase(scope, Optional.empty());
    }

    private Optional<OriginalBlobAppendBase> currentOriginalBlobAppendBase(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            Optional<SourceTableState> selected) {
        var key = initialOssDefinitionKey(scope);
        var owner = currentOwner.apply(scope.executionId());
        if (owner == null || !owner.executionId().equals(scope.executionId())) {
            throw new SecurityException("Original Blob APPEND profile differs from its current Query owner");
        }
        return transaction(c -> {
            requireExecutionOwner(c, owner);
            guard.requireCatalog(c, key.tenant());
            var current = head(c, key, true);
            if (selected.isPresent()) {
                requireBase(current, selected.orElseThrow());
                if (current.rows() != selected.orElseThrow().rows()) {
                    throw new IllegalStateException("Original Blob APPEND selection rows changed");
                }
            } else if (current == null || current.version() == 0) {
                requireExecutionOwner(c, owner);
                return Optional.empty();
            }
            if (current.version() <= 0 || current.rows() <= 0) {
                throw new IllegalStateException("Original Blob APPEND profile differs from its current head");
            }
            var snapshot = retainedSnapshot(c, current);
            requireBase(snapshot.table(), current);
            var reference = snapshot.reference();
            if (snapshot.table().rows() != current.rows()) {
                throw new IllegalStateException("Original Blob APPEND rows differ from its accepted source");
            }
            if (reference.datasetUri().startsWith("oss://")) {
                requireOriginalOssBlobRoute(c, reference);
            } else {
                requireSnapshotScope(c, snapshot);
            }
            var profile = JdbcLanceBlobExtentParents.acceptedIsExtent(c, reference)
                    ? AcceptedSourceClosure.Profile.EXTENT_PACK : AcceptedSourceClosure.Profile.LEGACY;
            if (profile == AcceptedSourceClosure.Profile.EXTENT_PACK) {
                var parent = JdbcLanceBlobExtentParents.accepted(c, reference);
                if (parent.prior().rows() != current.rows()) {
                    throw new IllegalStateException("Original typed APPEND profile changed");
                }
            } else {
                var closure = JdbcSourceExactClosures.accepted(c, reference).orElseThrow();
                closure.requireLegacy();
                if (JdbcLanceBlobStages.acceptedField(c, reference).rows() != current.rows()) {
                    throw new IllegalStateException("Original legacy APPEND profile changed");
                }
            }
            requireExecutionOwner(c, owner);
            return Optional.of(new OriginalBlobAppendBase(snapshot, profile));
        });
    }

    @Override public AcceptedSourceClosure.Profile retainedBlobProfile(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            SnapshotPinOwner heldSourceOwner) {
        heldSourceOwner.requireTrainingDataset();
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        if (expected == null || !expected.executionId().equals(scope.executionId())) {
            throw new SecurityException("Original retained Blob profile differs from its current Query owner");
        }
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var hold = new JdbcRetainedSourceSnapshotAuthority.Hold(key, heldSourceOwner,
                    RetainedSourceSnapshotOperation.VALIDATE);
            var access = new JdbcRetainedSourceSnapshotAuthority.ReadAccess(
                    (c, selected) -> head(c, selected, false), this::mapSnapshot, (c, selected) -> {
                        if (selected.reference().datasetUri().startsWith("oss://")) {
                            requireOriginalOssBlobRoute(c, selected.reference());
                        } else {
                            requireSnapshotScope(c, selected);
                        }
                    });
            var visible = head(connection, key, false);
            if (visible == null) throw new IllegalStateException("Original retained Blob source is no longer visible");
            var held = visible.datasetUri().startsWith("oss://")
                    ? JdbcRetainedSourceSnapshotAuthority.byHistoricalOriginalOssBlob(
                            connection, deployment, hold, identity, access)
                    : JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment, hold, identity, access);
            var reference = held.reference();
            final AcceptedSourceClosure.Profile profile;
            if (JdbcLanceBlobExtentParents.acceptedIsExtent(connection, reference)) {
                var parent = JdbcLanceBlobExtentParents.accepted(connection, reference);
                if (parent.prior().rows() != held.table().rows()) {
                    throw new IllegalStateException("Original typed retained Blob rows differ from its accepted root");
                }
                profile = AcceptedSourceClosure.Profile.EXTENT_PACK;
            } else {
                var closure = JdbcSourceExactClosures.accepted(connection, reference).orElseThrow();
                closure.requireLegacy();
                if (JdbcLanceBlobStages.acceptedField(connection, reference).rows() != held.table().rows()) {
                    throw new IllegalStateException(
                            "Original legacy retained Blob rows differ from its accepted field");
                }
                profile = AcceptedSourceClosure.Profile.LEGACY;
            }
            requireExecutionOwner(connection, expected);
            return profile;
        });
    }

    @Override public Optional<ExtentReadSnapshot> retainedExtentTrainingDeclaration(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, long version, TableIdentity table) {
        if (version <= 0 || !"LANCE".equals(table.format()) || !table.hasFormatUuid()) {
            throw new IllegalArgumentException(
                    "Original typed Dataset declaration requires its exact positive Lance table");
        }
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        if (expected == null || !expected.executionId().equals(scope.executionId())) {
            throw new SecurityException("Original typed Dataset declaration differs from its current Query owner");
        }
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var live = head(connection, key, false);
            if (live == null || version > live.version()) {
                throw new IllegalArgumentException("Original Dataset version is no longer visible");
            }
            var requested = new SourceTableState(key, live.tableId(), live.datasetUri(), live.generation(),
                    live.revision(), version, live.rows(), live.schemaSha256(), live.payload());
            var held = retainedSnapshot(connection, requested);
            requireStableIncarnation(live, held.table());
            var reference = held.reference();
            if (!table.formatTableUuid().equals(reference.tableId()) || !table.location().equals(reference.datasetUri())
                    || !org.pangrova.common.crypto.Sha256Digests.equalSha256(table.schemaFingerprint(),
                            java.util.HexFormat.of().formatHex(reference.schemaSha256()))) {
                throw new IllegalStateException("Original Dataset declaration differs from its exact accepted source");
            }
            // There is no typed fallback on missing or invalid typed evidence. Absence means the
            // exact accepted source never enrolled a typed closure (ordinary legacy is handled by its old path).
            if (!JdbcLanceBlobExtentParents.acceptedExtentIfEnrolled(connection, reference)) {
                requireExecutionOwner(connection, expected);
                return Optional.empty();
            }
            if (reference.datasetUri().startsWith("oss://")) {
                requireOriginalOssBlobRoute(connection, reference);
            } else {
                requireSnapshotScope(connection, held);
            }
            var parent = JdbcLanceBlobExtentParents.accepted(connection, reference);
            var result = new ExtentReadSnapshot(held, parent.closure(), parent.prior().semanticSchema());
            requireExecutionOwner(connection, expected);
            return Optional.of(result);
        });
    }

    @Override public Optional<ExtentReadSnapshot> retainedExtentTrainingValidation(SourceTableKey key,
            SourceRetentionIdentity identity, SnapshotPinOwner owner) {
        owner.requireTrainingDataset();
        return transaction(connection -> {
            guard.requireCatalog(connection, key.tenant());
            var held = JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment,
                    new JdbcRetainedSourceSnapshotAuthority.Hold(key, owner, RetainedSourceSnapshotOperation.VALIDATE),
                    identity, retainedReads(owner, RetainedSourceSnapshotOperation.VALIDATE));
            if (!JdbcLanceBlobExtentParents.acceptedExtentIfEnrolled(connection, held.reference())) {
                return Optional.empty();
            }
            var parent = JdbcLanceBlobExtentParents.accepted(connection, held.reference());
            return Optional.of(new ExtentReadSnapshot(held, parent.closure(), parent.prior().semanticSchema()));
        });
    }

    @Override public ExtentReadSnapshot pinOriginalExtentTraining(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            SnapshotPinOwner owner) {
        return originalExtentRead(scope, identity, RetainedSourceSnapshotOperation.PIN,
                owner.requireTrainingDataset(), (c, held, parent) ->
                        new ExtentReadSnapshot(held, parent.closure(), parent.prior().semanticSchema()));
    }

    @Override public ExtentReadSnapshot pinOriginalExtent(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity) {
        return originalExtentRead(scope, identity, RetainedSourceSnapshotOperation.PIN, (c, held, parent) ->
                new ExtentReadSnapshot(held, parent.closure(), parent.prior().semanticSchema()));
    }

    @Override public ExtentReadSnapshot pinOriginalExtentMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity) {
        return originalExtentRead(scope, identity, RetainedSourceSnapshotOperation.PIN,
                SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()), (c, held, parent) ->
                        new ExtentReadSnapshot(held, parent.closure(), parent.prior().semanticSchema()));
    }

    @Override public org.pangrova.protocol.v2.LanceBlobExtentPackReference resolveOriginalExtentAncestor(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.LanceBlobExtentPriorNeed need) {
        return resolveOriginalExtentAncestor(scope, identity, catalog, need,
                SnapshotPinOwner.forBlobRead(scope.executionId()));
    }

    @Override public org.pangrova.protocol.v2.LanceBlobExtentPackReference resolveOriginalExtentMediaAncestor(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.LanceBlobExtentPriorNeed need) {
        return resolveOriginalExtentAncestor(scope, identity, catalog, need,
                SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()));
    }

    private org.pangrova.protocol.v2.LanceBlobExtentPackReference resolveOriginalExtentAncestor(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.LanceBlobExtentPriorNeed need, SnapshotPinOwner owner) {
        if (!need.getUnknownFields().asMap().isEmpty()
                || need.getReceiptSha256().size() != 32 || need.getPageSha256().size() != 32) {
            throw new IllegalArgumentException("Invalid original extent ancestor link");
        }
        var hex = java.util.HexFormat.of();
        var link = new JdbcLanceBlobAncestorPacks.PriorPackRange(need.getVersion(), "",
                hex.formatHex(need.getReceiptSha256().toByteArray()), need.getOffset(), need.getLength(),
                hex.formatHex(need.getPageSha256().toByteArray()));
        return originalExtentRead(scope, identity, RetainedSourceSnapshotOperation.VALIDATE, owner,
                (c, held, parent) -> {
                    // The signed original Worker has reached this link, not granted another source read.
                    var ancestor = JdbcLanceBlobAncestorPacks.resolve(c, held.reference(), parent, link);
                    return org.pangrova.protocol.v2.LanceBlobExtentPackReference.newBuilder()
                            .setSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(
                                    ancestor.reference(), catalog))
                            .setRoot(ancestor.closure().extentPack().root()).setPack(ancestor.receipt()).build();
                });
    }

    @Override public ExtentSelectedMembers selectOriginalExtent(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            List<org.pangrova.protocol.v2.LanceBlobMemberProof> proofs) {
        return selectOriginalExtent(scope, identity, proofs, SnapshotPinOwner.forBlobRead(scope.executionId()));
    }

    @Override public ExtentSelectedMembers selectOriginalExtentMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            List<org.pangrova.protocol.v2.LanceBlobMemberProof> proofs) {
        return selectOriginalExtent(scope, identity, proofs,
                SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()));
    }

    private ExtentSelectedMembers selectOriginalExtent(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceRetentionIdentity identity,
            List<org.pangrova.protocol.v2.LanceBlobMemberProof> proofs, SnapshotPinOwner owner) {
        var selection = List.copyOf(proofs);
        if (selection.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Original extent selection exceeds the bounded receipt cohort");
        }
        return originalExtentRead(scope, identity, RetainedSourceSnapshotOperation.VALIDATE, owner, (c, held, parent) ->
                new ExtentSelectedMembers(
                        new ExtentReadSnapshot(held, parent.closure(), parent.prior().semanticSchema()), selection,
                        JdbcLanceBlobExtentSelectedMembers.lookup(c, held.reference(), parent, selection)));
    }

    @FunctionalInterface
    private interface OriginalExtentRead<T> {
        T read(Connection connection, SourceSnapshot held, JdbcLanceBlobExtentParents.ExtentParent parent)
                throws SQLException;
    }

    private <T> T originalExtentRead(org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, RetainedSourceSnapshotOperation operation, OriginalExtentRead<T> read) {
        return originalExtentRead(scope, identity, operation, SnapshotPinOwner.forBlobRead(scope.executionId()), read);
    }

    private <T> T originalExtentRead(org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, RetainedSourceSnapshotOperation operation, SnapshotPinOwner pin,
            OriginalExtentRead<T> read) {
        var key = initialOssDefinitionKey(scope);
        var expected = currentOwner.apply(scope.executionId());
        if (expected == null || !expected.executionId().equals(scope.executionId())) {
            throw new SecurityException("Original extent read differs from its current Query owner");
        }
        return transaction(connection -> {
            requireExecutionOwner(connection, expected);
            guard.requireCatalog(connection, key.tenant());
            var hold = new JdbcRetainedSourceSnapshotAuthority.Hold(key, pin, operation);
            var access = new JdbcRetainedSourceSnapshotAuthority.ReadAccess(
                    (c, selected) -> head(c, selected, false), this::mapSnapshot, (c, selected) -> {
                        if (selected.reference().datasetUri().startsWith("oss://")) {
                            requireOriginalOssBlobRoute(c, selected.reference());
                        } else {
                            requireSnapshotScope(c, selected);
                        }
                    });
            boolean media = pin.equals(SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()));
            var visible = head(connection, key, media);
            if (visible == null) throw new IllegalStateException("Original extent source is no longer visible");
            var held = visible.datasetUri().startsWith("oss://")
                    ? (media ? JdbcRetainedSourceSnapshotAuthority.byCurrentOriginalOssBlob(
                            connection, deployment, hold, identity, access)
                            : JdbcRetainedSourceSnapshotAuthority.byHistoricalOriginalOssBlob(
                                    connection, deployment, hold, identity, access))
                    : JdbcRetainedSourceSnapshotAuthority.byPublication(connection, deployment, hold, identity, access);
            if (media) {
                requireBase(visible, held.table());
                if (visible.rows() != held.table().rows()) {
                    throw new IllegalStateException("Original extent media differs from its current append parent");
                }
            }
            // Same transaction. A failed typed proof rolls back a newly inserted original pin.
            var parent = JdbcLanceBlobExtentParents.accepted(connection, held.reference());
            var result = read.read(connection, held, parent);
            requireExecutionOwner(connection, expected);
            return result;
        });
    }

    @Override public void visitAcceptedExactMembers(AcceptedSourceSnapshot reference, Consumer<ExactReceipt> visitor) {
        transaction(connection -> {
            requireExactClosureRead(connection, reference);
            JdbcSourceExactClosures.visitAcceptedMembers(connection, reference, visitor);
            return null;
        });
    }

    private void requireExactClosureRead(Connection connection, AcceptedSourceSnapshot reference) throws SQLException {
        if (!deployment.equals(reference.deployment())) {
            throw new SecurityException("Exact closure belongs to another catalog deployment");
        }
        guard.requireCatalog(connection, reference.tenant());
        if (reference.datasetUri().startsWith("oss://") && reference.version() > 0
                && !reference.exactRevisionScopeSha256().isEmpty()) {
            // Independently closed initial Blob and ordinary files retain separate original owners.
            if (JdbcLanceBlobStages.hasOriginalOssSeal(connection, reference, true)) {
                requireOriginalOssBlobRoute(connection, reference);
            } else {
                requireOriginalOrdinaryClosureRead(connection, reference);
            }
        } else {
            JdbcSourceNamespace.requireCurrent(connection, deployment, reference.datasetUri());
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, reference.datasetUri(),
                    reference.exactRevisionScopeSha256());
        }
    }

    private static boolean originalOssBlob(WriteCommitEntry intent) {
        return LanceInitialOssBlobDefinition.isInitialOssCreate(intent.writeOutputBinding())
                || originalOssExtentAppend(intent)
                || org.pangrova.protocol.catalog.LanceBlobAppendParent.isOriginalOssAppend(intent.writeOutputBinding());
    }

    /** Only the canonical original typed APPEND binding may recover the same private OSS route. */
    private static boolean originalOssExtentAppend(WriteCommitEntry intent) {
        try {
            byte[] raw = intent.writeOutputBinding();
            var output = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(raw);
            if (!output.hasLance()) return false;
            var lance = output.getLance();
            if (!lance.getDatasetUri().startsWith("oss://") || !lance.hasBaseSnapshot()
                    || lance.getBaseSnapshot().getClosureProfileValue() != 2) return false;
            if (!java.security.MessageDigest.isEqual(raw, output.toByteArray())
                    || !output.getUnknownFields().asMap().isEmpty() || !lance.getUnknownFields().asMap().isEmpty()
                    || !lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask() || lance.hasOrdinaryFile()
                    || lance.getOriginalInputAllocation().hasRetainedFile()
                    || lance.getOperation() != org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                    || lance.getExpectedReadVersion() <= 0) {
                throw new IllegalArgumentException("Invalid original typed OSS Blob APPEND binding");
            }
            if (lance.getOriginalInputAllocation().hasRetainedMedia()) {
                org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(
                        lance.getOriginalInputAllocation().getRetainedMedia(), lance);
            }
            var reference = org.pangrova.protocol.source.SourceSnapshotCodec.decodeExtent(
                    lance.getBaseSnapshot(), lance.getCatalog());
            if (!reference.datasetUri().equals(lance.getDatasetUri())
                    || reference.version() != lance.getExpectedReadVersion()
                    || reference.exactRevisionScopeSha256().length() != 64
                    || !java.security.MessageDigest.isEqual(reference.schemaSha256(),
                            lance.getSchemaFenceSha256().getDigest().toByteArray())) {
                throw new IllegalArgumentException("Original typed OSS Blob APPEND differs from its exact base");
            }
            return true;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance write binding", malformed);
        }
    }

    private void requireOriginalExtentSeal(Connection c, AcceptedSourceSnapshot reference, boolean accepted)
            throws SQLException {
        JdbcLanceBlobExtentParents.sealed(c, reference, accepted);
        if (reference.datasetUri().startsWith("oss://")) {
            requireOriginalOssBlobRoute(c, reference);
        } else {
            JdbcSourceNamespace.requireCurrentScope(c, deployment, reference.datasetUri(),
                    reference.exactRevisionScopeSha256());
        }
    }

    private void requireOriginalOssBlobRoute(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        var route = JdbcSourceNamespace.projectManagedOssWriteLocation(c, deployment,
                reference.tenant(), reference.datasetUri());
        if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(
                reference.exactRevisionScopeSha256(), route.revisionScopeSha256())) {
            throw new SecurityException("Original OSS Blob closure differs from its authoritative route");
        }
    }

    private void requireOriginalOssBlobSeal(Connection c, AcceptedSourceSnapshot reference, boolean accepted)
            throws SQLException {
        if (!JdbcLanceBlobStages.hasOriginalOssSeal(c, reference, accepted)) {
            throw new IllegalStateException("Original OSS Blob closure has no actual enrolled stage");
        }
        requireOriginalOssBlobRoute(c, reference);
    }

    private void requireOriginalOrdinaryClosureRead(Connection connection, AcceptedSourceSnapshot reference)
            throws SQLException {
        if (reference.datasetUri().startsWith("oss://")) {
            // A scalar publication is a read owner only. It cannot lend its receipt to an APPEND.
            if (JdbcSourceExactClosures.isObservedOssBtree(connection, reference)) {
                JdbcSourceExactClosures.accepted(connection, reference).orElseThrow();
            } else {
                JdbcLanceOrdinaryFinalSlots.appendParent(connection, reference);
            }
            var route = JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                    reference.tenant(), reference.datasetUri());
            if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(
                    reference.exactRevisionScopeSha256(), route.revisionScopeSha256())) {
                throw new SecurityException("Original accepted ordinary closure route differs");
            }
        } else {
            JdbcSourceNamespace.requireCurrent(connection, deployment, reference.datasetUri());
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, reference.datasetUri(),
                    reference.exactRevisionScopeSha256());
        }
    }

    private <T> T preparationTransaction(SourcePublicationReservation reservation, ExecutionAnchor expected,
        SqlOperation<T> work) {
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            requireReservationIntent(reservation, intent);
            requireProvenanceOwner(intent, expected);
            guard.requireWriteAuthority(connection, intent);
            guard.requireCatalog(connection, reservation.base().key().tenant());
            head(connection, reservation.base().key(), true);
            if (JdbcLanceOrdinaryWinners.ordinary(intent)) {
                JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                        reservation.base().key().tenant(), reservation.base().datasetUri());
            } else if (originalOssBlob(intent)) {
                JdbcSourceNamespace.projectManagedOssWriteLocation(connection, deployment,
                        reservation.base().key().tenant(), reservation.base().datasetUri());
            } else {
                JdbcSourceNamespace.requireCurrent(connection, deployment, reservation.base().datasetUri());
            }
            T value = work.execute(connection);
            requireExecutionOwner(connection, expected);
            return value;
        });
    }

    @Override public void registerObjects(SourcePublicationReservation reservation,
        PreparedSourcePublication publication, SourceObjectPage page) {
        registerObjects(reservation, publication, page, (connection, intent) ->
                JdbcSourcePreparationInvocations.requireJoinedPage(connection, reservation, page));
    }

    @Override public void registerJoinedObjects(SourcePublicationReservation reservation,
            PreparedSourcePublication publication, SourceObjectPage page, SourcePrepareInvocation invocation,
            byte[] joinedResponse) {
        Objects.requireNonNull(invocation);
        Objects.requireNonNull(joinedResponse);
        registerObjects(reservation, publication, page, (connection, intent) ->
                requireOriginalJoinedPage(connection, reservation, publication, page, invocation,
                        joinedResponse, intent));
    }

    @FunctionalInterface
    private interface SourcePageAuthority {
        void require(Connection connection, WriteCommitEntry intent) throws SQLException;
    }

    private void registerObjects(SourcePublicationReservation reservation, PreparedSourcePublication publication,
            SourceObjectPage page, SourcePageAuthority provenance) {
        requireCandidateReference(reservation, publication);
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            requireReservationIntent(reservation, intent);
            requireProvenanceOwner(intent, expected);
            guard.requireWriteAuthority(connection, intent);
            guard.requireCatalog(connection, reservation.base().key().tenant());
            requireBase(head(connection, reservation.base().key(), true), reservation.base());
            JdbcSourceNamespace.requireCurrent(connection, deployment, reservation.base().datasetUri());
            String state = requireReservation(connection, reservation, false);
            requireScopedReservation(connection, reservation);
            if (!(state.equals("PREPARING") || state.equals("PREPARED"))) {
                throw new IllegalStateException("Source object pages require an unpublished candidate");
            }
            JdbcSourceExactClosures.requireLegacyProducer(connection, reservation);
            provenance.require(connection, intent);
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, publication, page);
            requireExecutionOwner(connection, expected);
            return null;
        });
    }

    private static void requireOriginalJoinedPage(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication publication, SourceObjectPage page, SourcePrepareInvocation invocation,
            byte[] joinedResponse, WriteCommitEntry intent) throws SQLException {
        byte[] digest = SourcePreparationReceipt.requireJoinedFromOriginalWrite(joinedResponse, invocation,
                intent.writeOutputBinding(), publication, page);
        JdbcSourcePreparationInvocations.requireJoinedPage(connection, reservation, page, invocation, digest);
    }

    @Override public SourceSnapshot accept(SourcePublicationReservation reservation, PreparedSourcePublication publication,
        SourceTableState next) {
        requireCandidate(reservation, publication, next);
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            requireReservationIntent(reservation, intent);
            requireProvenanceOwner(intent, expected);
            guard.requireWriteAuthority(connection, intent);
            guard.requireCatalog(connection, next.key().tenant());
            SourceTableState current = head(connection, next.key(), true);
            requireIncarnation(current, reservation.base());
            boolean ordinary = JdbcLanceOrdinaryWinners.ordinary(intent);
            boolean originalBlob = originalOssBlob(intent);
            boolean extent = JdbcSourceExactClosures.originalClosureEnrollment(connection, reservation) == 2;
            if (extent) {
                if (ordinary) throw new IllegalStateException("Ordinary write cannot adopt an original Blob extent");
                requireOriginalExtentSeal(connection, publication.candidate(), false);
            } else if (ordinary) {
                JdbcLanceOrdinaryFinalSlots.requireSealed(connection, publication.candidate());
            } else if (originalBlob) {
                requireOriginalOssBlobSeal(connection, publication.candidate(), false);
            } else {
                JdbcSourceNamespace.requireCurrent(connection, deployment, current.datasetUri());
            }
            String state = requireReservation(connection, reservation, true);
            requireScopedReservation(connection, reservation);
            if (state.equals("ACCEPTED")) {
                SourceSnapshot accepted = (extent
                        ? acceptedOriginalExtent(connection, reservation.base(), reservation.fingerprint())
                        : originalBlob ? acceptedOriginalOssBlob(connection, reservation.base(),
                                reservation.fingerprint())
                        : byFingerprint(connection, reservation.base(), reservation.fingerprint(), ordinary))
                        .orElseThrow();
                requireSameSnapshot(accepted, publication, next);
                JdbcWriteCommitJournal.commitPublication(connection, intent, finalization(accepted));
                JdbcLanceOriginalInputs.retainedMedia(
                        connection, intent, reservation, RetainedSourceSnapshotOperation.RELEASE);
                requireExecutionOwner(connection, expected);
                return accepted;
            }
            requireBase(current, reservation.base());
            if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
                throw new IllegalStateException("Unaccepted source requires its exact pending intent");
            }
            JdbcSourceObjectRegistrar.requireHeader(connection, reservation, publication, true);
            acceptCandidate(connection, reservation, publication, next);
            updateHead(connection, next);
            SourceSnapshot accepted = new SourceSnapshot(next, publication.candidate());
            JdbcWriteCommitJournal.commitPublication(connection, intent, finalization(accepted));
            JdbcLanceOriginalInputs.retainedMedia(
                    connection, intent, reservation, RetainedSourceSnapshotOperation.RELEASE);
            // All possibly waiting catalog, candidate, object and journal writes have completed.
            // The exact anchor remains locked; this final independent wall-clock sample is followed by COMMIT only.
            requireExecutionOwner(connection, expected);
            return accepted;
        });
    }

    @Override public Optional<SourceSnapshot> accepted(SourceTableState base, List<byte[]> fragments,
        DistributedWriteCommitContext context) {
        ExecutionAnchor expected = currentOwner.apply(context.executionId());
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, context.executionId());
            requireIntent(intent, base, context, fragments);
            requireProvenanceOwner(intent, expected);
            guard.requireWriteAuthority(connection, intent);
            guard.requireCatalog(connection, base.key().tenant());
            requireIncarnation(head(connection, base.key(), false), base);
            boolean ordinary = JdbcLanceOrdinaryWinners.ordinary(intent);
            boolean originalBlob = originalOssBlob(intent);
            if (ordinary) {
                JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment, base.key().tenant(),
                        base.datasetUri());
            } else if (originalBlob) {
                JdbcSourceNamespace.projectManagedOssWriteLocation(connection, deployment, base.key().tenant(),
                        base.datasetUri());
            } else {
                JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
            }
            var accepted = originalBlob ? acceptedOriginalOssBlob(connection, base, context.commitFingerprint())
                    : byFingerprint(connection, base, context.commitFingerprint(), ordinary);
            if (!originalBlob && accepted.isPresent() && JdbcLanceBlobExtentParents.acceptedExtentIfEnrolled(
                    connection, accepted.orElseThrow().reference())) {
                if (ordinary) throw new IllegalStateException("Ordinary write cannot recover an original Blob extent");
                requireOriginalExtentSeal(connection, accepted.orElseThrow().reference(), true);
            }
            if (accepted.isPresent()) {
                var reference = accepted.orElseThrow().reference();
                // Read reauthorization can use a later revision; original write replay cannot.
                if (reference.acceptedOriginRevision() != deployment.revision()
                    || intent.state() != WriteCommitState.COMMITTED || intent.publication() == null
                    || intent.publication().publishedVersion() != reference.version()
                    || !Arrays.equals(intent.publication().manifestSha256(), reference.manifestSha256())) {
                    throw new SecurityException("Accepted write replay differs from its original epoch or "
                        + "exact committed intent");
                }
            } else if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
                throw new IllegalStateException("Source intent state has no matching accepted publication");
            }
            requireExecutionOwner(connection, expected);
            return accepted;
        });
    }

    @Override
    public Optional<LanceBlobRetention.Claim> reserveBlobRetirement(LanceBlobRetention.Request request) {
        return blobRetentionTransaction(request, c -> JdbcLanceBlobRetention.reserve(c, request));
    }

    @Override
    public void requireBlobRetirement(LanceBlobRetention.Request request, LanceBlobRetention.Claim original) {
        blobRetentionTransaction(request, c -> {
            JdbcLanceBlobRetention.requireOriginal(c, request, original);
            return null;
        });
    }

    @Override
    public void confirmBlobRetirement(LanceBlobRetention.Request request, LanceBlobRetention.Claim original,
            List<org.pangrova.common.file.ExactObjectReclaimEvidence> evidence) {
        blobRetentionTransaction(request, c -> {
            JdbcLanceBlobRetention.confirm(c, request, original, evidence);
            return null;
        });
    }

    private <T> T blobRetentionTransaction(LanceBlobRetention.Request request, SqlOperation<T> action) {
        return transaction(c -> {
            AuthorizationTransactionGate.lockPublication(c);
            var current = request.current();
            var table = current.table();
            guard.requireCatalog(c, table.key().tenant());
            JdbcLanceBlobRetention.requireAdmission(c, request);
            requireBase(head(c, table.key(), true), table);
            var selected = exactSnapshot(c, table);
            if (!sameReference(selected.reference(), current.reference())
                    || !deployment.equals(current.reference().deployment())) {
                throw new SecurityException("Blob expiration differs from its original admitted head");
            }
            JdbcLanceBlobExtentRetirement.requireHead(c, selected.reference());
            return action.execute(c);
        });
    }

    @Override public Optional<org.pangrova.connector.api.metadata.SourceCleanupBatch> reserveCleanup(
        SourcePublicationReservation reservation) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return preparationTransaction(reservation, expected, connection -> {
            String state = requireReservation(connection, reservation, true);
            if (!(state.equals("ACCEPTED") || state.equals("ABORTED"))) return Optional.empty();
            // Local Blob retirement is not a published/abort cleanup inventory.
            if (JdbcLanceBlobStages.reopen(connection, reservation).isPresent()) return Optional.empty();
            var authority = JdbcSourceRevisionReceipts.requireAuthority(connection, reservation.fingerprint());
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, reservation.base().datasetUri(),
                    authority.scope());
            return JdbcSourceObjectCleanup.reserve(connection, reservation, state.equals("ACCEPTED"));
        });
    }

    @Override public void completeCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch) {
        completeCleanup(reservation, batch, Optional.empty());
    }

    @Override public void completeExactCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch,
            SourceCleanupAbsenceProof proof) {
        completeCleanup(reservation, batch, Optional.of(proof));
    }

    private void completeCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch,
            Optional<SourceCleanupAbsenceProof> proof) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        preparationTransaction(reservation, expected, connection -> {
            String state = requireReservation(connection, reservation, true);
            if (!(state.equals("ACCEPTED") || state.equals("ABORTED"))) {
                throw new IllegalStateException("Object cleanup cannot cross an unpublished candidate");
            }
            var authority = JdbcSourceRevisionReceipts.requireAuthority(connection, reservation.fingerprint());
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, reservation.base().datasetUri(),
                    authority.scope());
            JdbcSourceObjectCleanup.complete(connection, reservation, batch, proof);
            return null;
        });
    }

    @Override public org.pangrova.connector.api.metadata.DistributedWriteAbortReceipt abort(
        SourcePublicationReservation reservation) {
        ExecutionAnchor expected = currentOwner.apply(reservation.executionId());
        return transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            requireExecutionOwner(connection, expected);
            var intent = JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId());
            requireReservationIntent(reservation, intent);
            requireProvenanceOwner(intent, expected);
            guard.requireWriteAuthority(connection, intent);
            guard.requireCatalog(connection, reservation.base().key().tenant());
            // A missing/replaced SQL head is not itself evidence of an unpublished candidate.
            head(connection, reservation.base().key(), true);
            // A barrier can precede the first RPC. Candidate insertion and journal ABORTED
            // share this transaction, so no later reserve/page/accept may cross it.
            if (intent.publication() != null || intent.state() == WriteCommitState.COMMITTED) {
                throw new IllegalStateException("Published source intent cannot be aborted");
            }
            if (reservation.base().version() > 0) {
                var acceptedBase = (originalOssExtentAppend(intent)
                        ? exactOriginalOssExtentSnapshot(connection, reservation.base())
                        : originalOssBlob(intent) ? exactOriginalOssBlobSnapshot(connection, reservation.base())
                        : exactSnapshot(connection, reservation.base(), JdbcLanceOrdinaryWinners.ordinary(intent)))
                        .reference();
                if (!sameReference(acceptedBase, reservation.baseSnapshot().orElseThrow())) {
                    throw new IllegalArgumentException("Abort accepted base differs from historical membership");
                }
            }
            insertReservation(connection, reservation, intent);
            String state = requireReservation(connection, reservation, true);
            if (state.equals("ACCEPTED")) throw new IllegalStateException("Accepted source cannot be aborted");
            try (var statement = connection.prepareStatement(
                "UPDATE managed_source_publications SET state='ABORTED' "
                + "WHERE fingerprint=? AND state IN ('PREPARING','PREPARED','ABORTED')")) {
                statement.setString(1, reservation.fingerprint());
                if (statement.executeUpdate() != 1) {
                    throw new IllegalStateException("Source abort barrier was lost");
                }
            }
            JdbcWriteCommitJournal.abortIntent(connection, intent);
            JdbcLanceOriginalInputs.releaseAfterUnissuedAbort(connection, intent, reservation);
            requireExecutionOwner(connection, expected);
            return new org.pangrova.connector.api.metadata.DistributedWriteAbortReceipt(
                reservation.executionId(), reservation.fingerprint());
        });
    }

    private SourceTableState head(Connection connection, SourceTableKey key, boolean update) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM managed_source_heads WHERE " + HEAD_KEY
            + (update ? " FOR UPDATE" : " FOR SHARE"))) {
            bindKey(statement, key);
            try (var result = statement.executeQuery()) {
                return result.next() ? mapHead(result) : null;
            }
        }
    }

    private static SourceTableState mapHead(ResultSet result) throws SQLException {
        return new SourceTableState(new SourceTableKey(result.getString("tenant_id"), new SchemaTableName(
            result.getString("schema_name"), result.getString("table_name"))), result.getString("table_id"),
            result.getString("dataset_uri"), result.getLong("generation"), result.getLong("revision"),
            result.getLong("visible_version"), result.getLong("row_count"), result.getBytes("schema_sha256"),
            result.getBytes("payload"));
    }

    private SourceSnapshot exactSnapshot(Connection connection, SourceTableState selector) throws SQLException {
        return exactSnapshot(connection, selector, false);
    }

    private SourceSnapshot exactSnapshot(Connection connection, SourceTableState selector, boolean originalOrdinary)
            throws SQLException {
        var snapshot = retainedSnapshot(connection, selector);
        if (originalOrdinary) {
            guard.requireCatalog(connection, snapshot.reference().tenant());
            requireOriginalOrdinaryClosureRead(connection, snapshot.reference());
        } else {
            requireSnapshotScope(connection, snapshot);
        }
        return snapshot;
    }

    private SourceSnapshot exactOriginalOssBlobSnapshot(Connection connection, SourceTableState selector)
            throws SQLException {
        var snapshot = retainedSnapshot(connection, selector);
        requireOriginalOssBlobSeal(connection, snapshot.reference(), true);
        requireBase(snapshot.table(), selector);
        return snapshot;
    }

    private SourceSnapshot exactOriginalOssExtentSnapshot(Connection connection, SourceTableState selector)
            throws SQLException {
        var snapshot = retainedSnapshot(connection, selector);
        requireOriginalExtentSeal(connection, snapshot.reference(), true);
        requireBase(snapshot.table(), selector);
        return snapshot;
    }

    private SourceSnapshot retainedSnapshot(Connection connection, SourceTableState selector) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM managed_source_publications WHERE "
            + "catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND table_id=? "
            + "AND published_version=? AND state='ACCEPTED'")) {
            bindCatalog(statement, selector.key().tenant());
            statement.setString(4, selector.tableId());
            statement.setLong(5, selector.version());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Exact accepted source membership is absent");
                return mapSnapshot(result);
            }
        }
    }

    private Optional<SourceSnapshot> byFingerprint(Connection connection, SourceTableState base, String fingerprint)
        throws SQLException {
        return byFingerprint(connection, base, fingerprint, false);
    }

    private Optional<SourceSnapshot> byFingerprint(Connection connection, SourceTableState base, String fingerprint,
            boolean originalOrdinaryWrite) throws SQLException {
        var snapshot = retainedFingerprint(connection, base, fingerprint);
        if (snapshot.isPresent()) {
            if (originalOrdinaryWrite) {
                JdbcLanceOrdinaryFinalSlots.requireSealed(connection, snapshot.orElseThrow().reference());
                var current = JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                        base.key().tenant(), base.datasetUri());
                if (!snapshot.orElseThrow().reference().exactRevisionScopeSha256()
                        .equals(current.revisionScopeSha256())) {
                    throw new IllegalStateException("Original accepted ordinary source route differs");
                }
            } else {
                requireSnapshotScope(connection, snapshot.orElseThrow());
            }
        }
        return snapshot;
    }

    private Optional<SourceSnapshot> acceptedOriginalExtent(Connection connection, SourceTableState base,
            String fingerprint) throws SQLException {
        var snapshot = retainedFingerprint(connection, base, fingerprint);
        if (snapshot.isPresent()) requireOriginalExtentSeal(connection, snapshot.orElseThrow().reference(), true);
        return snapshot;
    }

    private Optional<SourceSnapshot> acceptedOriginalOssBlob(Connection connection, SourceTableState base,
            String fingerprint) throws SQLException {
        var snapshot = retainedFingerprint(connection, base, fingerprint);
        if (snapshot.isPresent()) {
            var reference = snapshot.orElseThrow().reference();
            if (JdbcLanceBlobExtentParents.acceptedExtentIfEnrolled(connection, reference)) {
                requireOriginalExtentSeal(connection, reference, true);
            } else {
                requireOriginalOssBlobSeal(connection, reference, true);
            }
        }
        return snapshot;
    }

    private Optional<SourceSnapshot> retainedFingerprint(Connection connection, SourceTableState base,
            String fingerprint) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM managed_source_publications WHERE "
            + "fingerprint=? AND catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND table_id=? "
            + "AND state='ACCEPTED'")) {
            statement.setString(1, fingerprint);
            statement.setString(2, deployment.catalog());
            statement.setString(3, deployment.incarnation());
            statement.setString(4, base.key().tenant());
            statement.setString(5, base.tableId());
            try (var result = statement.executeQuery()) {
                if (!result.next()) return Optional.empty();
                return Optional.of(mapSnapshot(result));
            }
        }
    }

    private SourceSnapshot mapSnapshot(ResultSet result) throws SQLException {
        var table = new SourceTableState(new SourceTableKey(result.getString("tenant_id"), new SchemaTableName(
            result.getString("schema_name"), result.getString("table_name"))), result.getString("table_id"),
            result.getString("dataset_uri"), result.getLong("generation"), result.getLong("base_revision") + 1,
            result.getLong("published_version"), result.getLong("row_count"), result.getBytes("schema_sha256"),
            result.getBytes("payload"));
        var reference = new AcceptedSourceSnapshot(deployment, table.key().tenant(),
            table.tableId(), table.generation(), table.datasetUri(), table.version(),
            result.getString("manifest_relative_path"), result.getBytes("manifest_sha256"), table.schemaSha256(),
            result.getLong("manifest_size"), result.getString("naming_scheme"), result.getString("fingerprint"),
            result.getLong("catalog_revision"),
            java.util.Objects.toString(result.getString("exact_revision_scope_sha256"), ""));
        return new SourceSnapshot(table, reference);
    }

    private void insertReservation(Connection connection, SourcePublicationReservation reservation,
        WriteCommitEntry intent)
        throws SQLException {
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_publications "
            + "(fingerprint,execution_id,catalog_name,catalog_incarnation,catalog_revision,tenant_id,schema_name,"
            + "table_name,table_id,dataset_uri,generation,base_revision,base_version,state,manifest_relative_path,"
            + "published_version,schema_sha256,intent_owner_id,intent_owner_incarnation,"
            + "intent_owner_token,inherited_membership,exact_revision_scope_sha256,exact_receipt_protocol) "
            + "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'PREPARING',?,?,?,?,?,?,?,?,?) ON CONFLICT(fingerprint) DO NOTHING")) {
            var base = reservation.base();
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, reservation.executionId());
            statement.setString(3, deployment.catalog());
            statement.setString(4, deployment.incarnation());
            statement.setLong(5, deployment.revision());
            statement.setString(6, base.key().tenant());
            statement.setString(7, base.key().table().schema());
            statement.setString(8, base.key().table().table());
            statement.setString(9, base.tableId());
            statement.setString(10, base.datasetUri());
            statement.setLong(RESERVATION_GENERATION_PARAMETER, base.generation());
            statement.setLong(RESERVATION_BASE_REVISION_PARAMETER, base.revision());
            statement.setLong(RESERVATION_BASE_VERSION_PARAMETER, base.version());
            statement.setString(RESERVATION_MANIFEST_PARAMETER, reservation.manifestRelativePath());
            statement.setLong(RESERVATION_VERSION_PARAMETER, Math.addExact(base.version(), 1));
            statement.setBytes(16, base.schemaSha256());
            statement.setString(RESERVATION_OWNER_PARAMETER, intent.ownerId());
            statement.setString(RESERVATION_OWNER_INCARNATION_PARAMETER, intent.ownerIncarnation());
            statement.setLong(RESERVATION_OWNER_TOKEN_PARAMETER, intent.executionFencingToken());
            statement.setString(RESERVATION_INHERITED_PARAMETER,
                base.version() > 0 && (intent.writeMode().equals("INSERT")
                        || ((base.datasetUri().startsWith("s3://") || base.datasetUri().startsWith("oss://"))
                            && JdbcLanceOrdinaryWinners.ordinary(intent)
                            && ("UPDATE".equals(intent.writeMode()) || "MERGE".equals(intent.writeMode()))))
                ? reservation.baseSnapshot().orElseThrow().membershipId() : null);
            statement.setString(RESERVATION_SCOPE_PARAMETER, reservation.exactRevisionScopeSha256().isEmpty()
                    ? null : reservation.exactRevisionScopeSha256());
            statement.setObject(RESERVATION_SCOPE_PARAMETER + 1,
                    reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                        ? reservation.receiptProtocol() : null);
            statement.executeUpdate();
        }
    }

    private void requireScopedReservation(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        var original = JdbcSourceRevisionReceipts.requireAuthority(connection, reservation.fingerprint());
        if (!original.scope().equals(reservation.exactRevisionScopeSha256())
                || original.protocol() != reservation.receiptProtocol()) {
            throw new SecurityException("Managed source reservation differs from its original receipt authority");
        }
        if (reservation.base().datasetUri().startsWith("oss://") && !original.scope().isEmpty()) {
            var location = JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                    reservation.base().key().tenant(), reservation.base().datasetUri());
            if (!original.scope().equals(location.revisionScopeSha256())) {
                throw new SecurityException("Ordinary source reservation differs from its original write route");
            }
        } else {
            JdbcSourceNamespace.requireCurrentScope(connection, deployment, reservation.base().datasetUri(),
                    original.scope());
        }
    }

    private void requireSnapshotScope(Connection connection, SourceSnapshot snapshot) throws SQLException {
        JdbcLanceBlobRetention.requireReadable(connection, snapshot.reference().membershipId());
        JdbcSourceNamespace.requireCurrentScope(connection, deployment, snapshot.reference().datasetUri(),
                snapshot.reference().exactRevisionScopeSha256());
    }

    private String requireReservation(Connection connection, SourcePublicationReservation reservation,
        boolean allowAborted)
        throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM managed_source_publications "
            + "WHERE fingerprint=? FOR UPDATE")) {
            statement.setString(1, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                var base = reservation.base();
                if (!result.next()) throw new IllegalStateException("Managed source candidate reservation differs");
                requireReservationExecution(result, reservation);
                if (!result.getString("tenant_id").equals(base.key().tenant())
                    || !result.getString("schema_name").equals(base.key().table().schema())
                    || !result.getString("table_name").equals(base.key().table().table())
                    || !result.getString("table_id").equals(base.tableId())
                    || !result.getString("dataset_uri").equals(base.datasetUri())
                    || result.getLong("generation") != base.generation()
                    || result.getLong("base_revision") != base.revision() || result
                    .getLong("base_version") != base.version()
                    || !result.getString("manifest_relative_path").equals(reservation.manifestRelativePath())
                    || !Arrays.equals(result.getBytes("schema_sha256"), base.schemaSha256())) {
                    throw new IllegalStateException("Managed source candidate reservation differs");
                }
                String state = result.getString("state");
                if (!allowAborted && state.equals("ABORTED")) {
                    throw new IllegalStateException("Source has an abort barrier");
                }
                return state;
            }
        }
    }

    private void requireReservationExecution(ResultSet result, SourcePublicationReservation reservation)
        throws SQLException {
        if (!result.getString("execution_id").equals(reservation.executionId())
            || !result.getString("catalog_name").equals(deployment.catalog())
            || !result.getString("catalog_incarnation").equals(deployment.incarnation())
            || result.getLong("catalog_revision") != deployment.revision()) {
            throw new IllegalStateException("Managed source candidate reservation differs");
        }
    }

    private static void acceptCandidate(Connection connection, SourcePublicationReservation reservation,
        PreparedSourcePublication publication, SourceTableState next) throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE managed_source_publications SET state='ACCEPTED',"
            + "manifest_sha256=?,manifest_size=?,naming_scheme=?,row_count=?,payload=? "
            + "WHERE fingerprint=? AND state='PREPARED'")) {
            statement.setBytes(1, publication.candidate().manifestSha256());
            statement.setLong(2, publication.candidate().manifestSize());
            statement.setString(3, publication.candidate().namingScheme());
            statement.setLong(4, next.rows());
            statement.setBytes(5, next.payload());
            statement.setString(6, reservation.fingerprint());
            if (statement.executeUpdate() != 1) throw new IllegalStateException("Source candidate cannot be accepted");
        }
    }

    private void updateHead(Connection connection, SourceTableState next) throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE managed_source_heads SET revision=?,visible_version=?,"
            + "row_count=?,payload=? WHERE " + HEAD_KEY)) {
            statement.setLong(1, next.revision());
            statement.setLong(2, next.version());
            statement.setLong(3, next.rows());
            statement.setBytes(4, next.payload());
            statement.setString(5, deployment.catalog());
            statement.setString(6, deployment.incarnation());
            statement.setString(7, next.key().tenant());
            statement.setString(8, next.key().table().schema());
            statement.setString(9, next.key().table().table());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Source head vanished during acceptance");
            }
        }
    }

    private void requireCandidate(SourcePublicationReservation reservation, PreparedSourcePublication publication,
        SourceTableState next) {
        requireCandidateReference(reservation, publication);
        var base = reservation.base();
        requireIncarnation(next, base);
        if (next.version() != publication.candidate().version() || next.revision() != Math.addExact(base.revision(), 1)
            || next.rows() != publication.rows()) {
            throw new IllegalArgumentException("Prepared source next head differs");
        }
    }

    private void requireCandidateReference(SourcePublicationReservation reservation,
        PreparedSourcePublication publication) {
        var candidate = publication.candidate();
        var base = reservation.base();
        if (candidate.acceptedOriginRevision() != deployment.revision() || !candidate.deployment()
            .equals(deployment) || !candidate.tenant().equals(base.key().tenant())
            || !candidate.tableId().equals(base.tableId()) || candidate.generation() != base.generation()
            || !candidate.datasetUri().equals(base.datasetUri()) || candidate.version() != Math.addExact(base
            .version(), 1)
            || !candidate.manifestRelativePath().equals(reservation.manifestRelativePath())
            || !candidate.membershipId().equals(reservation.fingerprint())
            || !candidate.exactRevisionScopeSha256().equals(reservation.exactRevisionScopeSha256())
            || !Arrays.equals(candidate.schemaSha256(), base.schemaSha256())) {
            throw new IllegalArgumentException("Prepared source does not match reserved identity");
        }
    }

    private static void requireSameSnapshot(
            SourceSnapshot accepted, PreparedSourcePublication publication, SourceTableState next) {
        var ref = accepted.reference();
        var candidate = publication.candidate();
        if (!Arrays.equals(accepted.table().payload(), next.payload()) || accepted.table().rows() != next.rows()
            || !sameReference(ref, candidate)
            || ref.version() != candidate.version() || !ref.manifestRelativePath().equals(candidate
            .manifestRelativePath())
            || !Arrays.equals(ref.manifestSha256(), candidate.manifestSha256()) || ref
            .manifestSize() != candidate.manifestSize()
            || !ref.namingScheme().equals(candidate.namingScheme())) {
            throw new IllegalStateException("Source replay differs from durable accepted publication");
        }
    }

    private void requireIntent(WriteCommitEntry intent, SourceTableState base, DistributedWriteCommitContext context,
        List<byte[]> fragments) {
        requireIntentIdentity(intent, base, context.executionId(), context.commitFingerprint());
        if (intent.baseSnapshotId() != context.baseSnapshotId() || !intent.tenantId().equals(context.tenantId())
            || !intent.principal().equals(context.principal()) || !intent.authorizationReceipt().equals(context
            .authorizationReceipt())
            || !Arrays.equals(intent.writeOutputBinding(), context.writeOutputBinding()) || intent.fragments()
            .size() != fragments.size()) {
            throw new SecurityException("Source reservation differs from immutable write intent");
        }
        var retained = intent.fragments();
        for (int index = 0; index < fragments.size(); index++) {
            if (!Arrays.equals(retained.get(index), fragments.get(index))) {
                throw new SecurityException("Source winners differ");
            }
        }
    }

    private void requireReservationIntent(SourcePublicationReservation reservation, WriteCommitEntry intent) {
        requireIntentIdentity(intent, reservation.base(), reservation.executionId(), reservation.fingerprint());
    }

    private void requireIntentIdentity(WriteCommitEntry intent, SourceTableState base, String executionId,
        String fingerprint) {
        if (!intent.queryId().equals(executionId) || !intent.commitFingerprint().equals(fingerprint)
            || !intent.catalogName().equals(deployment.catalog()) || !intent.tenantId().equals(base.key().tenant())
            || !intent.tableName().equals(base.key().table().toString()) || intent.baseSnapshotId() != base
            .version()
            || intent.ownerId() == null || intent.executionFencingToken() <= 0) {
            throw new SecurityException("Source publication is not the exact durably owned intent");
        }
    }

    private static void requireProvenanceOwner(WriteCommitEntry intent, ExecutionAnchor current) {
        if (current.fencingToken() < intent.executionFencingToken()
            || (current.fencingToken() == intent.executionFencingToken()
            && (!current.ownerId().equals(intent.ownerId())
            || !current.ownerIncarnation().equals(intent.ownerIncarnation())))) {
            throw new SecurityException("Current source owner does not fence the durable winner provenance");
        }
    }

    private static void requireBase(SourceTableState current, SourceTableState base) {
        requireIncarnation(current, base);
        if (current.revision() != base.revision() || current.version() != base.version()
            || !Arrays.equals(current.payload(), base.payload())) {
            throw new IllegalStateException("Source head CAS conflict");
        }
    }

    private static void requireIncarnation(SourceTableState current, SourceTableState expected) {
        requireStableIncarnation(current, expected);
        if (!Arrays.equals(current.schemaSha256(), expected.schemaSha256())) {
            throw new org.pangrova.connector.api.exception.SourceTableUnavailableException(
                    "Source table was dropped, replaced or changed generation");
        }
    }

    /** A historical selector names a generation and version, not the current head's schema. */
    private static void requireStableIncarnation(SourceTableState current, SourceTableState expected) {
        if (current == null || !current.key().equals(expected.key()) || !current.tableId().equals(expected.tableId())
            || !current.datasetUri().equals(expected.datasetUri()) || current.generation() != expected.generation()) {
            throw new org.pangrova.connector.api.exception.SourceTableUnavailableException(
                    "Source table was dropped, replaced or changed generation");
        }
    }

    private static boolean sameReference(AcceptedSourceSnapshot left, AcceptedSourceSnapshot right) {
        return left.deployment().equals(right.deployment()) && left.tenant().equals(right.tenant())
            && left.tableId().equals(right.tableId()) && left.generation() == right.generation()
            && left.datasetUri().equals(right.datasetUri()) && left.version() == right.version()
            && left.exactRevisionScopeSha256().equals(right.exactRevisionScopeSha256())
            && left.manifestRelativePath().equals(right.manifestRelativePath())
            && left.manifestSize() == right.manifestSize() && left.namingScheme().equals(right.namingScheme())
            && left.acceptedOriginRevision() == right.acceptedOriginRevision()
            && left.membershipId().equals(right.membershipId())
            && Arrays.equals(left.manifestSha256(), right.manifestSha256())
            && Arrays.equals(left.schemaSha256(), right.schemaSha256());
    }

    private static NativeWriteFinalization finalization(SourceSnapshot snapshot) {
        return new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED, snapshot.reference().version(),
            snapshot.reference().manifestSha256());
    }

    private void bindCatalog(PreparedStatement statement, String tenant) throws SQLException {
        statement.setString(1, deployment.catalog());
        statement.setString(2, deployment.incarnation());
        statement.setString(3, tenant);
    }
    private void bindNamespace(PreparedStatement statement, String tenant, String schema) throws SQLException {
        bindCatalog(statement, tenant);
        statement.setString(4, schema);
    }
    private void bindKey(PreparedStatement statement, SourceTableKey key) throws SQLException {
        bindNamespace(statement, key.tenant(), key.table().schema());
        statement.setString(5, key.table().table());
    }
    private void bindHead(PreparedStatement statement, SourceTableState table) throws SQLException {
        bindKey(statement, table.key());
        statement.setString(6, table.tableId());
        statement.setString(7, table.datasetUri());
        statement.setLong(8, table.generation());
        statement.setLong(9, table.revision());
        statement.setLong(10, table.version());
        statement.setLong(HEAD_ROWS_PARAMETER, table.rows());
        statement.setBytes(HEAD_SCHEMA_PARAMETER, table.schemaSha256());
        statement.setBytes(HEAD_PAYLOAD_PARAMETER, table.payload());
    }

    // A slot update still precedes the final execution fence. Only expose its immutable
    // version for reconciliation after that fence has returned and COMMIT is next.
    private record PendingAcknowledgement(ExactObjectRevision revision, Consumer<ExactObjectRevision> recorded) {}

    private <T> T transaction(SqlOperation<T> operation) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = operation.execute(connection);
                if (result instanceof PendingAcknowledgement ack) ack.recorded().accept(ack.revision());
                connection.commit();
                return result;
            } catch (RuntimeException | SQLException failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            // PostgreSQL reports these states only when it has aborted the transaction.
            String state = failure.getSQLState();
            if ("40001".equals(state) || "40P01".equals(state)) {
                throw new SourcePublicationRetryableException(failure);
            }
            // A lost COMMIT acknowledgement is uncertain; callers retain the reservation and resolve PG accepted truth.
            throw new IllegalStateException("Managed source authority transaction is unconfirmed", failure);
        }
    }
    private static void text(String value) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Source identity is required");
    }
    @FunctionalInterface private interface SqlOperation<T> {
        T execute(Connection connection) throws SQLException;
    }
}
