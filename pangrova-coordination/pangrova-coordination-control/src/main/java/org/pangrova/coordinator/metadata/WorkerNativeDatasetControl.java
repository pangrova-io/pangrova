package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.write.LanceWriteOperationCodec;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.protocol.v2.LanceBlobExtentProofResult;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentManifestPlan;
import org.pangrova.protocol.v2.LanceBlobExtentManifestResult;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.catalog.LanceBlobRetention;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.enums.NativeWritePreparationOutcome;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;

import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceWinnerChecksums;
import org.pangrova.protocol.catalog.SourcePreparationReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeRetainedManifestScan;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.catalog.LanceExternalManifestCodec;
import org.pangrova.protocol.v2.LanceExternalManifestObservationRequest;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.protocol.v2.LanceBlobPlanRequest;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobReadRequest;
import org.pangrova.protocol.v2.LanceBlobReadResult;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.StableRowDelete;
import org.pangrova.protocol.v2.LanceDeleteSelection;
import org.pangrova.protocol.v2.LanceSelectedStableRows;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority;
import org.pangrova.protocol.catalog.SourceRowDeletionAuthority;
import org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.LanceOfficialIndexProposal;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster;
import org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.connector.api.metadata.SourceScalarIndexIntent;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.source.SourceCleanupCodec;

import org.pangrova.coordinator.exception.NativeDatasetControlRpcException;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.coordinator.exception.RetainedBlobAbsentException;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.pangrova.coordinator.query.task.write.WriteCommitFencer;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintResult;
import org.pangrova.protocol.v2.DistributedWriteFragment;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceMutationSource;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalField;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalSchema;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.protocol.catalog.LanceGeneratedSourceQualification;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;

import java.net.URI;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Catalog-owner metadata control implemented by authenticated Native Worker RPC. */
public final class WorkerNativeDatasetControl implements NativeDatasetControlPlane, NativeDatasetReadReceiptPort,
        org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl, RealtimeEventHistoryAuthority.ReadPlanner,
        RealtimeMergeAuthority.Publisher, LanceBlobRetention.Controller {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerNativeDatasetControl.class);

    /** Late-bound process services, unavailable until query ownership and discovery have started. */
    public static final class Dependencies {
        private final Supplier<List<WorkerInfo>> workers;
        private final Supplier<WriteCommitJournal> journal;
        private final Supplier<WriteCommitFencer> fencer;
        private final LongSupplier controlEpoch;
        private final Supplier<Optional<LanceGeneratedSourceQualification>> generatedSourceQualification;
        private final Supplier<Optional<ScalarIndexWorkerQualification>> scalarIndexQualification;
        private final Supplier<Optional<LanceBlobExtentQualification>> blobExtentQualification;
        private final java.util.function.Predicate<WorkerInfo> blobExtentReady;
        private final OriginalRetainedMediaHolds originalMediaHolds = new OriginalRetainedMediaHolds();
        private final RealtimeHistoryDispatches history = new RealtimeHistoryDispatches();

        /** An authenticated Worker may confirm only its own in-flight retained observation. */
        public void confirmHistory(String workerId, org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
                ByteString digest) {
            history.confirm(workerId, peer, digest);
        }

        /** One shared process owner for controls obtained from separate catalog ports. */
        public Dependencies(Supplier<List<WorkerInfo>> workers, Supplier<WriteCommitJournal> journal,
                Supplier<WriteCommitFencer> fencer, LongSupplier controlEpoch) {
            this(workers, journal, fencer, controlEpoch, Optional::empty);
        }

        /** Separate read-only generated-source release, absent from ordinary startup. */
        public Dependencies(Supplier<List<WorkerInfo>> workers, Supplier<WriteCommitJournal> journal,
                Supplier<WriteCommitFencer> fencer, LongSupplier controlEpoch,
                Supplier<Optional<LanceGeneratedSourceQualification>> generatedSourceQualification) {
            this(workers, journal, fencer, controlEpoch, generatedSourceQualification, Optional::empty);
        }

        /** Releases are supplied by the existing trusted installation and checked at each dispatch. */
        public Dependencies(Supplier<List<WorkerInfo>> workers, Supplier<WriteCommitJournal> journal,
                Supplier<WriteCommitFencer> fencer, LongSupplier controlEpoch,
                Supplier<Optional<LanceGeneratedSourceQualification>> generatedSourceQualification,
                Supplier<Optional<ScalarIndexWorkerQualification>> scalarIndexQualification) {
            this(workers, journal, fencer, controlEpoch, generatedSourceQualification, scalarIndexQualification,
                    Optional::empty, worker -> true);
        }

        /** Include the optional signed extent role and the actual registered private Worker readiness owner. */
        public Dependencies(Supplier<List<WorkerInfo>> workers, Supplier<WriteCommitJournal> journal,
                Supplier<WriteCommitFencer> fencer, LongSupplier controlEpoch,
                Supplier<Optional<LanceGeneratedSourceQualification>> generatedSourceQualification,
                Supplier<Optional<ScalarIndexWorkerQualification>> scalarIndexQualification,
                Supplier<Optional<LanceBlobExtentQualification>> blobExtentQualification,
                java.util.function.Predicate<WorkerInfo> blobExtentReady) {
            this.workers = Objects.requireNonNull(workers);
            this.journal = Objects.requireNonNull(journal);
            this.fencer = Objects.requireNonNull(fencer);
            this.controlEpoch = Objects.requireNonNull(controlEpoch);
            this.generatedSourceQualification = Objects.requireNonNull(generatedSourceQualification);
            this.scalarIndexQualification = Objects.requireNonNull(scalarIndexQualification);
            this.blobExtentQualification = Objects.requireNonNull(blobExtentQualification);
            this.blobExtentReady = Objects.requireNonNull(blobExtentReady);
        }

        private ScalarIndexWorkerQualification requireScalarIndexQualification() {
            return Objects.requireNonNull(scalarIndexQualification.get()).orElseThrow(() ->
                    new UnsupportedOperationException("Independent scalar index release is not qualified"));
        }

        private Optional<LanceGeneratedSourceQualification> currentGeneratedSourceQualification() {
            return Objects.requireNonNull(generatedSourceQualification.get());
        }

        public Supplier<List<WorkerInfo>> workers() { return workers; }
        public Supplier<WriteCommitJournal> journal() { return journal; }
        public Supplier<WriteCommitFencer> fencer() { return fencer; }
        public LongSupplier controlEpoch() { return controlEpoch; }

        OriginalRetainedMediaHolds.Attempt beginOriginalMedia(
                org.pangrova.connector.api.query.ConnectorQueryAuthority owner, SourceTableKey key,
                org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
                SourceRetentionIdentity identity, SourceExactClosureAuthority authority) {
            return originalMediaHolds.begin(owner, key, deployment, identity, authority);
        }

        private final IndexReadHolds indexReads = new IndexReadHolds();

        /** Keep the publication pinned through dispatch and task drain, including repeated planning. */
        public IndexReadHolds indexReads() { return indexReads; }

        void cleanupRetainedReads(org.pangrova.connector.api.query.ConnectorQueryAuthority owner,
                org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment) {
            indexReads.cleanup(owner, deployment);
            originalMediaHolds.cleanup(owner, deployment);
        }
    }

    /**
     * Borrow only the publication operations used by this RPC control. The
     * operation references dispatch to the original live catalog authority;
     * there is no copied, cached or independently mutable catalog state.
     */
    static final class SourcePublicationOperations {
        private final Function<SourcePublicationReservation, Optional<SourceCleanupBatch>> cleanupReservation;
        private final BiConsumer<SourcePublicationReservation, SourceCleanupBatch> cleanupCompletion;
        private final ExactCleanupCompletion exactCleanupCompletion;
        private final PreparationIssuer preparationIssuer;
        private final PreparationAcknowledger preparationAcknowledger;
        private final JoinedObjectRegistrar joinedObjectRegistrar;

        SourcePublicationOperations(ManagedSourceCatalog authority) {
            Objects.requireNonNull(authority);
            cleanupReservation = authority::reserveCleanup;
            cleanupCompletion = authority::completeCleanup;
            exactCleanupCompletion = authority::completeExactCleanup;
            preparationIssuer = authority::issuePreparation;
            preparationAcknowledger = authority::acknowledgePreparation;
            joinedObjectRegistrar = authority::registerJoinedObjects;
        }

        Optional<SourceCleanupBatch> reserveCleanup(SourcePublicationReservation reservation) {
            return cleanupReservation.apply(reservation);
        }

        void completeCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch) {
            cleanupCompletion.accept(reservation, batch);
        }

        void completeExactCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch,
                SourceCleanupAbsenceProof proof) {
            exactCleanupCompletion.complete(reservation, batch, proof);
        }

        SourcePrepareInvocation issuePreparation(SourcePublicationReservation reservation, int pageIndex,
                String afterPath, String workerEndpoint, byte[] requestSha256) {
            return preparationIssuer.issue(reservation, pageIndex, afterPath, workerEndpoint, requestSha256);
        }

        void acknowledgePreparation(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
                byte[] responseSha256) {
            preparationAcknowledger.acknowledge(reservation, invocation, responseSha256);
        }

        void registerJoinedObjects(SourcePublicationReservation reservation, PreparedSourcePublication publication,
                SourceObjectPage page, SourcePrepareInvocation invocation, byte[] joinedResponse) {
            joinedObjectRegistrar.register(reservation, publication, page, invocation, joinedResponse);
        }
    }

    @FunctionalInterface
    private interface ExactCleanupCompletion {
        void complete(SourcePublicationReservation reservation, SourceCleanupBatch batch,
                SourceCleanupAbsenceProof proof);
    }

    @FunctionalInterface
    private interface PreparationIssuer {
        SourcePrepareInvocation issue(SourcePublicationReservation reservation, int pageIndex, String afterPath,
                String workerEndpoint, byte[] requestSha256);
    }

    @FunctionalInterface
    private interface PreparationAcknowledger {
        void acknowledge(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
                byte[] responseSha256);
    }

    @FunctionalInterface
    private interface JoinedObjectRegistrar {
        void register(SourcePublicationReservation reservation, PreparedSourcePublication publication,
                SourceObjectPage page, SourcePrepareInvocation invocation, byte[] joinedResponse);
    }

    private static final long REQUEST_TIMEOUT_MS = 60_000;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private final CatalogDescriptor catalog;
    private final Dependencies dependencies;
    private final NativeDatasetControlClient client;
    private final SourcePublicationOperations sourceOperations;
    private final ManagedSourceCatalog sourceCatalog;
    private final Optional<SourceExactClosureAuthority> readReceiptAuthority;
    private volatile Supplier<Optional<WorkerInfo>> ossScalarManifestReader;
    private volatile Supplier<Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>>
            ossSelectedRead;
    private volatile Supplier<Optional<org.pangrova.protocol.catalog.LanceOssOverwriteQualification>>
            ossOverwrite;
    private volatile Supplier<Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification>>
            ossMutation;
    private final Optional<SourceSchemaMutationAuthority> schemaMutationAuthority;
    private final Optional<SourceRowDeletionAuthority> rowMutationAuthority;
    private final Optional<ManagedSourceMutationStorage> mutationStorage;
    private final Optional<OrdinaryPublicationStorage> ordinaryStorage;
    private final Optional<WorkerRealtimeEventPublisher> realtimeEvents;
    private final Optional<WorkerRealtimeEventInitializer> realtimeInitializer;
    private final Supplier<Optional<OfficialIndexWorkerQualification>> officialIndexQualification;
    private final Optional<ExternalSourceRegistrationService> externalRegistration;
    private final Supplier<Optional<OriginalOssBlobReader>> originalOssBlobReader;

    @org.pangrova.common.api.annotation.Internal
    public record OriginalOssBlobReader(WorkerInfo worker,
            org.pangrova.protocol.catalog.LanceOssBlobReadQualification qualification) {
        public OriginalOssBlobReader {
            Objects.requireNonNull(worker);
            if (worker.workerExecutionIdentity() == null) {
                throw new IllegalArgumentException("Original OSS read requires its registered Worker");
            }
            Objects.requireNonNull(qualification).requireInventory(worker.capabilityInventory());
        }
    }

    /** Qualifies only the signed current B-tree producer or independent observer. */
    @FunctionalInterface
    public interface ScalarIndexWorkerQualification {
        boolean qualifies(WorkerInfo worker, boolean independentObserver);

        /** A signed producer and observer must agree on a single storage provider. */
        default StorageType provider() { return StorageType.S3; }

        /** Existing independently qualified releases remain single-segment. */
        default int segmentCount() { return 1; }

        /** Identity assignment is decided by the independently signed process pair. */
        default LanceScalarIndexIdentityMode mode() { return LanceScalarIndexIdentityMode.RESERVED; }
    }

    /** The original private installation must qualify each registered process for this exact SDK profile. */
    public interface OfficialIndexWorkerQualification {
        boolean qualifies(WorkerInfo worker, SourceOfficialIndexIntent.Specification specification,
                boolean independentObserver);
    }

    /** Seals one active registered process to its independently verified release role. */
    @org.pangrova.common.api.annotation.Internal
    public record OfficialIndexWorkerEnrollment(WorkerInfo worker, LanceOfficialIndexQualification qualification) {
        public OfficialIndexWorkerEnrollment {
            Objects.requireNonNull(worker);
            Objects.requireNonNull(qualification);
            if (!activeOfficialIndexWorker(worker)) {
                throw new IllegalArgumentException("Official index requires an active registered Worker");
            }
            qualification.requireInventory(worker.capabilityInventory());
        }

        /** Rechecks the actual registered process, endpoint, role and full Native inventory at selection. */
        public boolean qualifies(WorkerInfo current, LanceOfficialIndexSpec spec,
                LanceIndexQualificationRole role) {
            if (!activeOfficialIndexWorker(current) || qualification.role() != role
                    || !qualification.supports(spec) || !worker.workerId().equals(current.workerId())
                    || !worker.workerExecutionIdentity().equals(current.workerExecutionIdentity())
                    || !worker.host().equals(current.host()) || worker.httpPort() != current.httpPort()
                    || worker.transportPort() != current.transportPort()
                    || worker.resultServerPort() != current.resultServerPort()
                    || worker.copyTaskTlsPort() != current.copyTaskTlsPort()
                    || !worker.capabilityInventory().equals(current.capabilityInventory())) {
                return false;
            }
            qualification.requireInventory(current.capabilityInventory());
            return true;
        }
    }

    /** Builds the original per-process publication qualification from independently enrolled roles. */
    public static OfficialIndexWorkerQualification officialIndexQualification(
            List<OfficialIndexWorkerEnrollment> enrolled) {
        var exact = List.copyOf(enrolled);
        return (worker, specification, observer) -> {
            var role = observer ? LanceIndexQualificationRole.INDEPENDENT_OBSERVE
                    : LanceIndexQualificationRole.BUILD;
            var spec = officialIndexSpec(specification);
            return exact.stream().anyMatch(item -> item.qualifies(worker, spec, role));
        };
    }

    /** Checks only the original retained query resolver's selected target; never selects a pin or Worker. */
    public static boolean qualifiedOfficialReadTarget(List<OfficialIndexWorkerEnrollment> enrolled,
            List<WorkerInfo> active, LanceOfficialIndexSpec spec,
            NativeDatasetReadReceiptPort.OfficialReadTarget target) {
        return active.stream().filter(worker -> activeOfficialIndexWorker(worker)
                && worker.workerId().equals(target.workerId())
                && worker.workerExecutionIdentity().toProto().equals(target.identity())
                && worker.capabilityInventory().equals(target.inventory()))
                .anyMatch(worker -> enrolled.stream().anyMatch(item -> item.qualifies(worker, spec,
                        LanceIndexQualificationRole.SELECTED_READ)));
    }

    /** Pins the unresolved catalog deployment; the Worker resolves credentials locally. */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
                                     NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog) {
        this(catalog, dependencies, client, sourceCatalog, Optional.empty(), Optional.empty());
    }

    /**
     * Install the private typed metadata-mutation host using the current coordinator's own
     * secret resolver and shared filesystem providers, never connector-supplied credentials.
     */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)));
    }

    /** Original realtime role is installed only by its independent same-version release owner. */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)), realtimeEvents);
    }

    /** Only the original release owner installs the external metadata registration service. */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)), realtimeEvents, Optional.empty(),
                externalRegistration);
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage) {
        this(catalog, dependencies, client, sourceCatalog, mutationStorage, ordinaryStorage, Optional.empty());
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents) {
        this(catalog, dependencies, client, sourceCatalog, mutationStorage, ordinaryStorage,
                realtimeEvents, Optional.empty());
    }

    /** Only an already-qualified same-version deployment may explicitly install this private role. */
    WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents, OfficialIndexWorkerQualification qualification) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)), realtimeEvents, Optional.of(qualification));
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<OfficialIndexWorkerQualification> officialIndexQualification) {
        this(catalog, dependencies, client, sourceCatalog, mutationStorage, ordinaryStorage,
                realtimeEvents, officialIndexQualification, Optional.empty());
    }

    /** Distinct externally qualified roles use the same existing Native host and storage providers. */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer) {
        this(catalog, dependencies, client, sourceCatalog, secrets, realtimeEvents, externalRegistration,
                realtimeInitializer, Optional.empty());
    }

    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer,
            Optional<OriginalOssBlobReader> originalReader) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)), realtimeEvents, Optional::empty,
                externalRegistration, realtimeInitializer, originalReader);
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<OfficialIndexWorkerQualification> officialIndexQualification,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this(catalog, dependencies, client, sourceCatalog, mutationStorage, ordinaryStorage,
                realtimeEvents, officialIndexQualification, externalRegistration, Optional.empty());
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<OfficialIndexWorkerQualification> officialIndexQualification,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer) {
        this(catalog, dependencies, client, sourceCatalog, mutationStorage, ordinaryStorage, realtimeEvents,
                () -> officialIndexQualification, externalRegistration, realtimeInitializer, Optional.empty());
    }

    /** Installs a late-bound exact signed role owner; catalog creation does not capture an old enrollment. */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer,
            Optional<OriginalOssBlobReader> originalReader,
            Supplier<Optional<OfficialIndexWorkerQualification>> officialIndexQualification) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)), realtimeEvents, officialIndexQualification,
                externalRegistration, realtimeInitializer, originalReader);
    }

    /** Existing catalog handles observe the independently installed retained read role. */
    public WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer,
            Supplier<Optional<OriginalOssBlobReader>> originalReader,
            Supplier<Optional<OfficialIndexWorkerQualification>> officialIndexQualification) {
        this(catalog, dependencies, client, sourceCatalog, Optional.of(new ManagedSourceMutationStorage(secrets)),
                Optional.of(new OrdinaryPublicationStorage(secrets)), realtimeEvents, officialIndexQualification,
                externalRegistration, realtimeInitializer, originalReader);
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Supplier<Optional<OfficialIndexWorkerQualification>> officialIndexQualification,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer,
            Optional<OriginalOssBlobReader> originalReader) {
        this(catalog, dependencies, client, sourceCatalog, mutationStorage, ordinaryStorage, realtimeEvents,
                officialIndexQualification, externalRegistration, realtimeInitializer, fixedOssReader(originalReader));
    }

    private static Supplier<Optional<OriginalOssBlobReader>> fixedOssReader(Optional<OriginalOssBlobReader> reader) {
        Objects.requireNonNull(reader);
        return () -> reader;
    }

    private WorkerNativeDatasetControl(CatalogDescriptor catalog, Dependencies dependencies,
            NativeDatasetControlClient client, ManagedSourceCatalog sourceCatalog,
            Optional<ManagedSourceMutationStorage> mutationStorage,
            Optional<OrdinaryPublicationStorage> ordinaryStorage,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            Supplier<Optional<OfficialIndexWorkerQualification>> officialIndexQualification,
            Optional<ExternalSourceRegistrationService> externalRegistration,
            Optional<WorkerRealtimeEventInitializer> realtimeInitializer,
            Supplier<Optional<OriginalOssBlobReader>> originalReader) {
        this.originalOssBlobReader = Objects.requireNonNull(originalReader);
        this.realtimeInitializer = Objects.requireNonNull(realtimeInitializer);
        this.externalRegistration = Objects.requireNonNull(externalRegistration);
        this.officialIndexQualification = Objects.requireNonNull(officialIndexQualification);
        this.realtimeEvents = Objects.requireNonNull(realtimeEvents);
        this.catalog = Objects.requireNonNull(catalog);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.sourceCatalog = Objects.requireNonNull(sourceCatalog);
        this.sourceOperations = new SourcePublicationOperations(sourceCatalog);
        this.readReceiptAuthority = sourceCatalog instanceof SourceExactClosureAuthority exact
                ? Optional.of(exact) : Optional.empty();
        this.schemaMutationAuthority = sourceCatalog instanceof SourceSchemaMutationAuthority mutation
                ? Optional.of(mutation) : Optional.empty();
        this.rowMutationAuthority = sourceCatalog instanceof SourceRowDeletionAuthority mutation
                ? Optional.of(mutation) : Optional.empty();
        this.mutationStorage = Objects.requireNonNull(mutationStorage);
        this.ordinaryStorage = Objects.requireNonNull(ordinaryStorage);
        this.client = Objects.requireNonNull(client);
    }

    @Override public Optional<ExternalSourceRegistrationService> externalSourceRegistration(ConnectorSession session) {
        return externalRegistration;
    }

    /** Private format-only observation. The host owns external scope and original provider receipts. */
    @org.pangrova.common.api.annotation.Internal
    public LanceExternalManifestObservationResult observeExternalManifest(ConnectorSession session,
            LanceExternalManifestObservationRequest request, String workerId,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity workerIdentity) {
        LanceExternalManifestCodec.requireRequest(request);
        if (!catalogBinding().equals(request.getCatalog()) || !security(session).equals(request.getSecurity())) {
            throw new SecurityException("External observation differs from its exact original catalog or principal");
        }
        return observeExternalManifest(client, dependencies.workers(), request, workerId, workerIdentity);
    }

    /** Submit only to the independently selected live process, retaining its identity across the response. */
    public static LanceExternalManifestObservationResult observeExternalManifest(NativeDatasetControlClient client,
            Supplier<List<WorkerInfo>> workers, LanceExternalManifestObservationRequest request,
            String workerId, org.pangrova.protocol.execution.identity.WorkerExecutionIdentity workerIdentity) {
        LanceExternalManifestCodec.requireRequest(request);
        var worker = exactExternalWorker(workers, workerId, workerIdentity);
        var response = client.call(workerEndpoint(worker),
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_EXTERNAL_MANIFEST_OBSERVE, request),
                request.getDeadlineEpochMs());
        try {
            var observed = response.getPayload().unpack(LanceExternalManifestObservationResult.class);
            LanceExternalManifestCodec.requireResult(request, observed);
            var current = exactExternalWorker(workers, workerId, workerIdentity);
            if (!workerEndpoint(worker).equals(workerEndpoint(current))) {
                throw new IllegalStateException("External observation Worker changed endpoint before settlement");
            }
            return observed;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Native external observation response is malformed", malformed);
        }
    }

    /** Only the exact registered process chosen by independent release qualification may observe the manifest. */
    private static WorkerInfo exactExternalWorker(
            Supplier<List<WorkerInfo>> workers, String workerId,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity identity) {
        Objects.requireNonNull(identity);
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("External observation requires its original registered Worker");
        }
        return workers.get().stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE && workerId.equals(worker.workerId())
                        && identity.equals(worker.workerExecutionIdentity())).findFirst()
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    @Override public boolean supportsRealtimeEventTableCreate() {
        if (realtimeInitializer.isEmpty() || mutationStorage.isEmpty() || readReceiptAuthority.isEmpty()
                || !(sourceCatalog instanceof SourceRealtimeEventInitializationAuthority)) {
            return false;
        }
        try {
            var provider = StorageObjectScope.requireRemoteProvider(catalog.properties().get("warehouse"));
            if (provider == StorageType.S3) {
                org.pangrova.protocol.catalog.CatalogStorageRoutingContract.requireS3Routing(catalog.properties());
            } else if (provider == StorageType.OSS) {
                org.pangrova.protocol.catalog.CatalogStorageRoutingContract.ordinaryOssWriteOptions(
                        catalog.properties());
            } else {
                return false;
            }
            return realtimeInitializer.orElseThrow().qualified(provider);
        } catch (IllegalArgumentException unavailableProvider) {
            return false;
        }
    }

    @Override public SourceSnapshot initializeRealtimeEventTable(ConnectorSession session,
            org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent intent,
            byte[] originalAuthorizationScope) {
        if (!supportsRealtimeEventTableCreate()) {
            throw new UnsupportedOperationException("Original realtime initialization release is not qualified");
        }
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            if (!query.queryId().equals(intent.executionId())
                    || !security(session).getTenantId().equals(intent.base().table().key().tenant())) {
                throw new IllegalArgumentException(
                        "Realtime initialization differs from its original admitted execution");
            }
            var authority = (SourceRealtimeEventInitializationAuthority) sourceCatalog;
            var initializer = realtimeInitializer.orElseThrow();
            var storage = mutationStorage.orElseThrow();
            return storage.executeRealtime(catalog, intent.base().reference(), (accessor, location) ->
                    initializer.complete(intent, catalogBinding(), security(session), originalAuthorizationScope,
                            authority, readReceiptAuthority.orElseThrow(), accessor, location,
                            WorkerNativeDatasetControl::newMutationIdentity,
                            () -> mutationLease(query, intent.executionId())));
        } catch (java.io.IOException failure) {
            throw new NativeDatasetControlRpcException("Original realtime initialization remains unconfirmed", failure);
        }
    }

    @Override public void verifyRealtimeEventTable(ConnectorSession session, AcceptedSourceSnapshot reference,
            byte[] originalAuthorizationScope) {
        if (!supportsRealtimeEventTableCreate()) {
            throw new UnsupportedOperationException("Original realtime initialization release is not qualified");
        }
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var principal = security(session);
            if (!principal.getTenantId().equals(reference.tenant())) {
                throw new IllegalArgumentException("Realtime verification differs from its original tenant");
            }
            var authority = (SourceRealtimeEventInitializationAuthority) sourceCatalog;
            authority.requireAcceptedRealtimeInitialization(reference, query.queryId(), principal.getPrincipal(),
                    originalAuthorizationScope);
        }
    }

    /** The independent Meta event release and the exact warehouse provider are both required. */
    public static boolean metaRealtimeEventsQualified(CatalogDescriptor catalog,
            java.util.Optional<WorkerRealtimeEventPublisher> realtimeEvents) {
        return realtimeEvents.filter(WorkerRealtimeEventPublisher::qualified).isPresent()
                && StorageObjectScope.remoteProvider(catalog.properties().get("warehouse"))
                    .filter(provider -> provider == StorageType.S3).isPresent();
    }

    /** Same original Worker observation over the Meta-issued event authority, without a source catalog port. */
    public static String metaObserveRealtimeEventStore(CatalogDescriptor catalog, ConnectorSession session,
            AcceptedSourceSnapshot accepted,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorization,
            java.util.Optional<WorkerRealtimeEventPublisher> realtimeEvents) {
        if (!metaRealtimeEventsQualified(catalog, realtimeEvents)) {
            throw new UnsupportedOperationException("Realtime event publisher provider is not qualified");
        }
        return realtimeEvents.orElseThrow(() -> new UnsupportedOperationException(
                        "Realtime event release is not qualified"))
                .observe(CatalogExecutionBindingFactory.from(catalog), security(catalog, session), accepted,
                        authorization);
    }

    /** Same original event redo publication over the Meta-issued event authority. */
    public static org.pangrova.connector.api.write.CommittedWrite metaPublishRealtimeEvents(
            CatalogDescriptor catalog, ConnectorSession session,
            org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation allocation,
            List<byte[]> fragments, DistributedWriteCommitContext context,
            java.util.Optional<WorkerRealtimeEventPublisher> realtimeEvents) {
        if (!metaRealtimeEventsQualified(catalog, realtimeEvents)) {
            throw new UnsupportedOperationException("Realtime event publisher provider is not qualified");
        }
        return realtimeEvents.orElseThrow(() -> new UnsupportedOperationException(
                        "Realtime event release is not qualified"))
                .publish(CatalogExecutionBindingFactory.from(catalog), security(catalog, session), allocation,
                        fragments, context);
    }

    @Override
    public boolean realtimeEventsQualified() {
        return metaRealtimeEventsQualified(catalog, realtimeEvents);
    }

    @Override
    public String observeRealtimeEventStore(ConnectorSession session, AcceptedSourceSnapshot accepted,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorization) {
        return metaObserveRealtimeEventStore(catalog, session, accepted, authorization, realtimeEvents);
    }

    @Override
    public org.pangrova.connector.api.write.CommittedWrite publishRealtimeEvents(ConnectorSession session,
            org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation allocation,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        return metaPublishRealtimeEvents(catalog, session, allocation, fragments, context, realtimeEvents);
    }

    @Override
    public byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns) {
        return schemaObservation(session, columns, false, List.of())
                .getPhysicalSchemaSha256().getDigest().toByteArray();
    }

    @Override
    public byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile) {
        return schemaObservation(session, columns, false, List.of(), profile)
                .getPhysicalSchemaSha256().getDigest().toByteArray();
    }

    @Override
    public org.pangrova.connector.api.metadata.NativeDatasetInputSchema inputSchema(
            ConnectorSession session, List<ConnectorTableMetadata.Column> columns) {
        return inputSchema(session, columns, org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD);
    }

    @Override
    public org.pangrova.connector.api.metadata.NativeDatasetInputSchema inputSchema(
            ConnectorSession session, List<ConnectorTableMetadata.Column> columns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile) {
        switch (profile) {
            case STANDARD, ORDINARY_VECTOR -> { }
            default -> throw new IllegalArgumentException("Published ordinary input schema profile is unsupported");
        }
        return inputSchema(session, columns, List.of(), profile);
    }

    /** Metadata-only admission check; the connector's exact current source owner already selected the base. */
    public boolean supportsOriginalBlobExtentAppend(ConnectorSession session, AcceptedSourceSnapshot source) {
        var owner = session.getQueryAuthority().orElseThrow();
        var binding = catalogBinding();
        if (owner.isClosed() || !source.tenant().equals(security(session).getTenantId())
                || !source.deployment().catalog().equals(binding.getCatalogName())
                || !source.deployment().incarnation().equals(binding.getCatalogIncarnationId())
                || source.deployment().revision() != binding.getCatalogRevision()) {
            throw new SecurityException("Original Blob extent append differs from the current query source");
        }
        try (var operation = owner.enterOperation()) {
            var qualified = Objects.requireNonNull(dependencies.blobExtentQualification.get())
                    .filter(value -> value.matches(source));
            if (qualified.isEmpty()) return false;
            qualified.orElseThrow().eligible(
                    dependencies.workers().get().stream().filter(dependencies.blobExtentReady).toList());
            return true;
        }
    }

    /** Narrow Meta owner: compare the real empty declaration and signed release before issuing any original input. */
    public static List<WorkerInfo> requireMetaBlobGenesis(CatalogDescriptor catalog, ConnectorSession session,
            org.pangrova.connector.api.metadata.OriginalBlobCreateScope source, Dependencies dependencies) {
        return metaBlobGenesisRole(catalog, session, source, dependencies).workers();
    }

    /** Signed ABI release and the current enrolled original Worker cohort are one selection. */
    public record GenesisRole(LanceBlobExtentQualification release, List<WorkerInfo> workers) {
        public GenesisRole { workers = List.copyOf(workers); }
    }

    public static GenesisRole metaBlobGenesisRole(CatalogDescriptor catalog, ConnectorSession session,
            org.pangrova.connector.api.metadata.OriginalBlobCreateScope source, Dependencies dependencies) {
        var owner = session.getQueryAuthority().orElseThrow();
        var binding = CatalogExecutionBindingFactory.from(catalog);
        if (owner.isClosed() || !source.table().key().tenant().equals(security(catalog, session).getTenantId())
                || !source.deployment().catalog().equals(binding.getCatalogName())
                || !source.deployment().incarnation().equals(binding.getCatalogIncarnationId())
                || source.deployment().revision() != binding.getCatalogRevision()) {
            throw new SecurityException("Meta Blob GENESIS differs from the current query and deployment");
        }
        try (var operation = owner.enterOperation()) {
            var role = dependencies.blobExtentQualification.get().filter(value -> value.matches(source))
                    .orElseThrow(() -> new SecurityException("No current release for this exact Blob genesis"));
            return new GenesisRole(role, role.eligible(dependencies.workers().get().stream()
                    .filter(dependencies.blobExtentReady).toList()));
        }
    }

    /** Resolve the signed P2 Native release for an already committed exact accepted parent. */
    public static GenesisRole metaBlobAppendRole(CatalogDescriptor catalog, ConnectorSession session,
            AcceptedSourceSnapshot source, Dependencies dependencies) {
        var owner=session.getQueryAuthority().orElseThrow();
        var binding=CatalogExecutionBindingFactory.from(catalog);
        if (owner.isClosed() || !source.tenant().equals(security(catalog,session).getTenantId())
                || !source.deployment().catalog().equals(binding.getCatalogName())
                || !source.deployment().incarnation().equals(binding.getCatalogIncarnationId())
                || source.deployment().revision()!=binding.getCatalogRevision()) {
            throw new SecurityException("Meta Blob APPEND differs from its current source deployment");
        }
        try (var operation=owner.enterOperation()) {
            var release=dependencies.blobExtentQualification.get().filter(value -> value.matches(source))
                    .orElseThrow(() -> new SecurityException("Missing signed Native role for this exact Blob parent"));
            return new GenesisRole(release,release.eligible(dependencies.workers().get().stream()
                    .filter(dependencies.blobExtentReady).toList()));
        }
    }

    /** A real version-zero definition is metadata only; it cannot stand in for an accepted snapshot. */
    @Override
    public boolean supportsOriginalBlobExtentCreate(ConnectorSession session,
            org.pangrova.connector.api.metadata.OriginalBlobCreateScope source) {
        var owner = session.getQueryAuthority().orElseThrow();
        var binding = catalogBinding();
        if (owner.isClosed() || !source.table().key().tenant().equals(security(session).getTenantId())
                || !source.deployment().catalog().equals(binding.getCatalogName())
                || !source.deployment().incarnation().equals(binding.getCatalogIncarnationId())
                || source.deployment().revision() != binding.getCatalogRevision()) {
            throw new SecurityException("Original Blob CREATE extent differs from the current query source");
        }
        try (var operation = owner.enterOperation()) {
            var qualified = Objects.requireNonNull(dependencies.blobExtentQualification.get())
                    .filter(value -> value.matches(source));
            if (qualified.isEmpty()) return false;
            qualified.orElseThrow().eligible(
                    dependencies.workers().get().stream().filter(dependencies.blobExtentReady).toList());
            return true;
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.NativeDatasetInputSchema managedBlobInputSchema(
            ConnectorSession session, List<ConnectorTableMetadata.Column> columns, List<String> declaredColumns) {
        if (declaredColumns == null || declaredColumns.isEmpty()) {
            throw new IllegalArgumentException("Managed Blob schema requires its declared column");
        }
        var names = List.copyOf(declaredColumns);
        var selected = Set.copyOf(names);
        if (names.size() != selected.size() || !columns.stream().map(ConnectorTableMetadata.Column::name)
                .filter(selected::contains).toList().equals(names)) {
            throw new IllegalArgumentException("Managed Blob fields must follow the exact declared schema order");
        }
        return inputSchema(session, columns, names,
                org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD);
    }

    private org.pangrova.connector.api.metadata.NativeDatasetInputSchema inputSchema(
            ConnectorSession session, List<ConnectorTableMetadata.Column> columns, List<String> managedBlobColumns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile) {
        var observed = schemaObservation(session, columns, true, managedBlobColumns, profile);
        return verifiedInputSchema(observed, managedBlobColumns);
    }

    private static org.pangrova.connector.api.metadata.NativeDatasetInputSchema verifiedInputSchema(
            DatasetSchemaFingerprintResult observed, List<String> managedBlobColumns) {
        if (observed.getInputArrowSchemaIpc().isEmpty()
                || !ProtocolChecksums.sha256(observed.getInputArrowSchemaIpc())
                        .equals(observed.getInputArrowSchemaSha256())) {
            throw new IllegalArgumentException("Native input Arrow metadata differs from its observation");
        }
        var target = managedBlobColumns.isEmpty() ? observed.getPhysicalSchemaSha256()
                : observed.getManagedBlobTargetSchemaSha256();
        requireSha256(target);
        return new org.pangrova.connector.api.metadata.NativeDatasetInputSchema(
                target.getDigest().toByteArray(), observed.getInputArrowSchemaIpc().toByteArray());
    }

    private DatasetSchemaFingerprintResult schemaObservation(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns, boolean includeInputSchema, List<String> managedBlobColumns) {
        return schemaObservation(session, columns, includeInputSchema, managedBlobColumns,
                org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD);
    }

    private DatasetSchemaFingerprintResult schemaObservation(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns, boolean includeInputSchema, List<String> managedBlobColumns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile) {
        return observeSchema(catalog, session, columns, includeInputSchema, managedBlobColumns, profile,
                client, endpoint(), deadline());
    }

    /** The authenticated schema-only command neither opens a dataset nor grants write authority. */
    public static byte[] observeManagedSchema(CatalogDescriptor catalog, ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile,
            List<WorkerInfo> active, NativeDatasetControlClient client, java.time.Instant expiresAt) {
        var worker = active.stream().filter(w -> w.healthState() == HealthState.ACTIVE
                        && w.workerExecutionIdentity() != null)
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        var observed = observeSchema(catalog, session, columns, false, List.of(), profile, client,
                workerEndpoint(worker), Math.min(deadline(), expiresAt.toEpochMilli()));
        return observed.getPhysicalSchemaSha256().getDigest().toByteArray();
    }

    /** Observe the exact input Arrow schema over the same authenticated Worker command. */
    public static org.pangrova.connector.api.metadata.NativeDatasetInputSchema observeManagedInputSchema(
            CatalogDescriptor catalog, ConnectorSession session, List<ConnectorTableMetadata.Column> columns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile, List<WorkerInfo> active,
            NativeDatasetControlClient client, java.time.Instant expiresAt) {
        if (profile != org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD
                && profile != org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.ORDINARY_VECTOR) {
            throw new IllegalArgumentException("Published ordinary input schema profile is unsupported");
        }
        var worker = active.stream().filter(w -> w.healthState() == HealthState.ACTIVE
                        && w.workerExecutionIdentity() != null)
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        var observed = observeSchema(catalog, session, columns, true, List.of(), profile, client,
                workerEndpoint(worker), Math.min(deadline(), expiresAt.toEpochMilli()));
        return verifiedInputSchema(observed, List.of());
    }

    /** Schema-only: the target is the official managed Blob representation, not the input ROW. */
    public static org.pangrova.connector.api.metadata.NativeDatasetInputSchema observeManagedBlobSchema(
            CatalogDescriptor catalog, ConnectorSession session, List<ConnectorTableMetadata.Column> columns,
            List<String> blobColumns, List<WorkerInfo> active, NativeDatasetControlClient client, java.time.Instant expiresAt) {
        var names = List.copyOf(blobColumns);
        if (names.size() != 1 || columns.stream().filter(c -> c.name().equals(names.get(0))).count() != 1) {
            throw new IllegalArgumentException("Expected exactly one declared managed Blob field");
        }
        var worker = active.stream().filter(w -> w.healthState() == HealthState.ACTIVE && w.workerExecutionIdentity() != null)
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        var response = observeSchema(catalog, session, columns, true, names,
                org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD, client, workerEndpoint(worker),
                Math.min(deadline(), expiresAt.toEpochMilli()));
        return verifiedInputSchema(response, names);
    }

    private static DatasetSchemaFingerprintResult observeSchema(CatalogDescriptor catalog, ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns, boolean includeInputSchema, List<String> managedBlobColumns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile, NativeDatasetControlClient client,
            URI target, long deadline) {
        if (profile != org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD
                && !managedBlobColumns.isEmpty()) {
            throw new IllegalArgumentException("Realtime event schema does not declare original Blob input");
        }
        var schema = NativeDatasetSchemaCompiler.compile(columns);
        var request = DatasetSchemaFingerprintRequest.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(catalog))
                .setSecurity(security(catalog, session)).setSchema(schema.schema()).addAllColumnTypes(schema.columnTypes())
                .setDeadlineEpochMs(deadline).setIncludeInputArrowSchema(includeInputSchema)
                .setSchemaProfile(org.pangrova.protocol.write.NativeDatasetSchemaProfiles.encode(profile))
                .addAllManagedBlobColumns(managedBlobColumns).build();
        var response = client.call(target,
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request), deadline);
        try {
            var observed = response.getPayload().unpack(DatasetSchemaFingerprintResult.class);
            requireSha256(observed.getPhysicalSchemaSha256());
            if (observed.hasManagedBlobTargetSchemaSha256() == managedBlobColumns.isEmpty()) {
                throw new IllegalArgumentException("Native schema observation differs from its declared format");
            }
            return observed;
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Native storage schema response is malformed", failure);
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.NativeDatasetScanPage scanPartitions(
            ConnectorSession session, AcceptedSourceSnapshot snapshot,
            java.util.OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget) {
        if (snapshot.datasetUri().startsWith("oss://")) {
            if (scalarManifestReader().isPresent()) {
                return scanObservedScalarManifest(session, snapshot, afterPartitionId, pageSize, budget);
            }
            return withOssMutationRead(session, snapshot, true, (execution, context, worker) ->
                    scanOriginalOssSelectedManifest(snapshot, afterPartitionId, pageSize, budget,
                            execution, context, worker));
        }
        return scan(session, snapshot, afterPartitionId, pageSize, budget,
                Optional.empty(), Optional.empty(), false, ByteString.EMPTY).page();
    }

    @Override
    public Optional<List<NativeDatasetOriginalField>> generatedValueSourceFields(
            ConnectorSession session, AcceptedSourceSnapshot snapshot, SplitPlanningBudget budget) {
        var release = dependencies.currentGeneratedSourceQualification();
        if (release.isEmpty() || !snapshot.datasetUri().startsWith("s3://")
                || snapshot.exactRevisionScopeSha256().isEmpty()) return Optional.empty();
        var proof = release.orElseThrow();
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var worker = dependencies.workers().get().stream()
                    .filter(candidate -> candidate.healthState() == HealthState.ACTIVE
                            && candidate.workerExecutionIdentity() != null
                            && proof.supportsInventory(candidate.capabilityInventory()))
                    .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                    .orElseThrow(NativeDatasetWorkerUnavailableException::new);
            var observed = scanFields(session, snapshot, budget, worker, ByteString.EMPTY);
            if (!dependencies.currentGeneratedSourceQualification().filter(proof::equals).isPresent()
                    || dependencies.workers().get().stream().noneMatch(current ->
                            current.healthState() == HealthState.ACTIVE
                            && worker.workerId().equals(current.workerId())
                            && worker.workerExecutionIdentity().equals(current.workerExecutionIdentity())
                            && worker.host().equals(current.host()) && worker.httpPort() == current.httpPort()
                            && proof.supportsInventory(current.capabilityInventory()))) {
                throw new IllegalStateException("Generated-source Worker release changed during observation");
            }
            return Optional.of(observed.schema().orElseThrow().fields());
        }
    }

    @Override
    public NativeDatasetOriginalSchema schemaEvolutionFields(ConnectorSession session,
            AcceptedSourceSnapshot snapshot, SplitPlanningBudget budget, Set<String> columns) {
        if (snapshot.datasetUri().startsWith("oss://")) {
            var qualification = dependencies.requireScalarIndexQualification();
            if (qualification.provider() != StorageType.OSS
                    || !(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) {
                throw new UnsupportedOperationException("OSS schema discovery requires its signed scalar roles");
            }
            var query = session.getQueryAuthority().orElseThrow();
            try (var operation = query.enterOperation()) {
                var current = original.requireCurrentOssMutationTarget(snapshot);
                var key = current.table().key();
                var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                        catalog.name(), key.table().schema(), key.table().table());
                var scope = org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(
                        table, columns, table);
                var encodedScope = ByteString.copyFrom(DeferredAuthorizationScopeCodec.encode(scope));
                var builder = selectScalarIndexWorker(false, Optional.empty());
                var target = selectScalarIndexWorker(true, Optional.of(builder.worker()));
                var observer = dependencies.workers().get().stream()
                        .filter(WorkerNativeDatasetControl::activeScalarIndexWorker)
                        .filter(worker -> scalarIndexTarget(worker).equals(target)).findFirst().orElseThrow();
                var result = scanFields(session, snapshot, budget, observer, encodedScope);
                original.requireCurrentOssMutationTarget(snapshot);
                selectScalarIndexWorker(false, Optional.empty());
                if (!selectScalarIndexWorker(true, Optional.of(builder.worker())).equals(target)) {
                    throw new IllegalStateException("Original scalar schema observer changed");
                }
                return result.schema().orElseThrow();
            }
        }
        if (schemaMutationAuthority.isEmpty() || mutationStorage.isEmpty() || readReceiptAuthority.isEmpty()
                || !snapshot.datasetUri().startsWith("s3://") || snapshot.exactRevisionScopeSha256().isEmpty()) {
            throw new UnsupportedOperationException("Published schema alteration requires exact managed S3 storage");
        }
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var lease = mutationLease(query, query.queryId());
            var producer = mutationProducer();
            var observed = scanFields(session, snapshot, budget, producer, ByteString.EMPTY);
            currentOriginalReadWorker(producer);
            lease.requireCurrent().run();
            return observed.schema().orElseThrow();
        }
    }

    private WorkerInfo mutationProducer() {
        var workers = dependencies.workers().get().stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE
                        && worker.workerExecutionIdentity() != null).toList();
        var producer = workers.stream()
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        selectIndependentObserverWorker(workers, workerEndpoint(producer));
        return producer;
    }

    private record ScanObservation(org.pangrova.connector.api.metadata.NativeDatasetScanPage page,
            Optional<NativeDatasetOriginalSchema> schema, Optional<LanceSelectedStableRows> rows) {}

    // Worker placement and observation shape are independent. Schema inspection alone requests
    // original fields, which are valid only on the first single-partition page.
    private ScanObservation scanFields(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            SplitPlanningBudget budget, WorkerInfo observer, ByteString schemaScope) {
        return scan(session, snapshot, OptionalLong.empty(), 1, budget, Optional.of(observer), Optional.empty(),
                true, schemaScope);
    }

    @Override
    public org.pangrova.connector.api.metadata.NativeDatasetScanPage scanOrdinaryPartitions(
            ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget) {
        if (!(sourceCatalog instanceof org.pangrova.protocol.catalog.LanceServingSnapshots serving)
                || !key.tenant().equals(security(session).getTenantId())
                || !snapshot.tenant().equals(key.tenant()) || !snapshot.datasetUri().startsWith("s3://")
                || snapshot.exactRevisionScopeSha256().isEmpty()
                || !sourceCatalog.deployment().equals(snapshot.deployment())) {
            throw new SecurityException("Ordinary scan requires its original managed Lance source");
        }
        var query = session.getQueryAuthority().orElseThrow(
                () -> new SecurityException("Ordinary scan requires the original query"));
        try (var operation = query.enterOperation()) {
            budget.check(0);
            var closure = serving.ordinaryClosure(session, key, snapshot);
            if (!closure.publication().equals(SourceRetentionIdentity.from(snapshot))) {
                throw new SecurityException("Scan identity changed before Worker planning");
            }
            var observed = scan(session, snapshot, afterPartitionId, pageSize, budget,
                    Optional.empty(), Optional.empty(), false, ByteString.EMPTY, Optional.of(closure));
            budget.check(0);
            if (query.isClosed() || !closure.equals(serving.ordinaryClosure(session, key, snapshot))) {
                throw new SecurityException("Ordinary source changed during Worker planning");
            }
            budget.check(0);
            return observed.page();
        }
    }

    private ScanObservation scan(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget,
            Optional<WorkerInfo> observer, Optional<LanceDeleteSelection> selection, boolean includeOriginalFields,
            ByteString schemaScope) {
        return scan(session, snapshot, afterPartitionId, pageSize, budget, observer, selection,
                includeOriginalFields, schemaScope, Optional.empty());
    }

    private ScanObservation scan(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget,
            Optional<WorkerInfo> observer, Optional<LanceDeleteSelection> selection, boolean includeOriginalFields,
            ByteString schemaScope, Optional<AcceptedSourceClosure> held) {
        long version = snapshot.version();
        byte[] schemaFingerprint = snapshot.schemaSha256();
        if (!security(session).getTenantId().equals(snapshot.tenant())) {
            throw new SecurityException("Scan membership tenant differs");
        }
        if (version <= 0 || schemaFingerprint.length != 32 || pageSize < 1 || pageSize > 256
                || (afterPartitionId.isPresent() && afterPartitionId.getAsLong() < 0)) {
            throw new IllegalArgumentException("Invalid dataset scan pagination");
        }
        budget.check(0);
        var binding = catalogBinding();
        var request = DatasetScanPartitionsRequest.newBuilder().setCatalog(binding).setSecurity(security(session))
                .setDatasetUri(snapshot.datasetUri()).setVersion(version).setPhysicalSchemaSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(schemaFingerprint)))
                .setAcceptedSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, binding))
                .setPageSize(pageSize).setHasCursor(afterPartitionId.isPresent())
                .setIncludeOriginalFields(includeOriginalFields).setOriginalSchemaAuthorizationScope(schemaScope);
        if ((selection.isPresent() || includeOriginalFields) && snapshot.datasetUri().startsWith("oss://")) {
            var worker = observer.orElseThrow();
            var query = session.getQueryAuthority().orElseThrow();
            var owner = mutationLease(query, query.queryId());
            request.setOriginalOssSelectedOwner(org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner
                    .newBuilder().setExecutionId(query.queryId()).setExecutionOwner(owner.owner())
                    .setControlEpoch(owner.epoch()).setWorkerId(worker.workerId())
                    .setWorker(worker.workerExecutionIdentity().toProto()));
            request.setDeadlineEpochMs(owner.deadline());
        }
        selection.ifPresent(request::setDeleteSelection);
        afterPartitionId.ifPresent(request::setAfterPartitionId);
        return executeScan(snapshot, afterPartitionId, pageSize, budget, binding, request, observer, held);
    }

    private ScanObservation executeScan(
            AcceptedSourceSnapshot snapshot, java.util.OptionalLong afterPartitionId,
            int pageSize, SplitPlanningBudget budget, CatalogExecutionBinding binding,
            DatasetScanPartitionsRequest.Builder request, Optional<WorkerInfo> observer,
            Optional<AcceptedSourceClosure> held) {
        int grant = 0;
        boolean entered = false;
        try {
            if (!snapshot.exactRevisionScopeSha256().isEmpty()) {
                var closure = held.orElseGet(() -> readReceiptAuthority.orElseThrow(() ->
                        new IllegalStateException("Retained manifest requires the original catalog authority"))
                        .acceptedExactClosure(snapshot).orElseThrow(() ->
                                new IllegalStateException("Original immutable manifest receipt is unavailable")));
                grant = budget.encodedMetadata()
                        .reserve(Math.toIntExact(NativeRetainedManifestScan.MAX_METADATA_BYTES));
                if (grant < snapshot.manifestSize()) {
                    throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED,
                            "Lance retained manifest exceeds the remaining stage metadata byte grant");
                }
                if (request.hasOriginalOssSelectedOwner()) {
                    request.setDeadlineEpochMs(Math.min(request.getDeadlineEpochMs(), scanDeadline(budget)));
                    NativeRetainedManifestScan.attachQualifiedOssSelected(request, snapshot, closure, grant);
                } else {
                    NativeRetainedManifestScan.attach(request, snapshot, closure, grant);
                }
            }
            long deadline = request.hasOriginalOssSelectedOwner() ? request.getDeadlineEpochMs() : scanDeadline(budget);
            var scan = request.setDeadlineEpochMs(deadline).build();
            var command = command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS, scan);
            var worker = observer.map(WorkerNativeDatasetControl::workerEndpoint)
                    .orElseGet(this::endpoint);
            budget.check(0);
            entered = true;
            var response = client.call(worker, command, deadline);
            var observation = NativeRetainedManifestScan.observation(scan, response);
            var page = NativeDatasetScanPages.decode(response, binding, snapshot, afterPartitionId, pageSize);
            // Only a complete, original joined response can return unused
            // physical read credit. Failed or uncertain calls retain their grant.
            if (grant != 0) budget.encodedMetadata().refund(Math.toIntExact(grant - observation.consumedBytes()));
            budget.check(0);
            return new ScanObservation(page, observation.schema(), observation.selectedRows());
        } finally {
            if (!entered && grant != 0) budget.encodedMetadata().refund(grant);
        }
    }

    static long scanDeadline(SplitPlanningBudget budget) {
        budget.check(0);
        long remaining = budget.deadlineNanos() - System.nanoTime();
        if (remaining <= 0) budget.check(0);
        long millis = Math.max(1, java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(remaining));
        return Math.addExact(System.currentTimeMillis(), Math.min(REQUEST_TIMEOUT_MS, millis));
    }

    @Override
    public boolean supportsOriginalExtentPartitionWorker(DataSplit split, RetainedReadWorker desired) {
        if (!split.hasCatalog() || !split.getCatalog().equals(catalogBinding()) || !split.hasFileDetail()
                || !split.getFileDetail().hasScanPartition()) return false;
        var partition = split.getFileDetail().getScanPartition();
        if (!partition.hasExactReadReceipts() || partition.getExactReadReceipts().getClosureProfileValue() != 2) {
            return false;
        }
        var exact = NativeLanceExtentPartitionCodec.requireSelected(partition);
        var source = exact.snapshot();
        var expected = java.util.HexFormat.of().formatHex(
                partition.getExactReadReceipts().getExtentRoleSha256().toByteArray());
        try {
            var selected = extentWorker(source, Optional.of(desired), Optional.of(expected)).worker();
            if (!source.datasetUri().startsWith("oss://")) return true;
            return ossSelectedRead != null && ossSelectedRead.get().filter(role -> role.supports(source,
                    catalogBinding(), selected.workerExecutionIdentity(), selected.capabilityInventory())).isPresent();
        } catch (NativeDatasetWorkerUnavailableException unavailable) {
            return false;
        }
    }

    /** Typed ordinary scalar scans keep their original Query pin through physical task drain. */
    private <T> T withExtentScalarHold(ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot,
            java.util.function.Function<ExtentReadActivity, T> work) {
        return withExtentScalarHold(session, key, snapshot, Optional.empty(), work);
    }

    private <T> T withExtentScalarHold(ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot,
            Optional<RetainedReadWorker> desired, java.util.function.Function<ExtentReadActivity, T> work) {
        var scope = extentReadScope(session, key, snapshot, extentIdentity(snapshot));
        var query = session.getQueryAuthority().orElseThrow();
        try (var operation = query.enterOperation()) {
            var declared = extentAuthority().retainedExtentTrainingDeclaration(scope, snapshot.version(),
                    extentIdentity(snapshot)).orElseThrow();
            requireSameExtentSnapshot(snapshot, declared);
            var worker = extentWorker(snapshot, desired, Optional.empty());
            var held = dependencies.indexReads().acquireExtent(query, key, snapshot, sourceCatalog,
                    pin -> extentAuthority().pinOriginalExtent(scope, SourceRetentionIdentity.from(snapshot))).proof();
            requireSameExtentSnapshot(snapshot, held);
            var activity = new ExtentReadActivity(session, scope, held, worker);
            try {
                return work.apply(activity);
            } catch (RuntimeException | LinkageError failure) {
                if (activity.pendingRpc) {
                    try {
                        dependencies.indexReads().markExtentUnconfirmed(query, key, snapshot);
                    } catch (RuntimeException marker) {
                        failure.addSuppressed(marker);
                    }
                }
                throw failure;
            }
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.NativeDatasetScanPage scanOriginalExtentPartitions(
            ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot, OptionalLong after,
            int pageSize, SplitPlanningBudget budget) {
        budget.check(0);
        int reserved = budget.encodedMetadata().reserve(8 * 1024 * 1024);
        if (reserved != 8 * 1024 * 1024) {
            budget.encodedMetadata().refund(reserved);
            throw new IllegalArgumentException("Original typed manifest exceeds remaining metadata grant");
        }
        return withExtentScalarHold(session, key, snapshot, activity -> {
            var observation = activity.manifestObservation(
                    OptionalLong.empty(), after, pageSize, 0, scanDeadline(budget));
            var scan = observation.manifest().getScan();
            var partitions = scan.getPartitionsList().stream().map(p ->
                    new org.pangrova.connector.api.metadata.NativeDatasetScanPage.Partition(
                            p.getPartitionId(), p.getPhysicalRows(), p.hasVisibleRows()
                                    ? OptionalLong.of(p.getVisibleRows()) : OptionalLong.empty())).toList();
            budget.check(partitions.size());
            activity.current();
            var page = new org.pangrova.connector.api.metadata.NativeDatasetScanPage(scan.getVersion(),
                    scan.getManifestSha256().getDigest().toByteArray(),
                    scan.getPhysicalSchemaSha256().getDigest().toByteArray(), catalogBinding().toByteArray(),
                    scan.getTotalPartitions(), partitions,
                    scan.getHasMore() ? OptionalLong.of(scan.getNextPartitionId()) : OptionalLong.empty());
            // Only the exact validated joined response can return unused read credit.
            budget.encodedMetadata().refund(Math.toIntExact(reserved - observation.consumedBytes()));
            return page;
        });
    }

    @Override
    public DataSplit planReadSplit(ConnectorSession session, DataSplit split,
            NativeDatasetReadPlanCodec.PhysicalProjection finalProjection, ReadPlanningLimits limits) {
        if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()
                || split.getFileDetail().getScanPartition().getAcceptedSnapshot().getClosureProfileValue() != 2) {
            return NativeDatasetReadReceiptPort.super.planReadSplit(session, split, finalProjection, limits);
        }
        limits.requireCurrent();
        org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split);
        var projection = finalProjection.requireSplit(split);
        var partition = split.getFileDetail().getScanPartition();
        var accepted = org.pangrova.protocol.source.SourceSnapshotCodec.decodeExtent(
                partition.getAcceptedSnapshot(), split.getCatalog());
        var table = split.getSourceId().split("\\.", 3);
        if (table.length != 3 || !table[0].equals(catalog.name()) || !split.getCatalog().equals(catalogBinding())) {
            throw new SecurityException("Original typed scalar split differs from its actual source");
        }
        var key = new SourceTableKey(accepted.tenant(),
                new org.pangrova.connector.api.metadata.table.SchemaTableName(table[1], table[2]));
        var selected = withExtentScalarHold(session, key, accepted,
                activity -> planExtentPartitionReadReceipts(activity, partition, projection, limits));
        if (!selected.getExactReadReceipts().getPhysicalProjectionList().equals(projection)
                || !selected.toBuilder().clearExactReadReceipts().build().equals(partition)) {
            throw new IllegalArgumentException("Original typed selected receipts changed the physical split");
        }
        return split.toBuilder().setFileDetail(split.getFileDetail().toBuilder().setScanPartition(selected)).build();
    }

    private ScanPartitionDetail planExtentPartitionReadReceipts(ExtentReadActivity activity,
            ScanPartitionDetail partition, List<String> projection, ReadPlanningLimits limits) {
        var role = ByteString.copyFrom(java.util.HexFormat.of().parseHex(
                activity.selected.role().acceptanceSha256()));
        var original = NativeLanceExtentPartitionCodec.manifestOnly(partition, activity.held, role);
        long deadline = Math.min(limits.deadlineEpochMs(), activity.owner.deadline());
        var bounded = new ReadPlanningLimits(deadline, limits.metadataBytes());
        bounded.requireCurrent();
        var builder = DatasetPlanPartitionReadRequest.newBuilder().setCatalog(catalogBinding())
                .setSecurity(activity.owner.security()).setManifestPartition(original)
                .addAllPhysicalProjection(projection)
                .setDeadlineEpochMs(deadline).setMetadataBudgetBytes(bounded.metadataBytes());
        var worker = activity.current();
        boolean oss = activity.snapshot.datasetUri().startsWith("oss://");
        var selectedReadRole = oss ? Objects.requireNonNull(ossSelectedRead,
                "Original typed OSS scalar read requires its exact selected provider qualification").get()
                : Optional.<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>empty();
        if (oss) {
            if (selectedReadRole.isEmpty() || !selectedReadRole.orElseThrow().supports(activity.snapshot,
                    catalogBinding(), worker.workerExecutionIdentity(), worker.capabilityInventory())) {
                throw new NativeDatasetWorkerUnavailableException();
            }
            builder.setOriginalOssSelectedOwner(selectedOssOwner(activity.scope.executionId(), activity.owner, worker));
        }
        var request = builder.build();
        if (oss) NativeDatasetReadPlanCodec.requireQualifiedOssSelectedRequest(request);
        else NativeDatasetReadPlanCodec.requireRequest(request);
        activity.pendingRpc = true;
        var response = client.call(workerEndpoint(worker),
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ, request), deadline);
        var required = oss ? NativeDatasetReadPlanCodec.decodeQualifiedOssSelected(request, response)
                : NativeDatasetReadPlanCodec.decode(request, response);
        activity.pendingRpc = false;
        bounded.requireCurrent();
        activity.current();
        var proofs = required.objects().stream().map(r -> activity.proof(r.relativePath())).toList();
        var exact = activity.members(proofs);
        var selected = NativeLanceExtentPartitionCodec.bindSelected(original, required, exact, projection);
        bounded.requireCurrent();
        var stillCurrent = activity.current();
        if (oss && (!ossSelectedRead.get().equals(selectedReadRole)
                || !selectedReadRole.orElseThrow().supports(activity.snapshot, catalogBinding(),
                        stillCurrent.workerExecutionIdentity(), stillCurrent.capabilityInventory()))) {
            throw new NativeDatasetWorkerUnavailableException();
        }
        return selected;
    }

    /** Plan against the original manifest alone; hydrate only the actual SDK-selected members. */
    @Override public ScanPartitionDetail planPartitionReadReceipts(ConnectorSession session,
            ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot, List<String> physicalProjection,
            ReadPlanningLimits limits) {
        limits.requireCurrent();
        if (snapshot.manifestSize() > limits.metadataBytes()) {
            throw new IllegalArgumentException("Accepted manifest exceeds its reserved read planning grant");
        }
        if (snapshot.datasetUri().startsWith("oss://")) {
            if (!physicalProjection.contains(
                    org.pangrova.connector.api.metadata.table.ConnectorTableHandle.STABLE_ROW_ID)) {
                throw new IllegalArgumentException("Original OSS mutation requires its protected stable target scan");
            }
            return withOssMutationRead(session, snapshot, false, (execution, context, worker) ->
                    planOriginalOssSelectedPartition(session, execution, context, worker, partition,
                            snapshot, physicalProjection, limits));
        }
        return planOrdinaryPartition(this, session, partition, snapshot, physicalProjection, limits);
    }

    /** Scoped to one authorized export page. Never register the held members on a catalog handle. */
    public DataSplit planHeldExport(ConnectorSession session, DataSplit split,
            NativeDatasetReadPlanCodec.PhysicalProjection projection, ReadPlanningLimits limits,
            List<ExactReceipt> originals) {
        limits.requireCurrent();
        if (!split.getCatalog().equals(catalogBinding()) || !split.getOpaqueLocation().startsWith("s3://")
                || split.getFileDetail().getFileFormat() != org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE) {
            throw new SecurityException("Export split differs from its original Lance deployment");
        }
        var snapshot = org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                split.getFileDetail().getScanPartition().getAcceptedSnapshot(), split.getCatalog());
        if (!snapshot.datasetUri().startsWith("s3://") || !snapshot.tenant().equals(security(session).getTenantId())) {
            throw new SecurityException("Foreign retained Lance export");
        }
        return new HeldLanceExportRead(this, snapshot, originals).planReadSplit(session, split, projection, limits);
    }

    ScanPartitionDetail planOrdinaryPartition(NativeDatasetReadReceiptPort receipts, ConnectorSession session,
            ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot, List<String> physicalProjection,
            ReadPlanningLimits limits) {
        limits.requireCurrent();
        long deadline = Math.min(deadline(), limits.deadlineEpochMs());
        var bounded = new ReadPlanningLimits(deadline, limits.metadataBytes());
        var manifestOnly = new Requirements(SourceRetentionIdentity.from(snapshot), partition.getPartitionId(),
                partition.getPhysicalRows(), List.of());
        var original = receipts.hydratePartitionReadReceipts(session, partition, snapshot, manifestOnly);
        bounded.requireCurrent();
        var request = DatasetPlanPartitionReadRequest.newBuilder().setCatalog(catalogBinding())
                .setSecurity(security(session)).setManifestPartition(original)
                .addAllPhysicalProjection(physicalProjection).setDeadlineEpochMs(deadline)
                .setMetadataBudgetBytes(bounded.metadataBytes()).build();
        NativeDatasetReadPlanCodec.requireRequest(request);
        var planned = client.call(endpoint(), command(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ, request), deadline);
        var selected = NativeDatasetReadPlanCodec.decode(request, planned);
        bounded.requireCurrent();
        var hydrated = receipts.hydratePartitionReadReceipts(session, partition, snapshot, selected);
        bounded.requireCurrent();
        NativeDatasetReadPlanCodec.requireSameCompleteSeal(original, hydrated);
        return NativeDatasetReadPlanCodec.freezeProjection(hydrated, request.getPhysicalProjectionList());
    }

    /** Private metadata port; no Native task or public reader is issued here. */
    @Override public Hydrated hydrateReadReceipts(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            Requirements requirements) {
        if (!security(session).getTenantId().equals(snapshot.tenant())) {
            throw new SecurityException("Read receipt membership tenant differs");
        }
        // Reuse the exact same catalog deployment codec as scanPartitions.
        org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, catalogBinding());
        var required = requirements.required(snapshot);
        var selected = readReceiptAuthority.orElseThrow(() ->
                new IllegalStateException("Original source receipt authority is not available"))
                .selectAcceptedExactMembers(snapshot, required);
        return new Hydrated(snapshot, requirements, selected);
    }

    /**
     * Plan one historical media cell. The caller identifies the retained partition and cell,
     * not a semantic digest, set of carriers, storage path or credential. The official Native
     * reader derives the V3 identity and dependencies from the original immutable manifest.
     */
    BlobCell openRetainedBlobCell(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot, ScanPartitionDetail partition, int rowOffset, long stableRowId,
            int fieldId) {
        return openRetainedBlobCell(session, key, pin, snapshot, partition, rowOffset, stableRowId, fieldId, "");
    }

    private BlobCell openRetainedBlobCell(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot, ScanPartitionDetail partition, int rowOffset, long stableRowId,
            int fieldId, String originalColumn) {
        return openRetainedBlobCell(session, key, pin, snapshot, partition, rowOffset, stableRowId,
                fieldId, originalColumn, Optional.empty());
    }

    /** Same-version private release owner supplies the actual qualified read process, never a write lease. */
    BlobCell openQualifiedOssBlobCell(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot, ScanPartitionDetail partition, int rowOffset, long stableRowId,
            int fieldId, WorkerInfo qualifiedWorker) {
        return openRetainedBlobCell(session, key, pin, snapshot, partition, rowOffset, stableRowId,
                fieldId, "", Optional.of(currentOriginalReadWorker(qualifiedWorker)));
    }

    private BlobCell openRetainedBlobCell(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot, ScanPartitionDetail partition, int rowOffset, long stableRowId,
            int fieldId, String originalColumn, Optional<WorkerInfo> selectedWorker) {
        boolean oss = snapshot.datasetUri().startsWith("oss://");
        if (oss && selectedWorker.isEmpty()) {
            throw new IllegalArgumentException("Original OSS Blob requires its separate qualified read role");
        }
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var context = retainedReadOwner(session, key, pin, snapshot);
            if (rowOffset < 0 || rowOffset >= partition.getPhysicalRows() || fieldId < 0) {
                throw new IllegalArgumentException("Blob cell differs from its retained partition");
            }
            var exact = readReceiptAuthority.orElseThrow();
            var manifestOnly = new Requirements(SourceRetentionIdentity.from(snapshot), partition.getPartitionId(),
                    partition.getPhysicalRows(), List.of());
            var manifest = hydratePartitionReadReceipts(session, partition, snapshot, manifestOnly);
            var fieldBuilder = DatasetPlanPartitionReadRequest.newBuilder().setCatalog(catalogBinding())
                    .setSecurity(context.security()).setManifestPartition(manifest).setBlobFieldId(fieldId)
                    .setDeadlineEpochMs(context.deadline())
                    .setMetadataBudgetBytes(NativeLanceBlobCodec.MAX_METADATA_BYTES);
            if (oss) {
                fieldBuilder.setOriginalOssBlobOwner(org.pangrova.protocol.v2.LanceOssBlobManifestOwner
                        .newBuilder().setExecutionId(query.queryId()).setExecutionOwner(context.owner())
                        .setControlEpoch(context.epoch()).setTarget(ossBlobTarget(selectedWorker.orElseThrow())));
            }
            var planField = fieldBuilder.build();
            if (oss) NativeDatasetReadPlanCodec.requireQualifiedOssBlobRequest(planField);
            else NativeDatasetReadPlanCodec.requireRequest(planField);
            var target = selectedWorker.map(worker -> workerEndpoint(currentOriginalReadWorker(worker)))
                    .orElseGet(this::endpoint);
            var fieldResponse = client.call(target, command(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ, planField),
                    context.deadline());
            var field = oss ? NativeDatasetReadPlanCodec.decodeQualifiedOssBlobField(planField, fieldResponse)
                    : NativeDatasetReadPlanCodec.decodeBlobField(planField, fieldResponse);
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            var selection = oss ? NativeLanceBlobCodec.bindQualifiedOssBlob(
                    snapshot, catalogBinding(), field, rowOffset, stableRowId, exact)
                    : NativeLanceBlobCodec.bind(snapshot, catalogBinding(), field, rowOffset, stableRowId, exact);
            if (!originalColumn.isEmpty()) selection = selection.toBuilder().setFieldName(originalColumn).build();
            var builder = LanceBlobPlanRequest.newBuilder().setCatalog(catalogBinding())
                    .setSecurity(context.security()).setExecutionId(query.queryId())
                        .setExecutionOwner(context.owner())
                    .setControlEpoch(context.epoch()).setDeadlineEpochMs(context.deadline()).setSelection(selection);
            if (oss) builder.setOriginalOssBlobTarget(ossBlobTarget(selectedWorker.orElseThrow()));
            var request = builder.build();
            if (oss) NativeLanceBlobCodec.requireQualifiedOssRequest(request);
            else NativeLanceBlobCodec.requireRequest(request);
            // Keep exactly the originally enrolled process throughout manifest and descriptor reads.
            selectedWorker.ifPresent(this::currentOriginalReadWorker);
            var response = client.call(selectedWorker.map(worker -> workerEndpoint(currentOriginalReadWorker(worker)))
                            .orElseGet(this::endpoint),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN, request), context.deadline());
            var plan = response.getPayload().unpack(LanceBlobPlanResult.class);
            NativeLanceBlobCodec.requirePlan(selection, plan);
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            // Hydration independently reselects the same durable immutable payload. The
            // descriptor is not a license to fetch the latest object at that path.
            if (!plan.getIsNull()) NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan, exact);
            selectedWorker.ifPresent(this::currentOriginalReadWorker);
            return new BlobCell(key, pin, snapshot, selection, plan, context.security(), query.queryId(),
                    selectedWorker);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Native Blob plan response is unconfirmed", malformed);
        }
    }

    WorkerInfo currentOriginalOssBlobReadWorker() {
        var release = Objects.requireNonNull(originalOssBlobReader.get()).orElseThrow();
        var current = currentOriginalReadWorker(release.worker());
        release.qualification().requireInventory(current.capabilityInventory());
        return current;
    }

    private WorkerInfo currentOriginalReadWorker(WorkerInfo original) {
        if (original.workerExecutionIdentity() == null) {
            throw new NativeDatasetWorkerUnavailableException();
        }
        return dependencies.workers().get().stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE
                        && worker.workerId().equals(original.workerId())
                        && worker.workerExecutionIdentity() != null
                        && worker.workerExecutionIdentity().equals(original.workerExecutionIdentity())
                        && worker.capabilityInventory().equals(original.capabilityInventory())
                        && workerEndpoint(worker).equals(workerEndpoint(original)))
                .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private static org.pangrova.protocol.v2.LanceOssBlobReadTarget ossBlobTarget(WorkerInfo worker) {
        return org.pangrova.protocol.v2.LanceOssBlobReadTarget.newBuilder().setWorkerId(worker.workerId())
                .setWorker(worker.workerExecutionIdentity().toProto()).build();
    }

    /** Obtain only one selected media window under the current read query. */
    @Override
    public Optional<BlobPage> readBlobWindow(ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, BlobWindow window,
            Optional<RetainedReadWorker> target) {
        var query = session.getQueryAuthority().orElseThrow();
        if (!pin.equals(SnapshotPinOwner.forBlobRead(query.queryId()))
                || !(sourceCatalog instanceof org.pangrova.protocol.catalog.LanceBlobStageAuthority stages)
                || !snapshot.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Blob window requires its original query and managed S3 publication");
        }
        try (var operation = query.enterOperation()) {
            var owner = retainedReadOwner(session, key, pin, snapshot);
            var worker = target.map(this::resolveRetainedReadWorker);
            var field = stages.retainedBlobField(key, pin, snapshot);
            if (window.rowId() >= field.rows()) {
                throw new RetainedBlobAbsentException();
            }
            var cell = locateBlob(session, key, pin, snapshot, field, window.rowId(), window.column(), worker);
            var result = cell.window(session, window);
            worker.ifPresent(this::currentOriginalReadWorker);
            requireOwner(owner.fencer(), owner.anchor(), query.queryId());
            return result;
        }
    }

    @Override
    public org.pangrova.protocol.v2.RetainedBlobReadDetail planBlobResult(ConnectorSession session,
            SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, BlobWindow window,
            RetainedReadWorker target, ByteString datasetManifest) {
        var query = session.getQueryAuthority().orElseThrow();
        if (!pin.equals(SnapshotPinOwner.forBlobRead(query.queryId()))
                || !(sourceCatalog instanceof org.pangrova.protocol.catalog.LanceBlobStageAuthority stages)
                || !snapshot.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Retained Blob result requires the original S3 snapshot owner");
        }
        try (var operation = query.enterOperation()) {
            var owner = retainedReadOwner(session, key, pin, snapshot);
            var worker = resolveRetainedReadWorker(target);
            var field = stages.retainedBlobField(key, pin, snapshot);
            if (window.rowId() >= field.rows()) throw new RetainedBlobAbsentException();
            var cell = locateBlob(session, key, pin, snapshot, field, window.rowId(), window.column(),
                    Optional.of(worker));
            var read = cell.freezeResult(window, datasetManifest);
            currentOriginalReadWorker(worker);
            requireOwner(owner.fencer(), owner.anchor(), query.queryId());
            return read;
        }
    }


    /** Exact existing original Query/source owner, no inferred public profile. */
    private OriginalInputDefinitionScope extentReadScope(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, TableIdentity identity) {
        var query = session.getQueryAuthority().orElseThrow();
        var security = security(session);
        if (query.isClosed() || !security.getTenantId().equals(key.tenant())
                || !key.tenant().equals(snapshot.tenant())
                || !ConnectorFormat.LANCE.formatName().equals(identity.format())
                || !identity.hasFormatUuid() || !identity.formatTableUuid().equals(snapshot.tableId())
                || !identity.location().equals(snapshot.datasetUri())
                || !Sha256Digests.equalSha256(identity.schemaFingerprint(),
                        java.util.HexFormat.of().formatHex(snapshot.schemaSha256()))
                || !snapshot.deployment().catalog().equals(catalog.name())) {
            throw new SecurityException("Original retained typed Blob differs from its exact Query and source");
        }
        var scope = new OriginalInputDefinitionScope(query.queryId(), key.tenant(),
                new QualifiedTableName(catalog.name(), key.table().schema(), key.table().table()));
        var bound = org.pangrova.connector.api.metadata.ConnectorMetadataScope.require(query).originalInputDefinition();
        if (bound.isPresent() && !bound.orElseThrow().equals(scope)) {
            throw new SecurityException("Original retained typed Blob differs from the admitted table");
        }
        return scope;
    }

    private SourceExactClosureAuthority extentAuthority() {
        if (!(sourceCatalog instanceof SourceExactClosureAuthority authority)) {
            throw new IllegalStateException("Original exact extent owner is unavailable");
        }
        return authority;
    }

    private static TableIdentity extentIdentity(AcceptedSourceSnapshot snapshot) {
        return new TableIdentity(ConnectorFormat.LANCE.formatName(), snapshot.tableId(), snapshot.datasetUri(),
                java.util.HexFormat.of().formatHex(snapshot.schemaSha256()));
    }

    @Override
    public AcceptedSourceClosure.Profile retainedBlobProfile(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, TableIdentity identity, SnapshotPinOwner heldSourceOwner) {
        var scope = extentReadScope(session, key, snapshot, identity);
        try (var operation = session.getQueryAuthority().orElseThrow().enterOperation()) {
            return extentAuthority().retainedBlobProfile(scope, SourceRetentionIdentity.from(snapshot),
                    heldSourceOwner.requireTrainingDataset());
        }
    }

    @Override
    public AcceptedSourceClosure.Profile originalRetainedBlobProfile(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, TableIdentity identity) {
        var scope = extentReadScope(session, key, snapshot, identity);
        try (var operation = session.getQueryAuthority().orElseThrow().enterOperation()) {
            var exact = extentAuthority().retainedExtentTrainingDeclaration(scope, snapshot.version(), identity);
            if (exact.isEmpty()) return AcceptedSourceClosure.Profile.LEGACY;
            requireSameExtentSnapshot(snapshot, exact.orElseThrow());
            return AcceptedSourceClosure.Profile.EXTENT_PACK;
        }
    }

    @Override
    public Optional<BlobPage> readOriginalExtentBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window, TableIdentity identity) {
        var worker = extentWorker(snapshot, Optional.empty(), Optional.empty());
        return withExtentBlobPin(session, key, snapshot, identity, retainedReadWorker(worker.worker()),
                Optional.empty(), activity -> readExtentWindow(activity, window));
    }

    private record ExtentWorker(WorkerInfo worker, LanceBlobExtentQualification role) {}

    private ExtentWorker extentWorker(AcceptedSourceSnapshot snapshot, Optional<RetainedReadWorker> target,
            Optional<String> expectedAcceptance) {
        var role = Objects.requireNonNull(dependencies.blobExtentQualification.get())
                .filter(q -> q.matches(snapshot))
                .filter(q -> expectedAcceptance.isEmpty()
                        || Sha256Digests.equalSha256(q.acceptanceSha256(), expectedAcceptance.orElseThrow()))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        var eligible = role.eligible(dependencies.workers().get().stream()
                .filter(dependencies.blobExtentReady).toList());
        if (snapshot.datasetUri().startsWith("oss://")) {
            var original = currentOriginalOssBlobReadWorker();
            eligible = eligible.stream()
                    .filter(w -> retainedReadWorker(w).equals(retainedReadWorker(original))).toList();
        }
        var worker = eligible.stream()
                .filter(w -> target.isEmpty() || target.orElseThrow().equals(retainedReadWorker(w)))
                .min(java.util.Comparator.comparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        return new ExtentWorker(currentOriginalReadWorker(worker), role);
    }

    @Override
    public void requireCurrentRetainedExtentBlobResult(AcceptedSourceSnapshot snapshot, RetainedReadWorker worker,
            ByteString expectedAcceptanceSha256) {
        if (expectedAcceptanceSha256.size() != 32) {
            throw new IllegalArgumentException("Original typed extent requires an exact signed release");
        }
        extentWorker(snapshot, Optional.of(worker),
                Optional.of(java.util.HexFormat.of().formatHex(expectedAcceptanceSha256.toByteArray())));
    }

    @Override
    public Optional<RetainedReadWorker> retainedExtentDeclarationWorker(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, TableIdentity identity, Optional<RetainedReadWorker> desired) {
        var scope = extentReadScope(session, key, snapshot, identity);
        try (var operation = session.getQueryAuthority().orElseThrow().enterOperation()) {
            var held = extentAuthority().retainedExtentTrainingDeclaration(scope, snapshot.version(), identity)
                    .orElseThrow(() -> new IllegalStateException(
                        "Original typed declaration lost its accepted extent"));
            requireSameExtentSnapshot(snapshot, held);
            return Optional.of(retainedReadWorker(extentWorker(snapshot, desired, Optional.empty()).worker()));
        }
    }

    private void requireSameExtentSnapshot(AcceptedSourceSnapshot snapshot,
            SourceExactClosureAuthority.ExtentReadSnapshot held) {
        if (!org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(snapshot, catalogBinding()).equals(
                org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(
                        held.snapshot().reference(), catalogBinding()))) {
            throw new IllegalStateException(
                "Original retained typed extent differs from its exact accepted publication");
        }
    }

    private RetainedReadOwner extentReadOwner(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            SourceExactClosureAuthority.ExtentReadSnapshot held) {
        requireSameExtentSnapshot(snapshot, held);
        var query = session.getQueryAuthority().orElseThrow();
        var security = security(session);
        if (query.isClosed() || !security.getTenantId().equals(snapshot.tenant())) {
            throw new IllegalStateException("Original typed read lost its current Query owner");
        }
        var fencer = Objects.requireNonNull(dependencies.fencer().get(), "Typed read requires durable ownership");
        var anchor = fencer.currentAnchor(query.queryId());
        requireOwner(fencer, anchor, query.queryId());
        long deadline = Math.min(deadline(), anchor.expiresAt().toEpochMilli());
        long epoch = dependencies.controlEpoch().getAsLong();
        if (epoch <= 0 || deadline <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original typed read execution ownership is no longer current");
        }
        return new RetainedReadOwner(security, ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()).build(),
                fencer, anchor, epoch, deadline);
    }

    private record ExtentManifestObservation(LanceBlobExtentManifestResult manifest, long consumedBytes) {}

    /** Native-joined partial-leaf proofs, selected receipts and parent dependencies. This common
     * implementation carries no catalog or storage authority; the caller supplies the original owner. */
    private abstract static class JoinedExtentReads {
        static final long METADATA_GRANT = 8L * 1024 * 1024;
        static final int MAX_MANIFEST_FRAGMENTS = 100_000;
        static final long TOTAL_PROOF_GRANT = 32L * 1024 * 1024;
        final SourceExactClosureAuthority.ExtentReadSnapshot held;
        final AcceptedSourceSnapshot snapshot;
        long remaining;
        boolean pendingRpc;
        final java.util.Map<String,LanceBlobMemberProof> knownProofs=new java.util.HashMap<>();
        JoinedExtentReads(SourceExactClosureAuthority.ExtentReadSnapshot held,long remaining) {
            this.held=Objects.requireNonNull(held);this.snapshot=held.snapshot().reference();this.remaining=remaining;
        }
        abstract CatalogExecutionBinding catalogBinding();
        abstract SecurityContext security();
        abstract ExecutionOwnerIdentity executionOwner();
        abstract String execution();
        abstract long epoch();
        abstract long expires();
        abstract String releaseSha();
        abstract WorkerInfo current();
        abstract NativeDatasetControlClient transport();
        RuntimeCommand bound(RuntimeCommand original){return original;}
        abstract LanceBlobExtentPackReference resolveAncestor(LanceBlobExtentPriorNeed need);
        abstract SourceExactClosureAuthority.ExtentSelectedMembers members(List<LanceBlobMemberProof> proofs);

        /** Re-open an exact, already selected descriptor, never an ordinal or current-table guess. */
        final LanceBlobPlanResult plan(LanceBlobSelection selection) {
            var builder = LanceBlobPlanRequest.newBuilder().setCatalog(catalogBinding()).setSecurity(security())
                    .setExecutionId(execution()).setExecutionOwner(executionOwner()).setControlEpoch(epoch())
                    .setDeadlineEpochMs(expires()).setSelection(selection);
            boolean oss = snapshot.datasetUri().startsWith("oss://");
            if (oss) builder.setOriginalOssBlobTarget(ossBlobTarget(current()));
            var request = builder.build();
            NativeLanceBlobCodec.requireExtentPlanRequest(request, oss);
            final LanceBlobPlanResult plan;
            try {
                var endpoint = workerEndpoint(current());
                pendingRpc = true;
                plan = transport().call(endpoint, bound(command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN,
                        request)), expires()).getPayload().unpack(LanceBlobPlanResult.class);
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new NativeDatasetControlRpcException("Original typed Blob plan is unconfirmed", malformed);
            }
            NativeLanceBlobCodec.requirePlan(selection, plan);
            pendingRpc = false;
            current();
            return plan;
        }

        final LanceBlobExtentProofRequest.Builder request() {
            var builder = LanceBlobExtentProofRequest.newBuilder().setCatalog(catalogBinding())
                    .setSecurity(security()).setExecutionId(execution()).setExecutionOwner(executionOwner())
                    .setControlEpoch(epoch()).setDeadlineEpochMs(expires())
                    .setExtentRoleSha256(ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(releaseSha())));
            if (snapshot.datasetUri().startsWith("oss://")) builder.setOriginalOssBlobTarget(ossBlobTarget(current()));
            return builder;
        }

        final LanceBlobExtentProofResult call(LanceBlobExtentProofRequest request, long charge) {
            if (request.getDeadlineEpochMs() > expires()
                    || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
                throw new IllegalArgumentException(
                        "Original typed extent proof deadline is outside its live owner grant");
            }
            if (charge <= 0 || charge > remaining) {
                throw new IllegalArgumentException(
                    "Original typed extent proof exceeds its bounded Query metadata grant");
            }
            remaining = Math.subtractExact(remaining, charge);
            boolean oss = snapshot.datasetUri().startsWith("oss://");
            NativeLanceBlobCodec.requireExtentProofRequest(request, oss);
            try {
                var endpoint = workerEndpoint(current());
                pendingRpc = true;
                var response = transport().call(endpoint,
                        bound(command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF, request)),
                        request.getDeadlineEpochMs());
                var result = response.getPayload().unpack(LanceBlobExtentProofResult.class);
                NativeLanceBlobCodec.requireExtentProofResult(request, result, oss);
                pendingRpc = false;
                current();
                return result;
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new NativeDatasetControlRpcException("Original typed extent proof is unconfirmed", malformed);
            }
        }

        final LanceBlobExtentManifestResult manifest(OptionalLong row, OptionalLong after, int pageSize,
                int maxFragments) {
            return manifestObservation(row, after, pageSize, maxFragments, expires()).manifest();
        }

        final ExtentManifestObservation manifestObservation(OptionalLong row, OptionalLong after, int pageSize,
                int maxFragments, long planningDeadline) {
            var plan = LanceBlobExtentManifestPlan.newBuilder()
                    .setManifest(NativeLanceBlobCodec.extentManifestReceipt(held))
                    .setPageSize(pageSize).setHasCursor(after.isPresent()).setMaxFragments(maxFragments);
            row.ifPresent(plan::setStableRowId);
            after.ifPresent(plan::setAfterPartitionId);
            var joined = call(request().setDeadlineEpochMs(Math.min(expires(), planningDeadline)).setCurrent(
                    NativeLanceBlobCodec.extentPackReference(held, catalogBinding(), false))
                    .setManifestPlan(plan).build(), METADATA_GRANT);
            var result = joined.getManifestPlan();
            if (!result.getSemanticSchemaSha256().equals(held.semanticSchemaSha256())) {
                throw new IllegalArgumentException(
                    "Original typed extent semantic manifest differs from independent acceptance");
            }
            return new ExtentManifestObservation(result, NativeLanceBlobCodec.extentManifestConsumedBytes(joined));
        }

        final LanceBlobMemberProof proof(String path) {
            var known = knownProofs.get(path);
            if (known != null) return known;
            var current = NativeLanceBlobCodec.extentPackReference(held, catalogBinding(), true);
            var ancestors = new ArrayList<LanceBlobExtentPackReference>();
            long bytes = current.getRoot().getPackBytes();
            while (ancestors.size() <= 128) {
                var request = request().setCurrent(current).setRelativePath(path).addAllAncestors(ancestors).build();
                var result = call(request, bytes);
                if (result.hasMember()) {
                    knownProofs.put(path, result.getMember());
                    return result.getMember();
                }
                if (result.getAbsent()) {
                    throw new IllegalArgumentException("Official descriptor is absent from the accepted extent");
                }
                var need = result.getPrior();
                var ancestor = resolveAncestor(need);
                if (ancestor.getSnapshot().getVersion() != need.getVersion()
                        || !ByteString.copyFrom(Sha256Digests.sha256().digest(ancestor.getPack().toByteArray()))
                                .equals(need.getReceiptSha256())
                        || ancestors.stream().anyMatch(a -> a.getSnapshot().getVersion() == need.getVersion())) {
                    throw new IllegalStateException(
                        "Original extent ancestor differs from its authenticated prior link");
                }
                bytes = Math.addExact(bytes, ancestor.getRoot().getPackBytes());
                if (bytes > METADATA_GRANT) {
                    throw new IllegalArgumentException("Original extent ancestor grant exhausted");
                }
                ancestors.add(ancestor);
            }
            throw new IllegalArgumentException("Original extent prior path exceeds bound");
        }

        final List<LanceBlobExtentPackReference> successorDependencies() {
            var current = NativeLanceBlobCodec.extentPackReference(held, catalogBinding(), true);
            var ancestors = new ArrayList<LanceBlobExtentPackReference>();
            long bytes = current.getRoot().getPackBytes();
            while (ancestors.size() <= 128) {
                var request = request().setCurrent(current).setSuccessorDependencies(true)
                        .addAllAncestors(ancestors).build();
                var result = call(request, bytes);
                if (result.getDependenciesComplete()) return List.copyOf(ancestors);
                var need = result.getPrior();
                var ancestor = resolveAncestor(need);
                if (ancestor.getSnapshot().getVersion() != need.getVersion()
                        || !ByteString.copyFrom(Sha256Digests.sha256().digest(ancestor.getPack().toByteArray()))
                                .equals(need.getReceiptSha256())
                        || ancestors.stream().anyMatch(a -> a.getSnapshot().getVersion() == need.getVersion())) {
                    throw new IllegalStateException(
                        "Original extent dependency differs from its authenticated prior link");
                }
                bytes = Math.addExact(bytes, ancestor.getRoot().getPackBytes());
                if (bytes > METADATA_GRANT) {
                    throw new IllegalArgumentException("Original extent ancestor grant exhausted");
                }
                ancestors.add(ancestor);
            }
            throw new IllegalArgumentException("Original extent dependency path exceeds bound");
        }

        final ExtentCell cell(BlobWindow window) {
            return cell(window, false);
        }

        final ExtentCell cell(BlobWindow window, boolean requirePayload) {
            if (window.rowId() >= held.closure().extentPack().root().getRows()) throw new RetainedBlobAbsentException();
            var manifest = manifest(OptionalLong.of(window.rowId()), OptionalLong.empty(), 1, MAX_MANIFEST_FRAGMENTS);
            if (!manifest.getBlobFieldName().equals(window.column())) {
                throw new IllegalArgumentException("Original Blob column differs from immutable accepted field");
            }
            var partition = manifest.getScan().getPartitions(0);
            var location = manifest.getScan().getOriginalOssBlobLocation();
            var proofs = manifest.getDescriptorObjectsList().stream()
                    .map(object -> proof(object.getRelativePath())).toList();
            var exact = members(proofs);
            for (int i = 0; i < manifest.getDescriptorObjectsCount(); i++) {
                var required = manifest.getDescriptorObjects(i);
                var receipt = exact.receipts().get(i);
                if (!required.getRelativePath().equals(receipt.getRelativePath()) || (required.hasExpectedSizeBytes()
                        && required.getExpectedSizeBytes() != receipt.getRevision().getSizeBytes())) {
                    throw new IllegalArgumentException(
                        "Original typed descriptor differs from official manifest requirements");
                }
            }
            var selection = NativeLanceBlobCodec.bindExtent(held, catalogBinding(), partition.getPartitionId(),
                    location.getPhysicalOffset(), window.rowId(), window.column(), exact, METADATA_GRANT,
                    16L * 1024 * 1024, 128L * 1024 * 1024, ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(releaseSha())));
            var plan = plan(selection);
            if (plan.getIsNull() || (!requirePayload && (!window.fits(plan.getBlobDescriptor().getLength())
                    || (window.length() == 0 && window.offset() < plan.getBlobDescriptor().getLength())))) {
                return new ExtentCell(selection, plan, null, null);
            }
            var path = plan.getBlobDescriptor().getRelativePath();
            var payloadProof = proofs.stream().filter(p -> p.getRelativePath().equals(path)).findFirst()
                    .orElseGet(() -> proof(path));
            var payload = members(List.of(payloadProof)).receipts().get(0);
            NativeLanceBlobCodec.requireExtentPayload(
                    snapshot, selection, plan.getBlobDescriptor(), payload, payloadProof);
            return new ExtentCell(selection, plan, payload, payloadProof);
        }

        final LanceBlobReadResult read(ExtentCell cell, long offset, int length) {
            var builder = LanceBlobReadRequest.newBuilder().setCatalog(catalogBinding()).setSecurity(security())
                    .setExecutionId(execution()).setExecutionOwner(executionOwner()).setControlEpoch(epoch())
                    .setDeadlineEpochMs(expires()).setSelection(cell.selection()).setOriginalPlan(cell.plan())
                    .setPayload(Objects.requireNonNull(cell.payload()))
                    .setPayloadMemberProof(Objects.requireNonNull(cell.proof()))
                    .setRangeOffset(offset).setRangeLength(length);
            boolean oss = snapshot.datasetUri().startsWith("oss://");
            if (oss) builder.setOriginalOssBlobTarget(ossBlobTarget(current()));
            var request = builder.build();
            NativeLanceBlobCodec.requireExtentReadRequest(request, oss);
            try {
                var endpoint = workerEndpoint(current());
                pendingRpc = true;
                var result = transport().call(endpoint, bound(command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ,
                        request)), expires()).getPayload().unpack(LanceBlobReadResult.class);
                NativeLanceBlobCodec.requireExtentResult(request, result, oss);
                pendingRpc = false;
                current();
                return result;
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new NativeDatasetControlRpcException("Original typed Blob range is unconfirmed", malformed);
            }
        }
    }

    private final class ExtentReadActivity extends JoinedExtentReads {
        private final OriginalInputDefinitionScope scope;
        private final ExtentWorker selected;
        private final RetainedReadOwner owner;
        private final Optional<ExtentAppendOwner> appendOwner;
        private final boolean originalMedia;

        private ExtentReadActivity(ConnectorSession session, OriginalInputDefinitionScope scope,
                SourceExactClosureAuthority.ExtentReadSnapshot held, ExtentWorker selected) {
            this(session, scope, held, selected, Optional.empty(), false);
        }

        private ExtentReadActivity(ConnectorSession session, OriginalInputDefinitionScope scope,
                SourceExactClosureAuthority.ExtentReadSnapshot held, ExtentWorker selected,
                Optional<ExtentAppendOwner> appendOwner) {
            this(session, scope, held, selected, appendOwner, false);
        }

        private ExtentReadActivity(ConnectorSession session, OriginalInputDefinitionScope scope,
                SourceExactClosureAuthority.ExtentReadSnapshot held, ExtentWorker selected,
                Optional<ExtentAppendOwner> appendOwner, boolean originalMedia) {
            super(held,appendOwner.isPresent()?8L*1024*1024*1024:TOTAL_PROOF_GRANT);
            if (originalMedia && appendOwner.isPresent()) {
                throw new IllegalArgumentException("Original extent media hold cannot be a write-reservation witness");
            }
            this.appendOwner = appendOwner;
            this.originalMedia = originalMedia;
            // The old partial leaf contains at most 255 stable rows. This
            // separate bounded write proof allowance is cumulative across
            // joined metadata operations, never a new provider read grant.
            this.scope = scope;
            this.selected = selected;
            this.owner = extentReadOwner(session, snapshot, held);
        }

        @Override CatalogExecutionBinding catalogBinding(){return WorkerNativeDatasetControl.this.catalogBinding();}
        @Override SecurityContext security(){return owner.security();}
        @Override ExecutionOwnerIdentity executionOwner(){return owner.owner();}
        @Override String execution(){return scope.executionId();}
        @Override long epoch(){return owner.epoch();}
        @Override long expires(){return owner.deadline();}
        @Override String releaseSha(){return selected.role().acceptanceSha256();}
        @Override NativeDatasetControlClient transport(){return client;}
        @Override WorkerInfo current() {
            requireOwner(owner.fencer(), owner.anchor(), scope.executionId());
            return extentWorker(snapshot, Optional.of(retainedReadWorker(selected.worker())),
                    Optional.of(selected.role().acceptanceSha256())).worker();
        }

        @Override LanceBlobExtentPackReference resolveAncestor(LanceBlobExtentPriorNeed need) {
            if (appendOwner.isPresent()) {
                var write = appendOwner.orElseThrow();
                return write.authority().resolveOriginalExtentAppendAncestor(write.reservation(), write.grant(),
                        catalogBinding(), need);
            }
            if (originalMedia) {
                return extentAuthority().resolveOriginalExtentMediaAncestor(scope,
                        SourceRetentionIdentity.from(snapshot), catalogBinding(), need);
            }
            return extentAuthority().resolveOriginalExtentAncestor(scope, SourceRetentionIdentity.from(snapshot),
                    catalogBinding(), need);
        }

        @Override SourceExactClosureAuthority.ExtentSelectedMembers members(List<LanceBlobMemberProof> proofs) {
            final SourceExactClosureAuthority.ExtentSelectedMembers selectedMembers;
            if (appendOwner.isPresent()) {
                var write = appendOwner.orElseThrow();
                selectedMembers = write.authority().selectOriginalExtentAppendMembers(
                        write.reservation(), write.grant(), proofs);
            } else if (originalMedia) {
                selectedMembers = extentAuthority().selectOriginalExtentMedia(
                        scope, SourceRetentionIdentity.from(snapshot), proofs);
            } else {
                selectedMembers = extentAuthority().selectOriginalExtent(
                        scope, SourceRetentionIdentity.from(snapshot), proofs);
            }
            requireSameExtentSnapshot(snapshot, selectedMembers.held());
            if (!selectedMembers.held().closure().equals(held.closure())
                    || !selectedMembers.held().semanticSchemaSha256().equals(held.semanticSchemaSha256())) {
                throw new IllegalStateException("Original typed extent authority changed during selected read");
            }
            current();
            return selectedMembers;
        }


    }

    private record ExtentAppendOwner(org.pangrova.protocol.catalog.LanceBlobStageAuthority authority,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) {}

    private LanceBlobExtentSuccessorWitness originalExtentSuccessorWitness(ConnectorSession session,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant,
            org.pangrova.protocol.catalog.LanceBlobStageAuthority stages, LanceBlobExtentQualification role) {
        var held = stages.originalExtentAppendParent(reservation, grant);
        var snapshot = held.snapshot().reference();
        var scope = extentReadScope(session, reservation.base().key(), snapshot, extentIdentity(snapshot));
        var worker = extentWorker(snapshot, Optional.empty(), Optional.of(role.acceptanceSha256()));
        var activity = new ExtentReadActivity(session, scope, held, worker,
                Optional.of(new ExtentAppendOwner(stages, reservation, grant)));
        return joinedWitness(activity);
    }

    /** Exactly the two original parent selections needed by an elected foreground APPEND. No catalog facade. */
    public interface ElectedExtentReceipts {
        LanceBlobExtentPackReference ancestor(CatalogExecutionBinding catalog,LanceBlobExtentPriorNeed need);
        SourceExactClosureAuthority.ExtentSelectedMembers members(List<LanceBlobMemberProof> proofs);
    }

    /** Use the same manifest, prior-pack and descriptor Native joins as retained extent reads. */
    public static LanceBlobExtentSuccessorWitness originalMetaExtentSuccessor(CatalogDescriptor catalog,
            ConnectorSession session, Dependencies enrollment, NativeDatasetControlClient client,
            Supplier<Optional<OriginalOssBlobReader>> ossReader, SourceExactClosureAuthority.ExtentReadSnapshot held,
            org.pangrova.protocol.v2.LanceBlobStageControlRequest original,ElectedExtentReceipts receipts,Runnable live) {
        var ref=held.snapshot().reference();var expected=CatalogExecutionBindingFactory.from(catalog);
        var owner=session.getQueryAuthority().orElseThrow();
        if (!original.getCatalog().equals(expected) || !original.getSecurity().equals(security(catalog,session))
                || !original.getExecutionId().equals(owner.queryId()) || !original.getDatasetUri().equals(ref.datasetUri())
                || !original.getExactRevisionScopeSha256().equals(ByteString.copyFrom(java.util.HexFormat.of().parseHex(ref.exactRevisionScopeSha256())))
                || original.getExecutionOwner().getFencingToken()<=0) throw new SecurityException("Foreign APPEND proof owner");
        var activity=joinedOriginal(catalog,session,enrollment,client,ossReader,held,original.getExecutionOwner(),original.getControlEpoch(),
                original.getDeadlineEpochMs(),receipts,live,8L*1024*1024*1024,Optional.empty(),Optional.empty());
        try(var operation=owner.enterOperation()) {activity.current();return joinedWitness(activity);}
    }

    /** Only available to a separately authenticated foreground reader owner. Public callers never receive the pins or frames. */
    public static final class OriginalExtentReader {
        private final ConnectorSession session;private final JoinedExtentReads activity;
        private final int purpose;
        private OriginalExtentReader(ConnectorSession session,JoinedExtentReads activity,int purpose) {
            this.session=session;this.activity=activity;this.purpose=purpose;
        }
        /** Existing SQL acceptance alone owns this read; callers cannot choose a physical key, field number or Worker. */
        OriginalJoinedCell logicalCell(BlobWindow window,int expectedFragments) {
            if(purpose!=1 || expectedFragments<1 || expectedFragments>256) throw new SecurityException("Invalid original SQL read");
            try(var op=session.getQueryAuthority().orElseThrow().enterOperation()) {
                activity.current();
                var observed=activity.manifestObservation(OptionalLong.empty(),OptionalLong.empty(),Math.max(2,expectedFragments),
                        0,activity.expires());
                if(observed.consumedBytes()<activity.snapshot.manifestSize() || observed.consumedBytes()>org.pangrova.protocol.catalog.NativeRetainedManifestScan.MAX_METADATA_BYTES)
                    throw new IllegalStateException("Invalid Native original manifest charge");
                var manifest=observed.manifest();
                var scan=manifest.getScan();
                if(scan.getTotalPartitions()!=expectedFragments || scan.getPartitionsCount()!=expectedFragments
                        || scan.getHasMore() || scan.getPartitionsList().stream().anyMatch(p->p.getPhysicalRows()!=1)
                        || window.rowId()>=expectedFragments || !manifest.getBlobFieldName().equals(window.column()))
                    throw new IllegalStateException("Native original fragment cohort differs");
                var cell=activity.cell(window);
                if(cell.selection().getPartitionId()!=scan.getPartitions((int)window.rowId()).getPartitionId()
                        || cell.selection().getStableRowId()!=window.rowId() || cell.selection().getPhysicalOffset()!=0
                        || !cell.plan().getFieldName().equals(window.column()))throw new SecurityException("Original Native row differs");
                activity.current();return new OriginalJoinedCell(session,activity,cell);
            }
        }

        public Optional<BlobPage> window(BlobWindow window) {
            if (purpose!=1 && purpose!=4) throw new SecurityException("Not the original active range owner");
            try(var op=session.getQueryAuthority().orElseThrow().enterOperation()) {
                activity.current();var page=readExtentWindow(activity,window);activity.current();return page;
            }
        }
        public org.pangrova.protocol.v2.RetainedBlobReadDetail datasetFlightPlan(BlobWindow window,ByteString manifest) {
            if (purpose!=3 || manifest.size()!=32) throw new SecurityException("Not the original preparing Dataset Flight owner");
            try(var op=session.getQueryAuthority().orElseThrow().enterOperation()) {
                activity.current();
                return originalHeldPlan(activity,window,manifest);
            }
        }
        public org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput retainedInput(SnapshotPinOwner pin,MediaSelection selection) {
            if (purpose!=2 || !pin.equals(SnapshotPinOwner.forOriginalRetainedMedia(activity.execution())))
                throw new SecurityException("Not the original retained input owner");
            try(var op=session.getQueryAuthority().orElseThrow().enterOperation()) {
                activity.current();
                var input = originalExtentMediaInput(activity, pin, selection);
                // Transfer the claim to the writer only after all range/proof I/O has JOINED. The original
                // Worker performs this final immutable descriptor observation; its durable JOIN is selected by Raft.
                if (!input.getOriginalPlan().equals(activity.plan(input.getSelection()))) {
                    throw new SecurityException("Retained media changed at the original read-to-write handoff");
                }
                return input;
            }
        }
    }

    @FunctionalInterface public interface OriginalReadIssuer{
        ByteString issue(WorkerInfo current,GenesisRole elected,org.pangrova.protocol.catalog.OriginalBlobReadControlCommand actual);
    }
    public static OriginalExtentReader originalMetaExtentReader(CatalogDescriptor catalog,ConnectorSession session,
            Dependencies workers,NativeDatasetControlClient client,Supplier<Optional<OriginalOssBlobReader>> ossReader,
            SourceExactClosureAuthority.ExtentReadSnapshot held,ExecutionOwnerIdentity owner,long epoch,long deadline,
            ElectedExtentReceipts receipts,Runnable currentPin,int purpose,OriginalReadIssuer issuer) {
        if ((purpose!=1 && purpose!=2)||owner.getFencingToken()<=0)throw new SecurityException("Invalid original reader purpose");
        currentPin.run();
        var joined=joinedOriginal(catalog,session,workers,client,ossReader,held,owner,epoch,deadline,receipts,currentPin,
                purpose==1?JoinedExtentReads.TOTAL_PROOF_GRANT:8L*1024*1024*1024,Optional.empty(),Optional.of(issuer));
        joined.current();return new OriginalExtentReader(session,joined,purpose);
    }

    /** Separate retained Dataset read lifetime. Public release must have selected this exact Worker. */
    public static OriginalExtentReader originalDatasetExtentReader(CatalogDescriptor catalog,ConnectorSession session,
            Dependencies workers,NativeDatasetControlClient client,Supplier<Optional<OriginalOssBlobReader>> ossReader,
            SourceExactClosureAuthority.ExtentReadSnapshot held,ExecutionOwnerIdentity owner,long epoch,long deadline,
            ElectedExtentReceipts receipts,Runnable currentDataset, RetainedReadWorker target,boolean preparing,OriginalReadIssuer issuer) {
        if(owner.getFencingToken()<=0 || deadline<=System.currentTimeMillis())throw new SecurityException("Expired Dataset reader");
        var joined=joinedOriginal(catalog,session,workers,client,ossReader,held,owner,epoch,deadline,receipts,
                currentDataset,JoinedExtentReads.TOTAL_PROOF_GRANT,Optional.of(target),Optional.of(issuer));
        joined.current();
        return new OriginalExtentReader(session,joined,preparing?3:4);
    }

    private static JoinedExtentReads joinedOriginal(CatalogDescriptor catalog,ConnectorSession session,Dependencies enrollment,
            NativeDatasetControlClient client,Supplier<Optional<OriginalOssBlobReader>> ossReader,
            SourceExactClosureAuthority.ExtentReadSnapshot held,ExecutionOwnerIdentity ownerIdentity,long ownerEpoch,long deadline,
            ElectedExtentReceipts receipts,Runnable live,long proofBudget,Optional<RetainedReadWorker> selected,Optional<OriginalReadIssuer> issuer) {
        var ref=held.snapshot().reference();var expected=CatalogExecutionBindingFactory.from(catalog);
        var owner=session.getQueryAuthority().orElseThrow();
        var release=metaBlobAppendRole(catalog,session,ref,enrollment);
        boolean oss=ref.datasetUri().startsWith("oss://");
        var originalOss=oss?Objects.requireNonNull(ossReader.get()).orElseThrow():null;
        var worker=release.workers().stream().filter(w->selected.isEmpty() || retainedReadWorker(w).equals(selected.get()))
                .filter(w->!oss || retainedReadWorker(w).equals(retainedReadWorker(originalOss.worker())))
                .min(java.util.Comparator.comparing(WorkerInfo::workerId)).orElseThrow();
        var activity=new JoinedExtentReads(held,proofBudget) {
            @Override RuntimeCommand bound(RuntimeCommand cmd){
                if(issuer.isEmpty())return cmd;
                var proof=issuer.orElseThrow().issue(current(),release,org.pangrova.protocol.catalog.OriginalBlobReadControlCommand.from(cmd));
                if(proof.size()!=32)throw new SecurityException("Missing durable original read ticket");
                return cmd.toBuilder().setOriginalBlobReadControlSha256(proof).build();
            }
            @Override CatalogExecutionBinding catalogBinding(){return expected;}
            @Override SecurityContext security(){return WorkerNativeDatasetControl.security(catalog,session);}
            @Override ExecutionOwnerIdentity executionOwner(){return ownerIdentity;}
            @Override String execution(){return owner.queryId();}
            @Override long epoch(){return ownerEpoch;}
            @Override long expires(){return deadline;}
            @Override NativeDatasetControlClient transport(){return client;}
            @Override String releaseSha(){return release.release().acceptanceSha256();}
            @Override WorkerInfo current() {
                live.run();var now=metaBlobAppendRole(catalog,session,ref,enrollment);
                if (!now.release().acceptanceSha256().equals(releaseSha()) || owner.isClosed()
                        || epoch()!=enrollment.controlEpoch().getAsLong() || System.currentTimeMillis()>=expires())
                    throw new SecurityException("Original APPEND proof no longer current");
                var actual=now.workers().stream().filter(w->w.healthState()==HealthState.ACTIVE
                        && retainedReadWorker(w).equals(retainedReadWorker(worker)) && workerEndpoint(w).equals(workerEndpoint(worker))
                        && w.admittedInventory().equals(worker.admittedInventory())).findFirst().orElseThrow();
                if (oss) {
                    var selected=ossReader.get().orElseThrow();
                    if (!originalOss.qualification().equals(selected.qualification())
                            || !retainedReadWorker(selected.worker()).equals(retainedReadWorker(actual)))
                        throw new SecurityException("Original OSS proof reader no longer current");
                    selected.qualification().requireInventory(actual.capabilityInventory());
                }
                return actual;
            }
            @Override LanceBlobExtentPackReference resolveAncestor(LanceBlobExtentPriorNeed need) {
                current();return receipts.ancestor(expected,need);
            }
            @Override SourceExactClosureAuthority.ExtentSelectedMembers members(List<LanceBlobMemberProof> proofs) {
                current();var selected=receipts.members(proofs);
                if (!selected.held().equals(held) || !selected.proofs().equals(proofs))
                    throw new SecurityException("Foreign original APPEND members");
                return selected;
            }
        };
        return activity;
    }

    private static LanceBlobExtentSuccessorWitness joinedWitness(JoinedExtentReads activity) {
        long rows=activity.held.closure().extentPack().root().getRows();
        var witnesses = new java.util.TreeMap<String, LanceBlobMemberProof>();
        if (rows % 256 != 0) {
            var field = activity.manifest(OptionalLong.empty(), OptionalLong.empty(), 1, 0).getBlobFieldName();
            for (long row = rows - rows % 256; row < rows; row++) {
                var cell = activity.cell(new BlobWindow(field, row, 0, 0), true);
                for (var proof : cell.selection().getMemberProofsList()) witnesses.put(proof.getRelativePath(), proof);
                if (cell.proof() != null) witnesses.put(cell.proof().getRelativePath(), cell.proof());
                if (witnesses.size() > 512) {
                    throw new IllegalArgumentException("Original partial extent tail exceeds member bound");
                }
            }
        }
        var builder = LanceBlobExtentSuccessorWitness.newBuilder();
        var proofs = List.copyOf(witnesses.values());
        for (int start = 0; start < proofs.size(); start += 256) {
            var selected = activity.members(proofs.subList(start, Math.min(start + 256, proofs.size())));
            builder.addAllTailProofs(selected.proofs()).addAllTailReceipts(selected.receipts());
        }
        builder.addAllAncestors(activity.successorDependencies().stream()
                .sorted(java.util.Comparator.comparingLong(
                        (LanceBlobExtentPackReference a) -> a.getSnapshot().getVersion())
                        .reversed()).toList());
        activity.current();
        return builder.build();
    }

    /** One private physical cell behind a checked logical selection. No endpoint or provider material escapes to SQL. */
    static final class OriginalJoinedCell implements QualifiedRangeCell {
        private final ConnectorSession session;private final JoinedExtentReads activity;private final ExtentCell cell;
        private OriginalJoinedCell(ConnectorSession session,JoinedExtentReads activity,ExtentCell cell) {
            this.session=session;this.activity=activity;this.cell=cell;
        }
        public boolean isNull(){return cell.plan().getIsNull();}
        public long size(){if(isNull())throw new IllegalStateException("Null Blob has no size");return cell.plan().getBlobDescriptor().getLength();}
        long partition(){return cell.selection().getPartitionId();}
        int field(){return cell.selection().getFieldId();}
        public java.io.InputStream openStream(ConnectorSession caller,long offset,long length,int window) {
            return open(caller,(checkpoint,done)->RetainedBlobTransfer.open(size(),offset,length,window,
                    (pos,count)->activity.read(cell,pos,count),checkpoint,done));
        }
        public java.nio.channels.SeekableByteChannel openChannel(ConnectorSession caller,long offset,long length,int window) {
            return open(caller,(checkpoint,done)->RetainedBlobTransfer.openChannel(size(),offset,length,window,
                    (pos,count)->activity.read(cell,pos,count),checkpoint,done));
        }
        public long transfer(ConnectorSession caller,long o,long n,int w,java.io.OutputStream sink)throws java.io.IOException {
            try(var stream=openStream(caller,o,n,w)){return stream.transferTo(sink);}
        }
        private <T>T open(ConnectorSession caller,java.util.function.BiFunction<Runnable,Runnable,T> make) {
            if(session!=caller)throw new SecurityException("Original SQL Blob caller changed");
            var owner=session.getQueryAuthority().orElseThrow();var op=owner.enterOperation();
            try{
                Runnable current=()->{if(owner.isClosed() || Thread.currentThread().isInterrupted())throw new IllegalStateException("Original Blob read closed");
                    if(!activity.execution().equals(owner.queryId()))throw new SecurityException("Different original read");activity.current();};
                current.run();return make.apply(current,op::close);
            }catch(RuntimeException|Error e){op.close();throw e;}
        }
    }

    interface QualifiedRangeCell {
        boolean isNull();long size();
        long transfer(ConnectorSession s,long offset,long n,int w,java.io.OutputStream sink)throws java.io.IOException;
        java.io.InputStream openStream(ConnectorSession s,long offset,long n,int w);
        java.nio.channels.SeekableByteChannel openChannel(ConnectorSession s,long offset,long n,int w);
    }

    private record ExtentCell(LanceBlobSelection selection, LanceBlobPlanResult plan,
            LanceReadObjectReceipt payload, LanceBlobMemberProof proof) {}

    private <T> T withExtentBlobPin(ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot,
            TableIdentity identity, RetainedReadWorker target, Optional<SnapshotPinOwner> heldSourceOwner,
            java.util.function.Function<ExtentReadActivity, T> work) {
        var scope = extentReadScope(session, key, snapshot, identity);
        var query = session.getQueryAuthority().orElseThrow();
        try (var operation = query.enterOperation()) {
            if (heldSourceOwner.isPresent()) {
                if (extentAuthority().retainedBlobProfile(scope, SourceRetentionIdentity.from(snapshot),
                        heldSourceOwner.orElseThrow().requireTrainingDataset())
                        != AcceptedSourceClosure.Profile.EXTENT_PACK) {
                    throw new IllegalStateException("Original held Blob is not a typed accepted extent");
                }
            } else {
                var declared = extentAuthority().retainedExtentTrainingDeclaration(scope, snapshot.version(), identity)
                        .orElseThrow(() -> new IllegalStateException(
                            "Original direct Blob is not a typed accepted extent"));
                requireSameExtentSnapshot(snapshot, declared);
            }
            var worker = extentWorker(snapshot, Optional.of(target), Optional.empty());
            var publication = SourceRetentionIdentity.from(snapshot);
            // A retained metadata page may already own this exact query/source pin.
            // Share the original lifetime record so one joined window cannot release
            // another activity's pin and an uncertain RPC remains sticky through drain.
            var held = dependencies.indexReads().acquireExtent(query, key, snapshot, sourceCatalog,
                    pin -> extentAuthority().pinOriginalExtent(scope, publication)).proof();
            ExtentReadActivity activity = null;
            try {
                requireSameExtentSnapshot(snapshot, held);
                activity = new ExtentReadActivity(session, scope, held, worker);
                return work.apply(activity);
            } catch (RuntimeException | LinkageError failure) {
                if (activity != null && activity.pendingRpc) {
                    try {
                        dependencies.indexReads().markExtentUnconfirmed(query, key, snapshot);
                    } catch (RuntimeException marker) {
                        failure.addSuppressed(marker);
                    }
                }
                if (failure instanceof RetainedBlobAbsentException) {
                    throw new IllegalArgumentException(failure.getMessage(), failure);
                }
                throw failure;
            }
        }
    }

    @Override
    public org.pangrova.protocol.v2.RetainedBlobReadDetail planRetainedExtentBlobResult(ConnectorSession session,
            SourceTableKey key, AcceptedSourceSnapshot snapshot, BlobWindow window, TableIdentity identity,
            RetainedReadWorker target, ByteString datasetManifest, SnapshotPinOwner heldSourceOwner) {
        return withExtentBlobPin(session, key, snapshot, identity, target, Optional.of(heldSourceOwner),
                activity -> originalHeldPlan(activity,window,datasetManifest));
    }

    private static org.pangrova.protocol.v2.RetainedBlobReadDetail originalHeldPlan(
            JoinedExtentReads activity,BlobWindow window,ByteString datasetManifest){
            var cell = activity.cell(window);
            var detail = org.pangrova.protocol.v2.RetainedBlobReadDetail.newBuilder()
                    .setPlanNodeId("retained-blob-result").setDatasetManifestSha256(datasetManifest)
                    .setOutputSchema(org.pangrova.protocol.catalog.RetainedBlobReadContract.outputSchema())
                    .setSelection(cell.selection()).setOriginalPlan(cell.plan()).setRangeOffset(window.offset())
                    .setRangeLength(window.length()).setExtentRoleSha256(ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(activity.releaseSha())));
            if (cell.payload() != null) detail.setPayload(cell.payload()).setPayloadMemberProof(cell.proof());
            var result = detail.build();
            org.pangrova.protocol.catalog.RetainedBlobReadContract.requireSelection(result);
            activity.current();
            return result;
    }

    @Override
    public Optional<BlobPage> readRetainedExtentBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window, TableIdentity identity, RetainedReadWorker target,
            SnapshotPinOwner heldSourceOwner) {
        return withExtentBlobPin(session, key, snapshot, identity, target, Optional.of(heldSourceOwner),
                activity -> readExtentWindow(activity, window));
    }

    private static Optional<BlobPage> readExtentWindow(JoinedExtentReads activity, BlobWindow window) {
        var cell = activity.cell(window);
        if (cell.plan().getIsNull()) return Optional.empty();
        return Optional.of(RetainedBlobReads.readPlannedWindow(cell.plan().getBlobDescriptor().getLength(),
                window, (offset, length) -> activity.read(cell, offset, length)));
    }


    @Override
    public Optional<org.pangrova.connector.api.metadata.SourceSnapshot> pinRetainedExtentDatasetSnapshot(
            ConnectorSession session, SourceTableKey key, long version, TableIdentity expected,
            SnapshotPinOwner owner, Optional<SourceRetentionIdentity> declared, Optional<RetainedReadWorker> worker) {
        var query = session.getQueryAuthority().orElseThrow();
        var scope = new OriginalInputDefinitionScope(query.queryId(), key.tenant(),
                new QualifiedTableName(catalog.name(), key.table().schema(), key.table().table()));
        try (var operation = query.enterOperation()) {
            var declaration = extentAuthority().retainedExtentTrainingDeclaration(scope, version, expected);
            if (declaration.isEmpty()) return Optional.empty();
            var observed = declaration.orElseThrow();
            var snapshot = observed.snapshot().reference();
            extentReadScope(session, key, snapshot, expected);
            if (declared.isPresent() && !declared.orElseThrow().equals(SourceRetentionIdentity.from(snapshot))) {
                throw new SecurityException("Original typed Dataset declaration differs from retained publication");
            }
            var selected = extentWorker(snapshot, worker, Optional.empty());
            var pinned = extentAuthority().pinOriginalExtentTraining(scope, SourceRetentionIdentity.from(snapshot),
                    owner.requireTrainingDataset());
            requireSameExtentSnapshot(snapshot, pinned);
            var activity = new ExtentReadActivity(session, scope, pinned, selected);
            var manifest = activity.manifest(OptionalLong.empty(), OptionalLong.empty(), 1, 0);
            if (manifest.getScan().getPartitionsCount() != 1) {
                throw new IllegalStateException("Original nonempty typed extent has no actual manifest partition");
            }
            activity.current();
            return Optional.of(pinned.snapshot());
        }
    }

    private Optional<RetainedPartitionCursor> openExtentPartitionCursor(ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner heldSourceOwner, AcceptedSourceSnapshot snapshot) {
        if (!heldSourceOwner.isTrainingDataset() || !(sourceCatalog instanceof SourceExactClosureAuthority authority)) {
            return Optional.empty();
        }
        var held = authority.retainedExtentTrainingValidation(
                key, SourceRetentionIdentity.from(snapshot), heldSourceOwner);
        if (held.isEmpty()) return Optional.empty();
        var scope = extentReadScope(session, key, snapshot, extentIdentity(snapshot));
        requireSameExtentSnapshot(snapshot, held.orElseThrow());
        var selected = extentWorker(snapshot, Optional.empty(), Optional.empty());
        var target = retainedReadWorker(selected.worker());
        return Optional.of(new RetainedPartitionCursor() {
            @Override public RetainedReadWorker worker() { return target; }

            @Override public org.pangrova.connector.api.metadata.NativeDatasetScanPage page(
                    OptionalLong after, int pageSize, SplitPlanningBudget budget) {
                return extentPartitionPage(session, key, heldSourceOwner, snapshot, authority,
                        held.orElseThrow(), scope, selected, after, pageSize, budget);
            }
        });
    }

    private org.pangrova.connector.api.metadata.NativeDatasetScanPage extentPartitionPage(
            ConnectorSession session, SourceTableKey key, SnapshotPinOwner heldSourceOwner,
            AcceptedSourceSnapshot snapshot, SourceExactClosureAuthority authority,
            SourceExactClosureAuthority.ExtentReadSnapshot held, OriginalInputDefinitionScope scope,
            ExtentWorker selected, OptionalLong after, int pageSize, SplitPlanningBudget budget) {
        try (var operation = session.getQueryAuthority().orElseThrow().enterOperation()) {
            var fresh = authority.retainedExtentTrainingValidation(key, SourceRetentionIdentity.from(snapshot),
                    heldSourceOwner).orElseThrow();
            requireSameExtentSnapshot(snapshot, fresh);
            if (!fresh.closure().equals(held.closure())
                    || !fresh.semanticSchemaSha256().equals(held.semanticSchemaSha256())) {
                throw new IllegalStateException("Original typed held source changed");
            }
            budget.check(0);
            int grant = budget.encodedMetadata().reserve(8 * 1024 * 1024);
            if (grant != 8 * 1024 * 1024) {
                budget.encodedMetadata().refund(grant);
                throw new IllegalArgumentException("Original typed manifest exceeds remaining metadata grant");
            }
            var activity = new ExtentReadActivity(session, scope, fresh, selected);
            var observation = activity.manifestObservation(
                    OptionalLong.empty(), after, pageSize, 0, scanDeadline(budget));
            var scan = observation.manifest().getScan();
            var partitions = scan.getPartitionsList().stream().map(p ->
                    new org.pangrova.connector.api.metadata.NativeDatasetScanPage.Partition(p.getPartitionId(),
                            p.getPhysicalRows(), p.hasVisibleRows() ? OptionalLong.of(p.getVisibleRows())
                                    : OptionalLong.empty())).toList();
            budget.check(partitions.size());
            activity.current();
            var page = new org.pangrova.connector.api.metadata.NativeDatasetScanPage(scan.getVersion(),
                    scan.getManifestSha256().getDigest().toByteArray(),
                    scan.getPhysicalSchemaSha256().getDigest().toByteArray(),
                    catalogBinding().toByteArray(), scan.getTotalPartitions(), partitions,
                    scan.getHasMore() ? OptionalLong.of(scan.getNextPartitionId()) : OptionalLong.empty());
            // Only the exact validated joined response can return unused read credit.
            budget.encodedMetadata().refund(Math.toIntExact(grant - observation.consumedBytes()));
            return page;
        }
    }


    private org.pangrova.connector.api.metadata.OriginalInputDefinitionScope requireOriginalOssSelection(
            ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        var query = session.getQueryAuthority().orElseThrow();
        var scope = org.pangrova.connector.api.metadata.ConnectorMetadataScope.require(query)
                .originalInputDefinition().orElseThrow();
        if (!scope.executionId().equals(query.queryId()) || !scope.tenant().equals(key.tenant())
                || !scope.tenant().equals(snapshot.tenant()) || !scope.table().catalog().equals(catalog.name())
                || !scope.table().schema().equals(key.table().schema())
                || !scope.table().table().equals(key.table().table())
                || !session.getCatalog().filter(scope.table().catalog()::equals).isPresent()
                || !session.getSchema().filter(scope.table().schema()::equals).isPresent()
                || !snapshot.datasetUri().startsWith("oss://")
                || !ConnectorFormat.LANCE.formatName().equals(identity.format())
                || !identity.hasFormatUuid() || !identity.location().equals(snapshot.datasetUri())
                || !identity.formatTableUuid().equals(snapshot.tableId())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(identity.schemaFingerprint(),
                        java.util.HexFormat.of().formatHex(snapshot.schemaSha256()))) {
            throw new IllegalArgumentException("Original OSS media differs from its exact table and read hold");
        }
        return scope;
    }

    @Override
    public Optional<BlobPage> readOriginalBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        return readExactOssBlobWindow(session, key, snapshot, window, identity,
                currentOriginalOssBlobReadWorker());
    }

    @Override
    public Optional<BlobPage> readPublicOssBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity, RetainedReadWorker target) {
        var worker = resolveRetainedReadWorker(target);
        var retained = currentOriginalOssBlobReadWorker();
        if (!worker.workerId().equals(retained.workerId())
                || !worker.workerExecutionIdentity().equals(retained.workerExecutionIdentity())
                || !worker.capabilityInventory().equals(retained.capabilityInventory())) {
            throw new IllegalArgumentException("Public OSS Blob target differs from the enrolled retained Worker");
        }
        return readExactOssBlobWindow(session, key, snapshot, window, identity, worker);
    }

    private Optional<BlobPage> readExactOssBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity, WorkerInfo qualified) {
        var query = session.getQueryAuthority().orElseThrow();
        var scope = requireOriginalOssSelection(session, key, snapshot, identity);
        var authority = (org.pangrova.protocol.catalog.LanceBlobStageAuthority) sourceCatalog;
        var pin = SnapshotPinOwner.forBlobRead(query.queryId());
        var publication = SourceRetentionIdentity.from(snapshot);
        try (var operation = query.enterOperation()) {
            var field = authority.pinOriginalOssBlobWindow(scope, publication);
            return RetainedBlobReads.joinedWindow(() -> {
                if (window.rowId() >= field.rows()) {
                    throw new RetainedBlobAbsentException();
                }
                var owner = retainedReadOwner(session, key, pin, snapshot);
                var budget = SplitPlanningBudget.standard();
                var located = locateOriginalOssBlob(snapshot, window.rowId(), field.rows(), budget,
                        query.queryId(), owner, qualified);
                var descriptor = blobPartition(snapshot, located.page(), located.partition());
                var cell = openRetainedBlobCell(session, key, pin, snapshot, descriptor, located.offset(),
                        window.rowId(), field.id(), window.column(), Optional.of(qualified));
                var result = cell.window(session, window);
                currentOriginalReadWorker(qualified);
                requireOwner(owner.fencer(), owner.anchor(), query.queryId());
                return result;
            }, () -> sourceCatalog.unpinRetainedSnapshot(key, publication, pin));
        }
    }

    @Override
    public org.pangrova.protocol.v2.RetainedBlobReadDetail planRetainedOssBlobResult(
            ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity, RetainedReadWorker target,
            ByteString datasetManifest, SnapshotPinOwner heldSourceOwner) {
        var query = session.getQueryAuthority().orElseThrow();
        var scope = requireOriginalOssSelection(session, key, snapshot, identity);
        var worker = resolveRetainedReadWorker(target);
        var original = currentOriginalOssBlobReadWorker();
        if (datasetManifest.size() != 32 || !worker.workerId().equals(original.workerId())
                || !worker.workerExecutionIdentity().equals(original.workerExecutionIdentity())
                || !worker.capabilityInventory().equals(original.capabilityInventory())
                || !(sourceCatalog instanceof org.pangrova.protocol.catalog.LanceBlobStageAuthority authority)) {
            throw new IllegalArgumentException("Retained OSS Blob must use the same enrolled exact read Worker");
        }
        openRetainedPartitionCursor(session, key, heldSourceOwner.requireTrainingDataset(), snapshot)
                .orElseThrow(() -> new IllegalStateException("Original signed OSS partition read is unavailable"))
                .requireWorker(target);
        var pin = SnapshotPinOwner.forBlobRead(query.queryId());
        var publication = SourceRetentionIdentity.from(snapshot);
        try (var operation = query.enterOperation()) {
            var field = authority.pinOriginalOssBlobWindow(scope, publication);
            return RetainedBlobReads.joinedPinnedActivity(() -> {
                if (window.rowId() >= field.rows()) throw new RetainedBlobAbsentException();
                var owner = retainedReadOwner(session, key, pin, snapshot);
                var located = locateOriginalOssBlob(snapshot, window.rowId(), field.rows(),
                        SplitPlanningBudget.standard(), query.queryId(), owner, worker);
                var descriptor = blobPartition(snapshot, located.page(), located.partition());
                var cell = openRetainedBlobCell(session, key, pin, snapshot, descriptor, located.offset(),
                        window.rowId(), field.id(), window.column(), Optional.of(worker));
                var result = cell.freezeResult(window, datasetManifest);
                currentOriginalReadWorker(worker);
                requireOwner(owner.fencer(), owner.anchor(), query.queryId());
                return result;
            }, () -> sourceCatalog.unpinRetainedSnapshot(key, publication, pin));
        }
    }

    private BlobCell locateBlob(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot, org.pangrova.protocol.catalog.LanceBlobStageAuthority stages,
            long stableRowId, String column) {
        return locateBlob(session, key, pin, snapshot, stages.retainedBlobField(key, pin, snapshot),
                stableRowId, column, Optional.empty());
    }

    private BlobCell locateBlob(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot, LanceBlobStageEvidence.AcceptedField field,
            long stableRowId, String column, Optional<WorkerInfo> worker) {
        var budget = SplitPlanningBudget.standard();
        var located = RetainedBlobPartitionLookup.locate(stableRowId, field.rows(), budget,
                (after, limit) -> scan(session, snapshot, after, limit, budget,
                        worker.map(this::currentOriginalReadWorker), Optional.empty(), false, ByteString.EMPTY).page());
        var descriptor = blobPartition(snapshot, located.page(), located.partition());
        return openRetainedBlobCell(session, key, pin, snapshot, descriptor,
                located.offset(), stableRowId, field.id(), column, worker);
    }

    @Override
    public org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput originalRetainedExtentMedia(
            ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
            MediaSelection requested, TableIdentity identity) {
        var query = session.getQueryAuthority().orElseThrow();
        if (!SnapshotPinOwner.forOriginalRetainedMedia(query.queryId()).equals(pin)) {
            throw new IllegalArgumentException("Original typed retained media requires its actual write hold");
        }
        Objects.requireNonNull(requested, "requested");
        if (snapshot.datasetUri().startsWith("oss://") && requested instanceof BlobSlice) {
            throw new IllegalArgumentException("OSS retained media requires an exact trusted selection");
        }
        var scope = extentReadScope(session, key, snapshot, identity);
        var worker = extentWorker(snapshot, Optional.empty(), Optional.empty());
        var authority = extentAuthority();
        try (var permit = query.enterOperation();
                var attempt = dependencies.beginOriginalMedia(query, key, snapshot.deployment(),
                        SourceRetentionIdentity.from(snapshot), authority)) {
            ExtentReadActivity activity = null;
            boolean pinConfirmed = false;
            try {
                var held = authority.pinOriginalExtentMedia(scope, SourceRetentionIdentity.from(snapshot));
                pinConfirmed = true;
                requireSameExtentSnapshot(snapshot, held);
                activity = new ExtentReadActivity(session, scope, held, worker, Optional.empty(), true);
                var result = originalExtentMediaInput(activity, pin, requested);
                attempt.joined();
                return result;
            } catch (RuntimeException | LinkageError failure) {
                // A failed or unconfirmed original pin or entered RPC cannot authorize release.
                if (pinConfirmed && (activity == null || !activity.pendingRpc)) attempt.joined();
                throw failure;
            }
        }
    }

    private static org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput originalExtentMediaInput(
            JoinedExtentReads activity, SnapshotPinOwner pin, MediaSelection requested) {
        final ExtentCell cell;
        final RetainedMediaCell range;
        boolean external = false;
        if (requested instanceof BlobSlice slice) {
            if (slice.version() != activity.snapshot.version() || activity.snapshot.datasetUri().startsWith("oss://")) {
                throw new IllegalArgumentException("BLOB_SLICE requires the current managed S3 publication");
            }
            cell = activity.cell(new BlobWindow(slice.column(), slice.stableRowId(), 0, 0), true);
            range = slice.resolve(cell.selection(), cell.plan()).orElseThrow(() ->
                    new IllegalArgumentException("Original typed media lacks its exact accepted selected range"));
            external = slice.externalReference();
        } else {
            range = (RetainedMediaCell) requested;
            cell = activity.cell(new BlobWindow(range.column(), range.stableRowId(), 0, 0), true);
            if (cell.selection().getPartitionId() != range.partitionId()
                    || cell.selection().getPhysicalOffset() != range.physicalOffset()
                    || cell.selection().getFieldId() != range.fieldId()) {
                throw new IllegalArgumentException("Original typed retained media differs from exact cell coordinates");
            }
        }
        var plan = cell.plan();
        if (plan.getIsNull() || cell.payload() == null || cell.proof() == null) {
            throw new IllegalArgumentException("Original typed retained media requires a present exact carrier");
        }
        var descriptor = plan.getBlobDescriptor();
        var payload = cell.payload();
        var proof = cell.proof();
        if (!NativeLanceBlobCodec.isRetainedCopySource(cell.selection(), descriptor)
                || !range.column().equals(plan.getFieldName())
                || range.rangeOffset() > descriptor.getLength()
                || range.rangeLength() > descriptor.getLength() - range.rangeOffset()) {
            throw new IllegalArgumentException("Original typed retained media differs from its exact accepted range");
        }
        // Detached MEDIA has a distinct authenticated member; inline DATA is already in the descriptor roster.
        int role = proof.getRole();
        if (role != 3 && role != 4) {
            throw new IllegalArgumentException("Original retained media lacks its authenticated carrier");
        }
        Checksum digest;
        if (activity.snapshot.datasetUri().startsWith("s3://") && range.rangeOffset() == 0
                && descriptor.getObjectOffset() == 0 && range.rangeLength() == descriptor.getLength()
                && payload.getRevision().getSizeBytes() == descriptor.getLength()) {
            digest = payload.getContentSha256();
        } else {
            var sha = Sha256Digests.sha256();
            for (long offset = 0; offset < range.rangeLength();) {
                int length = (int) Math.min(range.rangeLength() - offset, NativeLanceBlobCodec.MAX_RANGE_BYTES);
                var read = activity.read(cell, Math.addExact(range.rangeOffset(), offset), length);
                sha.update(read.getData().asReadOnlyByteBuffer());
                offset = Math.addExact(offset, length);
            }
            digest = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                    .setDigest(ByteString.copyFrom(sha.digest())).build();
        }
        activity.current();
        var input = org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.newBuilder()
                .setSelection(cell.selection()).setOriginalPlan(plan).setPayload(payload)
                .setRangeOffset(range.rangeOffset()).setRangeLength(range.rangeLength()).setRangeSha256(digest)
                .setDestinationColumn(range.column()).setSourceHoldId(pin.id())
                .setExecutionId(activity.execution()).setExternalReference(external);
        if (role == 4) input.setPayloadMemberProof(proof);
        return input.build();
    }

    @Override
    public org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput originalRetainedMedia(ConnectorSession session,
            SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, MediaSelection requested) {
        if (snapshot.datasetUri().startsWith("oss://")) {
            throw new IllegalArgumentException("Original OSS held media requires its independent read owner");
        }
        return resolveOriginalRetainedMedia(session, key, pin, snapshot, requested, Optional.empty());
    }

    @Override
    public org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput originalPinnedOssRetainedMedia(
            ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
            RetainedMediaCell requested, org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        var query = session.getQueryAuthority().orElseThrow();
        if (!SnapshotPinOwner.forOriginalRetainedMedia(query.queryId()).equals(pin)) {
            throw new IllegalArgumentException("Original OSS retained media requires its write hold");
        }
        var scope = requireOriginalOssSelection(session, key, snapshot, identity);
        var qualified = currentOriginalOssBlobReadWorker();
        try (var permit = query.enterOperation()) {
            var authority = (org.pangrova.protocol.catalog.LanceBlobStageAuthority) sourceCatalog;
            var held = authority.pinOriginalOssBlobMedia(scope, SourceRetentionIdentity.from(snapshot));
            if (!org.pangrova.protocol.source.SourceSnapshotCodec.encode(held.reference(), catalogBinding())
                    .equals(org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, catalogBinding()))) {
                throw new IllegalStateException("Original OSS held source differs from its accepted exact parent");
            }
            return resolveOriginalRetainedMedia(session, key, pin, snapshot, requested, Optional.of(qualified));
        }
    }

    private org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput resolveOriginalRetainedMedia(
            ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
            MediaSelection selection, Optional<WorkerInfo> qualified) {
        var query = session.getQueryAuthority().orElseThrow();
        var execution = query.queryId();
        if (!SnapshotPinOwner.forOriginalRetainedMedia(execution).equals(pin)) {
            throw new IllegalArgumentException("Original retained-media selection requires its actual write hold");
        }
        try (var permit = query.enterOperation();
                var attempt = dependencies.beginOriginalMedia(query, key, snapshot.deployment(),
                        SourceRetentionIdentity.from(snapshot), readReceiptAuthority.orElseThrow())) {
            var context = retainedReadOwner(session, key, pin, snapshot);
            if (selection instanceof BlobSlice slice) {
                if (qualified.isPresent() || slice.version() != snapshot.version()
                        || !(sourceCatalog instanceof org.pangrova.protocol.catalog.LanceBlobStageAuthority stages)) {
                    throw new IllegalArgumentException("BLOB_SLICE requires the current managed S3 publication");
                }
                var cell = locateBlob(session, key, pin, snapshot, stages, slice.stableRowId(), slice.column());
                var resolved = slice.resolve(cell.selection, cell.plan);
                if (resolved.isEmpty()) {
                    // All descriptor operations have joined. No write or payload request was issued.
                    attempt.joined();
                    throw new IllegalArgumentException(
                            "BLOB_SLICE requires a retained managed or inline value and exact range");
                }
                var input = cell.originalInput(session, resolved.orElseThrow()).toBuilder()
                        .setExternalReference(slice.externalReference()).build();
                attempt.joined();
                return input;
            }
            var requested = (RetainedMediaCell) selection;
            var after = requested.partitionId() == 0 ? OptionalLong.empty()
                    : OptionalLong.of(requested.partitionId() - 1);
            var budget = SplitPlanningBudget.standard();
            var page = qualified.isPresent()
                    ? scanOriginalOssBlobManifest(snapshot, after, budget, execution, context, qualified.orElseThrow())
                    : scanPartitions(session, snapshot, after, 1, budget);
            if (page.partitions().size() != 1 || page.partitions().get(0).id() != requested.partitionId()) {
                throw new IllegalArgumentException("Original retained-media fragment is absent");
            }
            var partition = page.partitions().get(0);
            var descriptor = blobPartition(snapshot, page, partition);
            var cell = openRetainedBlobCell(session, key, pin, snapshot, descriptor, requested.physicalOffset(),
                    requested.stableRowId(), requested.fieldId(), requested.column(), qualified);
            var input = cell.originalInput(session, requested);
            attempt.joined();
            return input;
        }
    }

    private ScanPartitionDetail blobPartition(AcceptedSourceSnapshot snapshot,
            org.pangrova.connector.api.metadata.NativeDatasetScanPage page,
            org.pangrova.connector.api.metadata.NativeDatasetScanPage.Partition partition) {
        return ScanPartitionDetail.newBuilder().setPartitionId(partition.id())
                .setPhysicalRows(partition.physicalRows())
                .setManifestSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(page.manifestSha256())))
                .setPhysicalSchemaSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(page.schemaFingerprint())))
                .setAcceptedSnapshot(
                        org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, catalogBinding()))
                .build();
    }

    /** Installed only by the trusted release owner of this original Coordinator catalog. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installQualifiedOssSelectedRead(
            Supplier<Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>> qualification) {
        if (ossSelectedRead != null) {
            throw new IllegalStateException("Original OSS Dataset read owner already installed");
        }
        ossSelectedRead = Objects.requireNonNull(qualification);
    }

    /** The ordinary replacement role cannot be installed by a catalog option or a read grant. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installQualifiedOssOverwrite(
            Supplier<Optional<org.pangrova.protocol.catalog.LanceOssOverwriteQualification>> qualification) {
        if (ossOverwrite != null) {
            throw new IllegalStateException("Original OSS overwrite owner already installed");
        }
        ossOverwrite = Objects.requireNonNull(qualification);
    }

    @Override
    public boolean supportsOriginalOrdinaryOssOverwrite(ConnectorSession session, AcceptedSourceSnapshot accepted) {
        if (ossOverwrite == null || !security(session).getTenantId().equals(accepted.tenant())
                || ordinaryStorage.isEmpty() || !(sourceCatalog instanceof LanceOrdinaryFileAuthority)) {
            return false;
        }
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var role = ossOverwrite.get();
            return role.isPresent() && dependencies.workers().get().stream()
                    .anyMatch(worker -> qualifiedOssOverwrite(accepted, role.orElseThrow(), worker))
                    && ossOverwrite.get().equals(role) && !authority.isClosed();
        }
    }

    private boolean qualifiedOssOverwrite(AcceptedSourceSnapshot accepted,
            org.pangrova.protocol.catalog.LanceOssOverwriteQualification role, WorkerInfo worker) {
        return worker.healthState() == HealthState.ACTIVE && role.supports(accepted, catalogBinding(),
                worker.workerId(), worker.workerExecutionIdentity(), worker.capabilityInventory());
    }

    /** A read or overwrite role must never qualify an UPDATE or MERGE. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installQualifiedOssStableMutation(
            Supplier<Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification>> qualification) {
        if (ossMutation != null) throw new IllegalStateException("Original OSS mutation owner already installed");
        ossMutation = Objects.requireNonNull(qualification);
    }

    @org.pangrova.common.api.annotation.Internal
    public synchronized void installOssScalarManifestReader(Supplier<Optional<WorkerInfo>> reader) {
        if (ossScalarManifestReader != null) throw new IllegalStateException("Scalar reader already installed");
        ossScalarManifestReader = Objects.requireNonNull(reader);
    }

    private Optional<WorkerInfo> scalarManifestReader() {
        var reader = ossScalarManifestReader;
        return reader == null ? Optional.empty() : reader.get().map(this::currentOriginalReadWorker);
    }

    @Override
    public Optional<SourceSnapshot> observedOssScalarRead(ConnectorSession session, SourceTableKey key) {
        if (scalarManifestReader().isEmpty() || !security(session).getTenantId().equals(key.tenant())
                || !(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) return Optional.empty();
        var query = session.getQueryAuthority().orElseThrow();
        try (var operation = query.enterOperation()) {
            return original.currentObservedOssBtree(key).filter(source -> !query.isClosed());
        }
    }

    private org.pangrova.connector.api.metadata.NativeDatasetScanPage scanObservedScalarManifest(
            ConnectorSession session, AcceptedSourceSnapshot snapshot, OptionalLong after, int size,
            SplitPlanningBudget budget) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var operation = query.enterOperation()) {
            var worker = scalarManifestReader().orElseThrow(NativeDatasetWorkerUnavailableException::new);
            if (!security(session).getTenantId().equals(snapshot.tenant())
                    || !(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) {
                throw new SecurityException("Original scalar manifest requires its tenant and catalog");
            }
            var key = original.requireCurrentOssMutationTarget(snapshot).table().key();
            var observed = original.currentObservedOssBtree(key).orElseThrow();
            var context = readOwner(query.queryId(), security(session), snapshot, observed);
            var page = scanOriginalOssSelectedManifest(snapshot, after, size, budget, query.queryId(), context, worker);
            if (query.isClosed() || scalarManifestReader().filter(current ->
                    current.workerId().equals(worker.workerId())
                            && current.workerExecutionIdentity().equals(worker.workerExecutionIdentity())).isEmpty()) {
                throw new IllegalStateException("Original scalar reader changed during manifest planning");
            }
            original.requireCurrentOssMutationTarget(snapshot);
            return page;
        }
    }

    @Override
    public Optional<SourceSnapshot> originalOssScalarIndexTarget(ConnectorSession session, SourceTableKey key) {
        if (!security(session).getTenantId().equals(key.tenant())
                || !(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) return Optional.empty();
        var qualified = Objects.requireNonNull(dependencies.scalarIndexQualification.get());
        if (qualified.filter(role -> role.provider() == StorageType.OSS).isEmpty()) return Optional.empty();
        var query = session.getQueryAuthority().orElseThrow();
        try (var operation = query.enterOperation()) {
            var builder = selectScalarIndexWorker(false, Optional.empty());
            selectScalarIndexWorker(true, Optional.of(builder.worker()));
            return original.currentOssMutationTarget(key).filter(source -> !query.isClosed());
        }
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.SourceSnapshot> originalOssStableMutationTarget(
            ConnectorSession session, SourceTableKey key) {
        if (ossMutation == null || ossSelectedRead == null || ossMutation.get().isEmpty()
                || ossSelectedRead.get().isEmpty() || ordinaryStorage.isEmpty()
                || !security(session).getTenantId().equals(key.tenant())
                || !(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) {
            return Optional.empty();
        }
        var query = session.getQueryAuthority().orElseThrow();
        try (var permit = query.enterOperation()) {
            return original.currentOssMutationTarget(key)
                    .filter(source -> !query.isClosed() && mutationReadWorker(source.reference(), true).isPresent());
        }
    }

    // A selected read or an UPDATE grant alone cannot select a deletion producer or observer.
    private List<WorkerInfo> ossDeletionWorkers(AcceptedSourceSnapshot snapshot) {
        if (ossMutation == null || ossSelectedRead == null || rowMutationAuthority.isEmpty()
                || mutationStorage.isEmpty() || readReceiptAuthority.isEmpty()) return List.of();
        var mutations = ossMutation.get();
        var selected = ossSelectedRead.get();
        if (mutations.isEmpty() || selected.isEmpty()) return List.of();
        var binding = catalogBinding();
        return dependencies.workers().get().stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE
                        && worker.workerExecutionIdentity() != null
                        && selected.orElseThrow().supports(snapshot, binding, worker.workerExecutionIdentity(),
                                worker.capabilityInventory())
                        && mutations.orElseThrow().supportsDeletion(snapshot, binding, worker.workerId(),
                                worker.workerExecutionIdentity(), worker.capabilityInventory()))
                .sorted(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .toList();
    }

    private WorkerInfo ossDeletionProducer(AcceptedSourceSnapshot snapshot) {
        var workers = ossDeletionWorkers(snapshot);
        var producer = workers.stream().findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
        selectIndependentObserverWorker(workers, workerEndpoint(producer));
        return producer;
    }

    private void requireOssDeletionSource(AcceptedSourceSnapshot snapshot) {
        if (!(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) {
            throw new IllegalStateException("OSS deletion requires its original catalog authority");
        }
        original.requireCurrentOssMutationTarget(snapshot);
    }

    private Optional<WorkerInfo> mutationReadWorker(AcceptedSourceSnapshot snapshot, boolean metadataOnly) {
        if (ossMutation == null || ossSelectedRead == null) return Optional.empty();
        var write = ossMutation.get();
        var read = ossSelectedRead.get();
        if (write.isEmpty() || read.isEmpty()) return Optional.empty();
        var binding = catalogBinding();
        return dependencies.workers().get().stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE
                        && read.orElseThrow().supports(snapshot, binding, worker.workerExecutionIdentity(),
                                worker.capabilityInventory())
                        && (write.orElseThrow().supportsTarget(snapshot, binding, worker.workerId(),
                                worker.workerExecutionIdentity(), worker.capabilityInventory())
                            || (metadataOnly && write.orElseThrow().supportsDeletion(snapshot, binding,
                                    worker.workerId(), worker.workerExecutionIdentity(),
                                    worker.capabilityInventory()))))
                .min(Comparator.comparing(WorkerInfo::workerId));
    }

    @FunctionalInterface
    private interface OssMutationRead<T> {
        T apply(String execution, RetainedReadOwner context, WorkerInfo worker);
    }

    private <T> T withOssMutationRead(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            boolean metadataOnly, OssMutationRead<T> operation) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var permit = query.enterOperation()) {
            if (!security(session).getTenantId().equals(snapshot.tenant())
                    || !(sourceCatalog instanceof LanceOrdinaryFileAuthority original)) {
                throw new SecurityException("Original OSS mutation requires its tenant and current catalog");
            }
            var worker = mutationReadWorker(snapshot, metadataOnly)
                    .orElseThrow(NativeDatasetWorkerUnavailableException::new);
            var current = original.requireCurrentOssMutationTarget(snapshot);
            var context = readOwner(query.queryId(), security(session), snapshot, current);
            var result = operation.apply(query.queryId(), context, worker);
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            currentOriginalReadWorker(worker);
            if (query.isClosed() || mutationReadWorker(snapshot, metadataOnly).filter(candidate ->
                    candidate.workerExecutionIdentity().equals(worker.workerExecutionIdentity())).isEmpty()) {
                throw new IllegalStateException("Original OSS mutation reader changed during planning");
            }
            original.requireCurrentOssMutationTarget(snapshot);
            return result;
        }
    }

    @Override
    public boolean supportsOriginalOssStableMutation(ConnectorSession session, AcceptedSourceSnapshot accepted,
            org.pangrova.connector.api.enums.NativeWriteOperation operation) {
        if (ossMutation == null || !operation.updatesStableRows() || !accepted.datasetUri().startsWith("oss://")
                || !security(session).getTenantId().equals(accepted.tenant()) || ordinaryStorage.isEmpty()
                || !(sourceCatalog instanceof LanceOrdinaryFileAuthority)) {
            return false;
        }
        var authority = session.getQueryAuthority().orElseThrow();
        try (var lease = authority.enterOperation()) {
            var role = ossMutation.get();
            return role.isPresent() && mutationReadWorker(accepted, false).isPresent()
                    && dependencies.workers().get().stream().anyMatch(worker ->
                    worker.healthState() == HealthState.ACTIVE && role.orElseThrow().supports(accepted,
                            catalogBinding(), LanceWriteOperationCodec.encode(operation), worker.workerId(),
                            worker.workerExecutionIdentity(), worker.capabilityInventory()))
                    && ossMutation.get().equals(role) && !authority.isClosed();
        }
    }

    private boolean canIssueOrdinaryPreparation(LanceWriteBinding binding, SourcePublicationReservation reservation,
            WorkerInfo worker) {
        if (!reservation.base().datasetUri().startsWith("oss://")) return true;
        if (org.pangrova.protocol.catalog.LanceOrdinaryPublication.updatesStableRows(binding.getOperation())) {
            LanceOrdinaryFilePlan.requireStableMutationParent(binding);
            return ossMutation != null && ossMutation.get().flatMap(role -> reservation.baseSnapshot()
                    .filter(base -> role.supports(base, catalogBinding(), binding.getOperation(), worker.workerId(),
                            worker.workerExecutionIdentity(), worker.capabilityInventory()))).isPresent();
        }
        if (binding.getOperation()
                != org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE) return true;
        return ossOverwrite != null && ossOverwrite.get().flatMap(role -> reservation.baseSnapshot()
                .filter(base -> qualifiedOssOverwrite(base, role, worker))).isPresent();
    }

    @Override
    public Optional<RetainedReadWorker> retainedPartitionDeclarationWorker(
            ConnectorSession session, AcceptedSourceSnapshot snapshot) {
        var role = ossSelectedRead;
        if (role == null || !snapshot.datasetUri().startsWith("oss://")
                || !security(session).getTenantId().equals(snapshot.tenant())) {
            return Optional.empty();
        }
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var admitted = role.get();
            var worker = admitted.flatMap(proof -> eligibleOriginalOssSelectedWorker(snapshot, proof));
            return role.get().equals(admitted) && !authority.isClosed()
                    ? worker.map(WorkerNativeDatasetControl::retainedReadWorker) : Optional.empty();
        }
    }

    private Optional<WorkerInfo> eligibleOriginalOssSelectedWorker(AcceptedSourceSnapshot snapshot,
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification qualified) {
        var binding = catalogBinding();
        return dependencies.workers().get().stream()
                .filter(candidate -> candidate.healthState() == HealthState.ACTIVE
                        && qualified.supports(snapshot, binding, candidate.workerExecutionIdentity(),
                                candidate.capabilityInventory()))
                .min(java.util.Comparator.comparing(WorkerInfo::workerId));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedPartitionCursor>
            openRetainedPartitionCursor(ConnectorSession session, SourceTableKey table, SnapshotPinOwner owner,
                    AcceptedSourceSnapshot snapshot) {
        var extent = openExtentPartitionCursor(session, table, owner, snapshot);
        if (extent.isPresent()) return extent;
        var role = ossSelectedRead;
        if (role == null || !owner.isTrainingDataset() || !snapshot.datasetUri().startsWith("oss://")) {
            return Optional.empty();
        }
        var qualified = role.get().orElse(null);
        if (qualified == null) return Optional.empty();
        var query = session.getQueryAuthority().orElseThrow();
        try (var operation = query.enterOperation()) {
            selectedOssReadOwner(session, table, owner, snapshot);
            var worker = eligibleOriginalOssSelectedWorker(snapshot, qualified)
                    .orElseThrow(NativeDatasetWorkerUnavailableException::new);
            var selectedWorker = worker;
            var target = retainedReadWorker(selectedWorker);
            return Optional.of(new RetainedPartitionCursor() {
                @Override public RetainedReadWorker worker() { return target; }

                @Override public org.pangrova.connector.api.metadata.NativeDatasetScanPage page(
                        OptionalLong after, int pageSize, SplitPlanningBudget budget) {
                    return withCurrentOssSelectedRole(role, qualified, () -> scanQualifiedOssSelectedPartitions(
                            session, table, owner, snapshot, after, pageSize, budget, qualified, selectedWorker));
                }
            });
        }
    }

    /** A page from an in-flight scan cannot outlive the exact installed release that admitted it. */
    static <T> T withCurrentOssSelectedRole(
            Supplier<Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>> installed,
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification admitted, Supplier<T> scan) {
        requireCurrentOssSelectedRole(installed, admitted);
        T page = scan.get();
        requireCurrentOssSelectedRole(installed, admitted);
        return page;
    }

    private static void requireCurrentOssSelectedRole(
            Supplier<Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>> installed,
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification admitted) {
        if (installed.get().filter(admitted::equals).isEmpty()) {
            throw new IllegalStateException("Original OSS Dataset role is no longer active");
        }
    }

    private static RetainedReadWorker retainedReadWorker(WorkerInfo worker) {
        var id = worker.workerExecutionIdentity();
        return new RetainedReadWorker(worker.workerId(), id.admissionDomainId(), id.incarnationId(),
                Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
    }

    private WorkerInfo resolveRetainedReadWorker(RetainedReadWorker target) {
        return dependencies.workers().get().stream()
                .filter(candidate -> candidate.healthState() == HealthState.ACTIVE
                        && candidate.workerExecutionIdentity() != null && candidate.capabilityInventory() != null
                        && retainedReadWorker(candidate).equals(target))
                .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    @Override
    public DataSplit planHeldOssReadSplit(ConnectorSession session, SourceTableKey key, SnapshotPinOwner owner,
            DataSplit split, NativeDatasetReadPlanCodec.PhysicalProjection finalProjection, ReadPlanningLimits limits,
            RetainedReadWorker target) {
        limits.requireCurrent();
        if (split.getFileDetail().getScanPartition().getAcceptedSnapshot().getClosureProfileValue() == 2) {
            throw new UnsupportedOperationException(
                    "Typed extent Dataset scalar and tensor pages require separate qualification");
        }
        var role = Objects.requireNonNull(ossSelectedRead, "Original OSS Dataset role is unavailable");
        var qualification = role.get().orElseThrow();
        var worker = resolveRetainedReadWorker(target);
        var projection = finalProjection.requireSplit(split);
        org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split);
        var partition = split.getFileDetail().getScanPartition();
        var source = org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                partition.getAcceptedSnapshot(), split.getCatalog());
        var selected = planQualifiedOssSelectedPartition(
                session, key, owner, partition, source, projection, limits, qualification, worker);
        if (role.get().filter(qualification::equals).isEmpty()
                || !selected.getExactReadReceipts().getPhysicalProjectionList().equals(projection)
                || !selected.toBuilder().clearExactReadReceipts().build().equals(partition)) {
            throw new IllegalStateException("Selected OSS receipts differ from the original held physical scan");
        }
        return split.toBuilder().setFileDetail(split.getFileDetail().toBuilder().setScanPartition(selected)).build();
    }

    /** Discover immutable partitions after the original Dataset hold, on the same qualified Worker. */
    @org.pangrova.common.api.annotation.Internal
    public org.pangrova.connector.api.metadata.NativeDatasetScanPage scanQualifiedOssSelectedPartitions(
            ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
            OptionalLong after, int pageSize, SplitPlanningBudget budget,
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification qualification, WorkerInfo plannedWorker) {
        var query = session.getQueryAuthority().orElseThrow();
        var worker = currentOriginalReadWorker(plannedWorker);
        if (!qualification.supports(snapshot, catalogBinding(), worker.workerExecutionIdentity(),
                worker.capabilityInventory())) {
            throw new IllegalStateException("Worker lacks the independent OSS Dataset partition qualification");
        }
        try (var operation = query.enterOperation()) {
            var context = selectedOssReadOwner(session, key, pin, snapshot);
            return scanOriginalOssSelectedManifest(snapshot, after, pageSize, budget, query.queryId(), context, worker);
        }
    }

    /** Resolve the page projection on the same original manifest Worker before hydrating its exact receipts. */
    @org.pangrova.common.api.annotation.Internal
    public ScanPartitionDetail planQualifiedOssSelectedPartition(ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner pin, ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot,
            List<String> projection, ReadPlanningLimits limits,
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification qualification, WorkerInfo plannedWorker) {
        var query = session.getQueryAuthority().orElseThrow();
        var worker = currentOriginalReadWorker(plannedWorker);
        var binding = catalogBinding();
        if (!qualification.supports(snapshot, binding, worker.workerExecutionIdentity(),
                worker.capabilityInventory())) {
            throw new IllegalStateException("Worker lacks the independent OSS Dataset partition qualification");
        }
        try (var operation = query.enterOperation()) {
            var context = selectedOssReadOwner(session, key, pin, snapshot);
            return planOriginalOssSelectedPartition(session, query.queryId(), context, worker, partition,
                    snapshot, projection, limits);
        }
    }

    private ScanPartitionDetail planOriginalOssSelectedPartition(ConnectorSession session, String execution,
            RetainedReadOwner context, WorkerInfo worker, ScanPartitionDetail partition,
            AcceptedSourceSnapshot snapshot, List<String> projection, ReadPlanningLimits limits) {
        var binding = catalogBinding();
        long deadline = Math.min(limits.deadlineEpochMs(), context.deadline());
        var bounded = new ReadPlanningLimits(deadline, limits.metadataBytes());
        bounded.requireCurrent();
        var manifestOnly = new Requirements(SourceRetentionIdentity.from(snapshot), partition.getPartitionId(),
                partition.getPhysicalRows(), List.of());
        var original = hydratePartitionReadReceipts(session, partition, snapshot, manifestOnly);
        var request = DatasetPlanPartitionReadRequest.newBuilder().setCatalog(binding)
                .setSecurity(context.security()).setManifestPartition(original).addAllPhysicalProjection(projection)
                .setDeadlineEpochMs(deadline).setMetadataBudgetBytes(bounded.metadataBytes())
                .setOriginalOssSelectedOwner(selectedOssOwner(execution, context, worker)).build();
        NativeDatasetReadPlanCodec.requireQualifiedOssSelectedRequest(request);
        var endpoint = workerEndpoint(currentOriginalReadWorker(worker));
        var response = client.call(endpoint,
                command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ, request), deadline);
        var selected = NativeDatasetReadPlanCodec.decodeQualifiedOssSelected(request, response);
        bounded.requireCurrent();
        requireOwner(context.fencer(), context.anchor(), execution);
        var hydrated = hydratePartitionReadReceipts(session, partition, snapshot, selected);
        NativeDatasetReadPlanCodec.requireSameCompleteSeal(original, hydrated);
        bounded.requireCurrent();
        requireOwner(context.fencer(), context.anchor(), execution);
        currentOriginalReadWorker(worker);
        return NativeDatasetReadPlanCodec.freezeProjection(hydrated, request.getPhysicalProjectionList());
    }

    private static org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner selectedOssOwner(
            String execution, RetainedReadOwner owner, WorkerInfo worker) {
        return org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner.newBuilder()
                .setExecutionId(execution).setExecutionOwner(owner.owner()).setControlEpoch(owner.epoch())
                .setWorkerId(worker.workerId()).setWorker(worker.workerExecutionIdentity().toProto()).build();
    }

    private RetainedReadOwner selectedOssReadOwner(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot) {
        var query = session.getQueryAuthority().orElseThrow();
        var security = security(session);
        if (query.isClosed() || !security.getTenantId().equals(snapshot.tenant())
                || !key.tenant().equals(snapshot.tenant())) {
            throw new IllegalArgumentException("Original OSS partition metadata differs from its Dataset owner");
        }
        var held = sourceCatalog.validateRetainedSnapshot(key, SourceRetentionIdentity.from(snapshot),
                pin.requireTrainingDataset());
        return readOwner(query.queryId(), security, snapshot, held);
    }

    private org.pangrova.connector.api.metadata.NativeDatasetScanPage scanOriginalOssSelectedManifest(
            AcceptedSourceSnapshot snapshot, OptionalLong after, int pageSize, SplitPlanningBudget budget,
            String execution, RetainedReadOwner original, WorkerInfo qualified) {
        budget.check(0);
        var binding = catalogBinding();
        var closure = readReceiptAuthority.orElseThrow().acceptedExactClosure(snapshot).orElseThrow();
        int grant = budget.encodedMetadata().reserve(Math.toIntExact(NativeRetainedManifestScan.MAX_METADATA_BYTES));
        boolean entered = false;
        try {
            if (grant < snapshot.manifestSize()) {
                throw new IllegalArgumentException("Original retained manifest exceeds its metadata reservation");
            }
            long deadline = Math.min(original.deadline(), scanDeadline(budget));
            var request = DatasetScanPartitionsRequest.newBuilder().setCatalog(binding)
                    .setSecurity(original.security()).setDatasetUri(snapshot.datasetUri())
                    .setVersion(snapshot.version())
                    .setPhysicalSchemaSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(snapshot.schemaSha256())))
                    .setAcceptedSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, binding))
                    .setPageSize(pageSize).setHasCursor(after.isPresent()).setDeadlineEpochMs(deadline)
                    .setOriginalOssSelectedOwner(selectedOssOwner(execution, original, qualified));
            after.ifPresent(request::setAfterPartitionId);
            NativeRetainedManifestScan.attachQualifiedOssSelected(request, snapshot, closure, grant);
            var scan = request.build();
            entered = true;
            var response = client.call(workerEndpoint(currentOriginalReadWorker(qualified)),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS, scan), deadline);
            long consumed = NativeRetainedManifestScan.requireResult(scan, response);
            var page = NativeDatasetScanPages.decode(response, binding, snapshot, after, pageSize);
            requireOwner(original.fencer(), original.anchor(), execution);
            currentOriginalReadWorker(qualified);
            budget.encodedMetadata().refund(Math.toIntExact(grant - consumed));
            budget.check(0);
            return page;
        } finally {
            if (!entered) budget.encodedMetadata().refund(grant);
        }
    }

    private org.pangrova.connector.api.metadata.NativeDatasetScanPage scanOriginalOssBlobManifest(
            AcceptedSourceSnapshot snapshot, OptionalLong after, SplitPlanningBudget budget,
            String execution, RetainedReadOwner original, WorkerInfo qualified) {
        return observeOriginalOssBlobManifest(snapshot, after, budget, execution, original, qualified,
                Optional.empty()).page();
    }

    private record OssBlobManifestObservation(org.pangrova.connector.api.metadata.NativeDatasetScanPage page,
            Optional<org.pangrova.protocol.v2.LanceOssBlobLocationResult> location) {}

    private RetainedBlobPartitionLookup.Located locateOriginalOssBlob(AcceptedSourceSnapshot snapshot,
            long row, long rows, SplitPlanningBudget budget, String execution,
            RetainedReadOwner original, WorkerInfo qualified) {
        if (row < 0 || row >= rows) throw new IllegalArgumentException("Unknown stable Blob row");
        budget.check(1);
        var target = org.pangrova.protocol.v2.LanceOssBlobLocationRequest.newBuilder()
                .setRowOrdinal(row).setExpectedRows(rows).setMaxFragments(budget.remainingSplits()).build();
        var observed = observeOriginalOssBlobManifest(snapshot, OptionalLong.empty(), budget, execution,
                original, qualified, Optional.of(target));
        var location = observed.location().orElseThrow();
        budget.check(location.getInspectedFragments());
        var page = observed.page();
        return new RetainedBlobPartitionLookup.Located(page, page.partitions().get(0), location.getPhysicalOffset());
    }

    private OssBlobManifestObservation observeOriginalOssBlobManifest(
            AcceptedSourceSnapshot snapshot, OptionalLong after, SplitPlanningBudget budget,
            String execution, RetainedReadOwner original, WorkerInfo qualified,
            Optional<org.pangrova.protocol.v2.LanceOssBlobLocationRequest> location) {
        budget.check(0);
        var binding = catalogBinding();
        var closure = readReceiptAuthority.orElseThrow().acceptedExactClosure(snapshot).orElseThrow();
        int grant = budget.encodedMetadata().reserve(Math.toIntExact(NativeRetainedManifestScan.MAX_METADATA_BYTES));
        boolean entered = false;
        try {
            if (grant < snapshot.manifestSize()) {
                throw new IllegalArgumentException("Original retained manifest exceeds its metadata reservation");
            }
            long deadline = Math.min(original.deadline(), scanDeadline(budget));
            var request = DatasetScanPartitionsRequest.newBuilder().setCatalog(binding)
                    .setSecurity(original.security()).setDatasetUri(snapshot.datasetUri())
                    .setVersion(snapshot.version())
                    .setPhysicalSchemaSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(snapshot.schemaSha256())))
                    .setAcceptedSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, binding))
                    .setPageSize(1).setHasCursor(after.isPresent()).setDeadlineEpochMs(deadline)
                    .setOriginalOssBlobOwner(org.pangrova.protocol.v2.LanceOssBlobManifestOwner.newBuilder()
                            .setExecutionId(execution).setExecutionOwner(original.owner())
                            .setControlEpoch(original.epoch())
                            .setTarget(ossBlobTarget(currentOriginalReadWorker(qualified))));
            after.ifPresent(request::setAfterPartitionId);
            location.ifPresent(request::setOriginalOssBlobLocation);
            NativeRetainedManifestScan.attachQualifiedOssBlob(request, snapshot, closure, grant);
            var scan = request.build();
            entered = true;
            var response = client.call(workerEndpoint(currentOriginalReadWorker(qualified)),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS, scan), deadline);
            var observation = NativeRetainedManifestScan.observation(scan, response);
            var page = NativeDatasetScanPages.decode(response, binding, snapshot, after, 1);
            requireOwner(original.fencer(), original.anchor(), execution);
            currentOriginalReadWorker(qualified);
            budget.encodedMetadata().refund(Math.toIntExact(grant - observation.consumedBytes()));
            budget.check(0);
            return new OssBlobManifestObservation(page, observation.blobLocation());
        } finally {
            if (!entered) budget.encodedMetadata().refund(grant);
        }
    }

    @Override
    public void cleanupRetainedReads(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        dependencies.cleanupRetainedReads(authority, new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                catalog.name(), catalog.incarnationId(), catalog.revision()));
    }

    /** A cell contains its original joined plan only; each read gets current authorization and ownership. */
    final class BlobCell implements QualifiedRangeCell {
        private final SourceTableKey key;
        private final SnapshotPinOwner pin;
        private final AcceptedSourceSnapshot snapshot;
        private final LanceBlobSelection selection;
        private final LanceBlobPlanResult plan;
        private final SecurityContext originalPrincipal;
        private final String executionId;
        private final Optional<WorkerInfo> selectedWorker;

        private BlobCell(SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
                LanceBlobSelection selection, LanceBlobPlanResult plan, SecurityContext originalPrincipal,
                String executionId, Optional<WorkerInfo> selectedWorker) {
            this.key = key;
            this.pin = pin;
            this.snapshot = snapshot;
            this.selection = selection;
            this.plan = plan;
            this.originalPrincipal = originalPrincipal;
            this.executionId = executionId;
            this.selectedWorker = selectedWorker;
        }

        @Override public boolean isNull() { return plan.getIsNull(); }

        @Override public long size() {
            if (isNull()) throw new IllegalStateException("Null Blob has no size");
            return plan.getBlobDescriptor().getLength();
        }

        private boolean canCopy(RetainedMediaCell requested) {
            return !isNull() && requested.column().equals(plan.getFieldName())
                    && NativeLanceBlobCodec.isRetainedCopySource(selection, plan.getBlobDescriptor())
                    && requested.rangeOffset() <= size() && requested.rangeLength() <= size() - requested.rangeOffset();
        }

        private org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput originalInput(
                ConnectorSession session, RetainedMediaCell requested) {
            var query = session.getQueryAuthority().orElseThrow();
            try (var ignored = query.enterOperation()) {
                var context = retainedReadOwner(session, key, pin, snapshot);
                if (!executionId.equals(query.queryId()) || !context.security().equals(originalPrincipal)
                        || !canCopy(requested)) {
                    throw new IllegalArgumentException("Retained media differs from its authorized logical cell");
                }
                var payload = NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan,
                        readReceiptAuthority.orElseThrow());
                var placement = plan.getBlobDescriptor();
                Checksum digest;
                if (!snapshot.datasetUri().startsWith("oss://") && requested.rangeOffset() == 0
                        && placement.getObjectOffset() == 0 && requested.rangeLength() == size()
                        && payload.getRevision().getSizeBytes() == size()) {
                    // A complete immutable carrier already has the original independently witnessed SHA.
                    digest = payload.getContentSha256();
                } else {
                    var sha = org.pangrova.common.crypto.Sha256Digests.sha256();
                    try (var sink = new java.security.DigestOutputStream(
                            java.io.OutputStream.nullOutputStream(), sha)) {
                        if (transfer(session, requested.rangeOffset(), requested.rangeLength(),
                                NativeLanceBlobCodec.MAX_RANGE_BYTES, sink) != requested.rangeLength()) {
                            throw new IllegalStateException("Original retained-media range has an incomplete witness");
                        }
                    }
                    digest = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(sha.digest())).build();
                }
                requireOwner(context.fencer(), context.anchor(), query.queryId());
                return org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.newBuilder()
                        .setSelection(selection).setOriginalPlan(plan).setPayload(payload)
                        .setRangeOffset(requested.rangeOffset()).setRangeLength(requested.rangeLength())
                        .setRangeSha256(digest).setDestinationColumn(requested.column())
                        .setSourceHoldId(pin.id()).setExecutionId(executionId).build();
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        }

        /** Stream an admitted exact range while retaining the original query operation through sink delivery. */
        @Override public long transfer(ConnectorSession session, long offset, long length, int windowBytes,
                java.io.OutputStream sink) throws java.io.IOException {
            // Use the same owner and cancellation checks before and after each joined Native range.
            try (var stream = openStream(session, offset, length, windowBytes)) {
                return stream.transferTo(sink);
            }
        }

        /**
         * Lazy pull-based range stream; its operation retains the original pin owner until
         * EOF, early close or a failed read. Each entered Native range still checks its own fence.
         */
        @Override public java.io.InputStream openStream(ConnectorSession session, long offset, long length, int windowBytes) {
            return openOwnedRange(session, (checkpoint, release) -> RetainedBlobTransfer.open(size(), offset, length,
                    windowBytes, (position, count) -> read(session, position, count), checkpoint, release));
        }

        /** Private seekable view of the same exact admitted extent and its fixed Native read byte allowance. */
        @Override public java.nio.channels.SeekableByteChannel openChannel(ConnectorSession session, long offset, long length,
                int windowBytes) {
            return openOwnedRange(session, (checkpoint, release) -> RetainedBlobTransfer.openChannel(size(), offset,
                    length, windowBytes, (position, count) -> read(session, position, count), checkpoint, release));
        }

        private <T> T openOwnedRange(ConnectorSession session,
                java.util.function.BiFunction<Runnable, Runnable, T> open) {
            var query = session.getQueryAuthority().orElseThrow();
            var operation = query.enterOperation();
            try {
                Runnable checkpoint = () -> {
                    if (Thread.currentThread().isInterrupted() || query.isClosed()) {
                        throw new IllegalStateException("Blob stream operation was cancelled");
                    }
                    if (!query.queryId().equals(executionId) || !security(session).equals(originalPrincipal)) {
                        throw new IllegalStateException("Blob stream differs from its original current owner");
                    }
                };
                checkpoint.run();
                return open.apply(checkpoint, operation::close);
            } catch (RuntimeException | Error failure) {
                try {
                    operation.close();
                } catch (RuntimeException | Error closing) {
                    failure.addSuppressed(closing);
                }
                throw failure;
            }
        }

        private org.pangrova.protocol.v2.RetainedBlobReadDetail freezeResult(BlobWindow window,
                ByteString datasetManifest) {
            var result = org.pangrova.protocol.v2.RetainedBlobReadDetail.newBuilder()
                    .setPlanNodeId("retained-blob-result").setDatasetManifestSha256(datasetManifest)
                    .setOutputSchema(org.pangrova.protocol.catalog.RetainedBlobReadContract.outputSchema())
                    .setSelection(selection).setOriginalPlan(plan)
                    .setRangeOffset(window.offset()).setRangeLength(window.length());
            if (!isNull() && window.fits(size()) && (window.length() != 0 || window.offset() == size())) {
                result.setPayload(NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan,
                        readReceiptAuthority.orElseThrow()));
            }
            return result.build();
        }

        private Optional<BlobPage> window(ConnectorSession session, BlobWindow requested) {
            if (isNull()) return Optional.empty();
            return Optional.of(RetainedBlobReads.readPlannedWindow(size(), requested,
                    (offset, length) -> read(session, offset, length)));
        }

        /** One exact bounded page, consumed before requesting the next. No whole Blob collection. */
        LanceBlobReadResult read(ConnectorSession session, long offset, int length) {
            var query = session.getQueryAuthority().orElseThrow();
            try (var ignored = query.enterOperation()) {
                var context = retainedReadOwner(session, key, pin, snapshot);
                if (isNull() || !query.queryId().equals(executionId) || !context.security().equals(originalPrincipal)) {
                    throw new IllegalArgumentException("Blob cell owner or value differs from original admission");
                }
                var payload = NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan,
                        readReceiptAuthority.orElseThrow());
                var builder = LanceBlobReadRequest.newBuilder().setCatalog(catalogBinding())
                        .setSecurity(context.security()).setExecutionId(query.queryId())
                        .setExecutionOwner(context.owner())
                        .setControlEpoch(context.epoch()).setDeadlineEpochMs(context.deadline()).setSelection(selection)
                        .setOriginalPlan(plan).setPayload(payload).setRangeOffset(offset)
                        .setRangeLength(length);
                boolean oss = snapshot.datasetUri().startsWith("oss://");
                if (oss) builder.setOriginalOssBlobTarget(ossBlobTarget(selectedWorker.orElseThrow()));
                var request = builder.build();
                if (oss) NativeLanceBlobCodec.requireQualifiedOssRequest(request);
                else NativeLanceBlobCodec.requireRequest(request);
                var target = selectedWorker.map(worker -> workerEndpoint(currentOriginalReadWorker(worker)))
                        .orElseGet(WorkerNativeDatasetControl.this::endpoint);
                var response = client.call(target,
                        command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ, request), context.deadline());
                var result = response.getPayload().unpack(LanceBlobReadResult.class);
                if (oss) NativeLanceBlobCodec.requireQualifiedOssResult(request, result);
                else NativeLanceBlobCodec.requireResult(request, result);
                selectedWorker.ifPresent(WorkerNativeDatasetControl.this::currentOriginalReadWorker);
                requireOwner(context.fencer(), context.anchor(), query.queryId());
                return result;
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new NativeDatasetControlRpcException("Native Blob read response is unconfirmed", malformed);
            }
        }
    }

    @Override
    public Optional<DataSplit> planScalarRead(ConnectorSession session, ScalarReadRequest original) {
        return planScalarRead(session, original, (worker, command, deadline) ->
                client.call(workerEndpoint(worker), command, deadline));
    }

    /** The query authority can bind the exact outbound manifest request to its registered Worker callback. */
    @FunctionalInterface
    public interface ScalarPlanDispatch {
        RuntimeCommandResponse call(WorkerInfo worker, RuntimeCommand command, long deadline);
    }

    public Optional<DataSplit> planScalarRead(ConnectorSession session, ScalarReadRequest original,
            ScalarPlanDispatch transport) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var snapshot = original.snapshot();
            var held = sourceCatalog.validateRetainedSnapshot(original.key(),
                    SourceRetentionIdentity.from(snapshot), original.pin());
            var sourceId = original.originalSplits().get(0).getSourceId();
            var equality = NativeScalarIndexReadCodec.inspectOriginalPredicate(original.originalPlan(), sourceId);
            if (!equality.equals(Optional.of(original.equality()))
                    || !completeRetainedIndexCohort(original.originalSplits(), original.snapshot(), held, sourceId)) {
                return Optional.empty(); // Unsupported shape: no provider read has started.
            }
            var target = original.worker();
            var current = dependencies.workers().get().stream().filter(candidate ->
                    candidate.workerId().equals(target.workerId()) && candidate.healthState() == HealthState.ACTIVE
                            && candidate.workerExecutionIdentity() != null
                            && candidate.workerExecutionIdentity().toProto().equals(target.identity())
                            && candidate.capabilityInventory().equals(target.inventory()))
                    .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
            return Optional.of(planPrivateScalarRead(session, original.key(), original.pin(), snapshot,
                    new ScalarReadPlan(sourceId, original.fieldId(), original.equality().projection(),
                            original.equality().value(), original.originalPlan(), original.limits(), target.profile()),
                    current, transport));
        }
    }

    @Override
    public DataSplit planOfficialRead(ConnectorSession session, OfficialReadRequest original) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var snapshot = original.snapshot();
            var intent = NativeOfficialIndexReadCodec.inspect(original.originalPlan());
            var sourceId = intent.getSourceId();
            var held = sourceCatalog.validateRetainedSnapshot(original.key(),
                    SourceRetentionIdentity.from(snapshot), original.pin());
            if (!completeRetainedIndexCohort(original.originalSplits(), snapshot, held, sourceId)) {
                throw new IllegalArgumentException(
                        "Official ranked read requires its complete original accepted source");
            }
            var target = original.worker();
            var worker = dependencies.workers().get().stream().filter(candidate ->
                    candidate.workerId().equals(target.workerId()) && candidate.healthState() == HealthState.ACTIVE
                            && candidate.workerExecutionIdentity() != null
                            && candidate.workerExecutionIdentity().toProto().equals(target.identity())
                            && candidate.capabilityInventory().equals(target.inventory()))
                    .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
            original.limits().requireCurrent();
            var context = retainedReadOwner(session, original.key(), original.pin(), snapshot);
            long boundedDeadline = Math.min(context.deadline(), original.limits().deadlineEpochMs());
            var bounded = new ReadPlanningLimits(boundedDeadline, original.limits().metadataBytes());
            var authority = readReceiptAuthority.orElseThrow();
            var plan = NativeOfficialIndexReadCodec.plan(snapshot, catalogBinding(), intent, bounded, authority);
            var request = org.pangrova.protocol.v2.LanceOfficialIndexReadControlRequest.newBuilder()
                    .setCatalog(catalogBinding()).setSecurity(context.security()).setExecutionId(query.queryId())
                    .setExecutionOwner(context.owner()).setControlEpoch(context.epoch()).setPlan(plan)
                    .setTargetWorkerId(worker.workerId()).setTargetWorker(worker.workerExecutionIdentity().toProto())
                    .build();
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            var response = client.call(workerEndpoint(worker), command(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_OFFICIAL_INDEX_READ_PLAN, request), boundedDeadline);
            var planned = response.getPayload().unpack(org.pangrova.protocol.v2.LanceOfficialIndexReadPlanResult.class);
            if (planned.getPhysicalRows() != held.table().rows()) {
                throw new IllegalStateException(
                        "Original official index population differs from retained catalog rows");
            }
            bounded.requireCurrent();
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            var selected = NativeOfficialIndexReadCodec.bind(plan, planned, intent, authority);
            var split = NativeOfficialIndexReadCodec.split(sourceId, selected, original.originalPlan());
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            bounded.requireCurrent();
            return split;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original official ranked read plan is unconfirmed", malformed);
        }
    }

    /** The first exact scalar cohort replaces only all original whole physical partitions of one retained root. */
    private boolean completeRetainedIndexCohort(List<DataSplit> originalSplits, AcceptedSourceSnapshot snapshot,
            SourceSnapshot held, String sourceId) {
        var expected = org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, catalogBinding());
        var partitions = new java.util.HashSet<Long>();
        long rows = 0;
        for (var split : originalSplits) {
            if (!wholeRetainedIndexSplit(split, expected, sourceId)
                    || !ordinaryRetainedIndexDetail(split.getFileDetail())) {
                return false;
            }
            var partition = split.getFileDetail().getScanPartition();
            if (!partition.getAcceptedSnapshot().equals(expected) || partition.hasExactReadReceipts()
                    || !partitions.add(partition.getPartitionId()) || partition.getPhysicalRows() < 0
                    || partition.getPhysicalRows() > held.table().rows() - rows
                    || (partition.hasVisibleRows() && partition.getVisibleRows() != partition.getPhysicalRows())) {
                return false;
            }
            rows += partition.getPhysicalRows();
        }
        return rows == held.table().rows() && rows <= NativeDatasetReadReceiptPort.MAX_INITIAL_INDEX_ROWS;
    }

    private boolean wholeRetainedIndexSplit(DataSplit split,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef expected, String sourceId) {
        return sourceId.equals(split.getSourceId()) && split.hasCatalog()
                && catalogBinding().equals(split.getCatalog()) && split.hasFileDetail()
                && split.getStartOffset() == 0 && split.getLength() == 0 && split.getPartitionValuesCount() == 0
                && split.getOpaqueLocation().equals(expected.getDatasetUri())
                && split.getSourceSnapshot().equals(Long.toString(expected.getVersion()));
    }

    private static boolean ordinaryRetainedIndexDetail(org.pangrova.protocol.v2.FileSplitDetail file) {
        return file.getFileFormat() == FileFormat.FILE_FORMAT_LANCE && file.hasScanPartition()
                && !file.hasLanceScalarIndex() && !file.hasSchemaEvolution() && !file.hasSchemaDescriptorRef()
                && file.getIndexEvalHintsCount() == 0 && file.getRequiredSubfieldsCount() == 0;
    }

    /** Exact private selection; the original physical predicate remains in the actual query. */
    record ScalarReadPlan(String sourceId, int fieldId, List<String> projection, long equality,
            io.substrait.proto.Plan originalQuery, ReadPlanningLimits limits,
            NativeScalarIndexReadProfile profile) {
        ScalarReadPlan {
            projection = List.copyOf(projection);
            Objects.requireNonNull(profile);
        }
    }

    /** Private scalar lookup; never infer the qualified target from Blob or write capability. */
    org.pangrova.protocol.v2.DataSplit planPrivateScalarRead(ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, ScalarReadPlan original,
            WorkerInfo qualifiedWorker, ScalarPlanDispatch transport) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            original.limits().requireCurrent();
            var context = retainedReadOwner(session, key, pin, snapshot);
            var worker = dependencies.workers().get().stream()
                    .filter(candidate -> candidate.workerId().equals(qualifiedWorker.workerId())
                            && candidate.healthState() == HealthState.ACTIVE
                            && candidate.workerExecutionIdentity() != null
                            && candidate.workerExecutionIdentity().equals(qualifiedWorker.workerExecutionIdentity())
                            && candidate.admittedInventory().equals(qualifiedWorker.admittedInventory()))
                    .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
            if (!org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current().equals(
                    worker.capabilityInventory().getProtocol())) {
                throw new IllegalStateException("Scalar read Worker protocol differs from this retained query");
            }
            long boundedDeadline = Math.min(context.deadline(), original.limits().deadlineEpochMs());
            var bounded = new ReadPlanningLimits(boundedDeadline, original.limits().metadataBytes());
            var authority = readReceiptAuthority.orElseThrow();
            var plan = org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.plan(
                    snapshot, catalogBinding(), original.fieldId(), original.projection(), bounded, authority,
                    original.profile());
            var request = org.pangrova.protocol.v2.LanceScalarIndexReadControlRequest.newBuilder()
                    .setCatalog(catalogBinding()).setSecurity(context.security()).setExecutionId(query.queryId())
                    .setExecutionOwner(context.owner()).setControlEpoch(context.epoch()).setPlan(plan)
                    .setTargetWorkerId(worker.workerId()).setTargetWorker(worker.workerExecutionIdentity().toProto())
                    .build();
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            var response = transport.call(worker, command(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_SCALAR_INDEX_READ_PLAN, request), boundedDeadline);
            var planned = response.getPayload().unpack(org.pangrova.protocol.v2.LanceScalarIndexReadPlanResult.class);
            bounded.requireCurrent();
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            var selected = org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.bind(
                    plan, planned, original.equality(), authority, original.profile());
            var split = org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.split(
                    original.sourceId(), selected, original.originalQuery(), original.profile());
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            bounded.requireCurrent();
            return split;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original scalar read plan is unconfirmed", malformed);
        }
    }

    /** Private metadata planning only; the caller already owns the authorized frozen event selection. */
    @Override
    public RealtimeEventHistoryAuthority.Page planRetainedRealtimeEventPage(ConnectorSession session,
            RealtimeEventHistoryAuthority.Selection selection, String afterStageSha256, int limit,
            ReadPlanningLimits limits) {
        var query = session.getQueryAuthority().orElseThrow();
        limits.requireCurrent();
        try (var ignored = query.enterOperation()) {
            var held = retainedHistoryPage(session, selection, afterStageSha256, limit, limits);
            var context = readOwner(query.queryId(), security(session), selection.base(), held.source());
            var bounded = new ReadPlanningLimits(Math.min(context.deadline(), limits.deadlineEpochMs()),
                    limits.metadataBytes());
            var page = held.page();
            page.requireSelection(selection, afterStageSha256, limit, bounded);
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            bounded.requireCurrent();
            return page;
        }
    }

    /** Actual qualified read-only Worker observation of one fixed original event fragment. */
    @Override
    public Optional<RealtimeEventHistoryAuthority.FrozenStage> observeRetainedRealtimeEventStage(
            ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection, String afterStageSha256,
            List<String> physicalProjection, ReadPlanningLimits limits,
            RealtimeEventHistoryAuthority.HistoryReadGrant grant,
            RealtimeEventHistoryAuthority.HistoryReadTarget target, long retentionUntilEpochMs) {
        NativeDatasetReadPlanCodec.requireProjection(physicalProjection);
        if (limits.metadataBytes() > NativeRealtimeHistoryReadCodec.MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Original retained event metadata allocation exceeds its read grant");
        }
        limits.requireCurrent();
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var held = retainedHistoryPage(session, selection, afterStageSha256, 1, limits);
            var context = readOwner(query.queryId(), security(session), selection.base(), held.source());
            var bounded = new ReadPlanningLimits(Math.min(context.deadline(), limits.deadlineEpochMs()),
                    limits.metadataBytes());
            var page = held.page();
            page.requireSelection(selection, afterStageSha256, 1, bounded);
            if (page.stages().isEmpty()) return Optional.empty();
            var stage = page.stages().get(0);
            var worker = currentRealtimeHistoryWorker(target);
            var request = org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest.newBuilder()
                    .setStage(NativeRealtimeHistoryReadCodec.stage(selection, stage, catalogBinding()))
                    .addAllObservedMembers(NativeRealtimeHistoryReadCodec.baseMembers(
                            selection.base(), page, bounded.metadataBytes()))
                    .setManifest(NativeRealtimeHistoryReadCodec.manifest(
                            selection.base(), held.manifest()))
                    .setSecurity(context.security()).setExecutionId(query.queryId()).setExecutionOwner(context.owner())
                    .setControlEpoch(context.epoch()).setTargetWorkerId(worker.workerId())
                    .setTargetWorker(worker.workerExecutionIdentity().toProto())
                    .setDeadlineEpochMs(bounded.deadlineEpochMs())
                    .setMetadataBytes(bounded.metadataBytes()).setPhysicalReadBytes(grant.physicalReadBytes())
                    .setNativeMemoryBytes(grant.nativeMemoryBytes())
                    .setRetentionUntilEpochMs(retentionUntilEpochMs).build();
            NativeRealtimeHistoryReadCodec.requireObservation(request, false);
            requireOwner(context.fencer(), context.anchor(), query.queryId());
            var command = command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE, request);
            var response = dependencies.history.send(command, request, () -> {
                if (query.isClosed() || context.epoch() != dependencies.controlEpoch().getAsLong()) {
                    throw new SecurityException("Retained history owner changed before observation");
                }
                requireRealtimeHistoryCurrent(session, selection, afterStageSha256, held, bounded, context, target, worker);
            }, () -> client.call(workerEndpoint(worker), command, bounded.deadlineEpochMs()));
            var result = response.getPayload().unpack(org.pangrova.protocol.v2.LanceRealtimeHistoryObserveResult.class);
            var frozen = NativeRealtimeHistoryReadCodec.freeze(request, result, physicalProjection);
            requireRealtimeHistoryCurrent(session, selection, afterStageSha256, held, bounded, context, target, worker);
            return Optional.of(new RealtimeEventHistoryAuthority.FrozenStage(stage, frozen, page.nextStageSha256()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original event history observation is unconfirmed", malformed);
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeMergeTarget realtimeMergeTarget(
            ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection,
            RealtimeEventHistoryAuthority.FrozenStage frozen, ReadPlanningLimits limits) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            limits.requireCurrent();
            if (query.isClosed() || !security(session).getTenantId().equals(selection.base().tenant())
                    || !(sourceCatalog instanceof RealtimeMergeAuthority.Provider provider)
                    || realtimeEvents.filter(WorkerRealtimeEventPublisher::qualified).isEmpty()) {
                throw new SecurityException("Missing original event maintenance owner");
            }
            return provider.realtimeMergeTarget(session, selection, frozen, limits);
        }
    }

    @Override
    public SourceSnapshot mergeRetainedBase(ConnectorSession session, RealtimeEventHistoryAuthority.Selection original,
            RealtimeEventHistoryAuthority.FrozenStage frozen,
            org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeMergeTarget successor,
            RealtimeEventHistoryAuthority.HistoryReadTarget writer,
            RealtimeEventHistoryAuthority.HistoryReadGrant grant, ReadPlanningLimits limits) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            limits.requireCurrent();
            if (!(sourceCatalog instanceof RealtimeMergeAuthority.Provider provider)
                    || !frozen.nextStageSha256().isEmpty()
                    || frozen.original().rows() > RealtimeEventHistoryAuthority.MAX_STAGE_ROWS
                    || !original.base().datasetUri().startsWith("s3://")) {
                throw new IllegalStateException("Expected one committed stage on the original managed S3 deployment");
            }
            var publisher = realtimeEvents.filter(WorkerRealtimeEventPublisher::qualified).orElseThrow(
                    () -> new IllegalStateException("Original realtime event publication is not qualified"));
            var held = retainedHistoryPage(session, original, "", 1, limits);
            if (original.dataset().orElseThrow().manifestSha256().isEmpty()
                    || !held.page().stages().equals(List.of(frozen.original())) || !held.page().nextStageSha256().isEmpty()) {
                throw new SecurityException("Realtime merge no longer owns the single frozen original stage");
            }
            var context = readOwner(query.queryId(), security(session), original.base(), held.source());
            var name = original.key().table();
            var table = new QualifiedTableName(catalog.name(), name.schema(), name.table());
            var columns = org.pangrova.connector.api.metadata.RealtimeCdcEventSchema.names();
            var scope = DeferredAuthorizationScope.raw(table, Set.copyOf(columns), table);
            var plan = org.pangrova.protocol.v2.LanceRealtimeMergePlan.newBuilder()
                    .setSelection(frozen.selection()).setIntent(newMutationIdentity())
                    .setCommittedFingerprint(frozen.selection().getStage().getCommitFingerprint())
                    .setSecurity(context.security()).setExecutionId(query.queryId()).setExecutionOwner(context.owner())
                    .setControlEpoch(context.epoch()).setTargetWorkerId(writer.workerId())
                    .setTargetWorker(writer.identity())
                    .setDeadlineEpochMs(Math.min(context.deadline(), limits.deadlineEpochMs()))
                    .setMetadataBytes(limits.metadataBytes()).setNativeMemoryBytes(grant.nativeMemoryBytes())
                    .setPhysicalReadBytes(grant.physicalReadBytes()).setDataBytes(grant.nativeMemoryBytes())
                    .setObservationBytes(grant.physicalReadBytes()).build();
            var generation = new RealtimeMergeAuthority.Generation(original, successor.source(), successor.target(),
                    plan, ByteString.copyFrom(DeferredAuthorizationScopeCodec.encode(scope)));
            generation.requireInput(frozen.original(), held.page().transaction(), held.manifest());
            Runnable current = () -> {
                limits.requireCurrent();
                requireOwner(context.fencer(), context.anchor(), query.queryId());
                currentRealtimeHistoryWorker(writer);
                if (query.isClosed() || dependencies.controlEpoch().getAsLong() != context.epoch()
                        || System.currentTimeMillis() >= plan.getDeadlineEpochMs()) {
                    throw new IllegalStateException("Realtime merge execution is no longer current");
                }
            };
            current.run();
            return mutationStorage.orElseThrow().executeRealtime(catalog, original.base(), (storage, location) ->
                    publisher.mergeControl().materialize(generation, provider.realtimeMergeAuthority(), storage,
                            location, current));
        } catch (java.io.IOException failure) {
            throw new NativeDatasetControlRpcException("Realtime base publication is unconfirmed", failure);
        }
    }

    private RealtimeEventHistoryAuthority.HeldPage retainedHistoryPage(ConnectorSession session,
            RealtimeEventHistoryAuthority.Selection selection, String after, int limit, ReadPlanningLimits limits) {
        limits.requireCurrent();
        var query = session.getQueryAuthority().orElseThrow();
        if (query.isClosed() || !security(session).getTenantId().equals(selection.base().tenant())
                || selection.dataset().isEmpty() || !sourceCatalog.deployment().equals(selection.base().deployment())) {
            throw new SecurityException("Event history requires the original scoped Dataset session");
        }
        var held = requireRealtimeHistoryAuthority().readRetainedEventStagePage(session, selection, after, limit, limits);
        held.page().requireSelection(selection, after, limit, limits);
        if (query.isClosed()) throw new SecurityException("Event history lost its query owner");
        return held;
    }

    private RealtimeEventHistoryAuthority requireRealtimeHistoryAuthority() {
        if (!(sourceCatalog instanceof RealtimeEventHistoryAuthority authority)) {
            throw new UnsupportedOperationException("Original retained event history metadata is unavailable");
        }
        return authority;
    }

    private WorkerInfo currentRealtimeHistoryWorker(RealtimeEventHistoryAuthority.HistoryReadTarget target) {
        return dependencies.workers().get().stream().filter(candidate ->
                candidate.workerId().equals(target.workerId()) && candidate.healthState() == HealthState.ACTIVE
                        && candidate.workerExecutionIdentity() != null
                        && candidate.workerExecutionIdentity().toProto().equals(target.identity())
                        && candidate.capabilityInventory().equals(target.inventory()))
                .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private void requireRealtimeHistoryCurrent(ConnectorSession session,
            RealtimeEventHistoryAuthority.Selection selection, String after,
            RealtimeEventHistoryAuthority.HeldPage original, ReadPlanningLimits bounded, RetainedReadOwner context,
            RealtimeEventHistoryAuthority.HistoryReadTarget target, WorkerInfo worker) {
        var query = session.getQueryAuthority().orElseThrow();
        requireOwner(context.fencer(), context.anchor(), query.queryId());
        var current = retainedHistoryPage(session, selection, after, 1, bounded);
        readOwner(query.queryId(), security(session), selection.base(), current.source());
        if (!original.page().equals(current.page()) || !original.manifest().equals(current.manifest())
                || !workerEndpoint(worker).equals(workerEndpoint(currentRealtimeHistoryWorker(target)))) {
            throw new IllegalStateException("Original retained history changed before its immutable freeze");
        }
        bounded.requireCurrent();
    }

    private record RetainedReadOwner(SecurityContext security, ExecutionOwnerIdentity owner, WriteCommitFencer fencer,
            ExecutionAnchor anchor, long epoch, long deadline) {}

    private RetainedReadOwner retainedReadOwner(ConnectorSession session, SourceTableKey key, SnapshotPinOwner pin,
            AcceptedSourceSnapshot snapshot) {
        var security = security(session);
        var query = session.getQueryAuthority().orElseThrow();
        if (query.isClosed() || !security.getTenantId().equals(snapshot.tenant())
                || !key.tenant().equals(snapshot.tenant())) {
            throw new IllegalStateException("Query owner differs from retained source");
        }
        var identity = SourceRetentionIdentity.from(snapshot);
        org.pangrova.connector.api.metadata.SourceSnapshot held;
        if (snapshot.datasetUri().startsWith("oss://")
                && !pin.equals(new SnapshotPinOwner("index-read:" + query.queryId(), 0, snapshot.membershipId()))) {
            var scope = org.pangrova.connector.api.metadata.ConnectorMetadataScope.require(query)
                    .originalInputDefinition().orElseThrow();
            if ((!SnapshotPinOwner.forOriginalRetainedMedia(query.queryId()).equals(pin)
                    && !SnapshotPinOwner.forBlobRead(query.queryId()).equals(pin))
                    || !scope.executionId().equals(query.queryId()) || !scope.tenant().equals(key.tenant())
                    || !scope.table().catalog().equals(catalog.name())
                    || !scope.table().schema().equals(key.table().schema())
                    || !scope.table().table().equals(key.table().table())) {
                throw new IllegalArgumentException(
                        "Original OSS retained media requires its same-source current owner");
            }
            held = ((org.pangrova.protocol.catalog.LanceBlobStageAuthority) sourceCatalog)
                    .validateOriginalOssBlobMedia(scope, identity, pin);
        } else {
            held = sourceCatalog.validateRetainedSnapshot(key, identity, pin);
        }
        return readOwner(query.queryId(), security, snapshot, held);
    }

    private RetainedReadOwner readOwner(String queryId, SecurityContext security, AcceptedSourceSnapshot snapshot,
            org.pangrova.connector.api.metadata.SourceSnapshot held) {
        return readOwner(queryId, security, snapshot, held.reference());
    }

    private RetainedReadOwner readOwner(String queryId, SecurityContext security, AcceptedSourceSnapshot snapshot,
            AcceptedSourceSnapshot held) {
        if (!org.pangrova.protocol.source.SourceSnapshotCodec.encode(held, catalogBinding())
                .equals(org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, catalogBinding()))) {
            throw new IllegalStateException("Snapshot differs from its actual durable hold");
        }
        var fencer = Objects.requireNonNull(dependencies.fencer().get(), "Retained read requires durable ownership");
        var anchor = fencer.currentAnchor(queryId);
        requireOwner(fencer, anchor, queryId);
        long deadline = Math.min(deadline(), anchor.expiresAt().toEpochMilli());
        long epoch = dependencies.controlEpoch().getAsLong();
        if (epoch <= 0 || deadline <= System.currentTimeMillis()) {
            throw new IllegalStateException("Retained read execution ownership is no longer current");
        }
        return new RetainedReadOwner(security, ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()).build(),
                fencer, anchor, epoch, deadline);
    }

    @Override
    public LanceBlobRetention.Outcome expireBlobs(ConnectorSession session, LanceBlobRetention.Request request,
            Runnable requireAuthority) {
        var security = security(session);
        var current = request.current().reference();
        if (!security.getTenantId().equals(current.tenant()) || !security.getPrincipal().equals(request.actor())
                || !current.deployment().equals(sourceCatalog.deployment())
                || !(sourceCatalog instanceof LanceBlobRetention.Ledger ledger)) {
            throw new SecurityException("Blob retirement requires its original principal and storage deployment");
        }
        requireAuthority.run();
        var extent = Objects.requireNonNull(dependencies.blobExtentQualification.get())
                .filter(LanceBlobExtentQualification::retirementEnabled).filter(role -> role.matches(current));
        Runnable currentAuthority = () -> {
            requireAuthority.run();
            if (extent.isPresent()) {
                var role = extent.orElseThrow();
                if (Objects.requireNonNull(dependencies.blobExtentQualification.get()).filter(role::equals).isEmpty()) {
                    throw new IllegalStateException("Original extent retirement qualification changed");
                }
                role.eligible(dependencies.workers().get().stream().filter(dependencies.blobExtentReady).toList());
            }
        };
        currentAuthority.run();
        var original = new LanceBlobRetention.Request(request.current(), request.run(), request.actor(),
                request.retainLast(), request.cutoffMillis(), request.dryRun(), extent.isPresent());
        try {
            return ordinaryStorage.orElseThrow().expireBlobs(catalog, original, ledger, currentAuthority);
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Blob retirement lacks complete absence evidence", failure);
        }
    }

    @Override public void cleanupSourceObjects(ConnectorSession session, SourcePublicationReservation reservation) {
        if (!security(session).getTenantId().equals(reservation.base().key().tenant())) {
            throw new SecurityException("Source cleanup tenant differs from its authority");
        }
        for (int page = 0; page < SourceObjectPage.MAX_PAGES; page++) {
            var selected = sourceOperations.reserveCleanup(reservation);
            if (selected.isEmpty()) return;
            var batch = selected.orElseThrow();
            if (batch.exactReceiptSha256().isEmpty()) {
                throw new IllegalStateException("Source cleanup requires the original typed byte receipt");
            }
            var anchor = dependencies.fencer().get().currentAnchor(reservation.executionId());
            requireOwner(dependencies.fencer().get(), anchor, reservation.executionId());
            long deadline = Math.min(deadline(), anchor.expiresAt().toEpochMilli());
            var request = org.pangrova.protocol.v2.CleanupSourceObjectsRequest.newBuilder()
                    .setCatalog(catalogBinding()).setSecurity(security(session)).setExecutionId(batch.executionId())
                    .setCommitFingerprint(batch.fingerprint()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                            .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                            .setFencingToken(anchor.fencingToken()))
                    .setControlEpoch(dependencies.controlEpoch().getAsLong()).setDeadlineEpochMs(deadline)
                    .setCleanupId(batch.cleanupId()).setDatasetUri(batch.datasetUri())
                    .setObjectsSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(batch.sha256())));
            for (var object : batch.objects()) {
                request.addObjects(org.pangrova.protocol.v2.PreparedSourceObject.newBuilder()
                        .setRelativePath(object.relativePath()).setSizeBytes(object.sizeBytes())
                        .setS3VersionId(object.s3VersionId())
                        .setPurpose(object.purpose() == SourceObjectPurpose.SOURCE
                                ? org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_SOURCE
                                : org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR));
            }
            SourceCleanupCodec.attachExact(batch, request);
            try {
                var response = client.call(endpoint(),
                        command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_CLEANUP_SOURCE_OBJECTS, request.build()),
                        deadline);
                var result = response.getPayload().unpack(org.pangrova.protocol.v2.CleanupSourceObjectsResult.class);
                if (!result.getCleanupId().equals(batch.cleanupId()) || !result.getSdkJoined()
                        || result.getDeletedCount() != batch.objects().size()
                        || !result.getObjectsSha256().equals(request.getObjectsSha256())
                        || result.hasExactReceiptSha256() != request.hasExactReceiptSha256()
                        || !result.getExactReceiptSha256().equals(request.getExactReceiptSha256())) {
                    throw new IllegalArgumentException(
                            "Source cleanup response differs from its authoritative deletion set");
                }
                requireOwner(dependencies.fencer().get(), anchor, reservation.executionId());
                sourceOperations.completeExactCleanup(reservation, batch,
                        SourceCleanupCodec.decodeAbsence(batch, result));
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Source cleanup response is malformed", malformed);
            }
        }
        throw new IllegalStateException("Source cleanup exceeded its admitted page bound");
    }

    @Override
    public NativeWritePreparation prepareWrite(ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context, SourcePublicationReservation reservation) {
        WriteCommitEntry intent = dependencies.journal().get().getEntry(context.executionId()).orElseThrow(
                () -> new IllegalStateException("Native preparation requires a durable write intent"));
        validateIntent(intent, fragments, context);
        validateOutput(intent, output, catalog.name());
        if (output.nativeOriginalArrowInputAllocation().isPresent()) {
            return prepareRetainedBlobCandidate(session, output, intent, reservation);
        }
        WriteCommitFencer fencer = Objects.requireNonNull(
                dependencies.fencer().get(), "Preparation requires durable ownership");
        ExecutionAnchor anchor = fencer.currentAnchor(context.executionId());
        requireOwner(fencer, anchor, context.executionId());
        long deadline = Math.min(deadline(), anchor.expiresAt().toEpochMilli());
        var request = prepareRequest(security(session), intent, anchor, deadline,
                dependencies.controlEpoch().getAsLong(), reservation);
        if (!request.getSecurity().getTenantId().equals(intent.tenantId())
                || !request.getOutputBinding().hasLance()
                || !catalogBinding().equals(request.getOutputBinding().getLance().getCatalog())) {
            throw new SecurityException("Preparation deployment or tenant differs from durable intent");
        }
        var lance = request.getOutputBinding().getLance();
        Optional<LanceOrdinaryFileAuthority.FrozenStagePreparation> frozenStage =
                sourceCatalog instanceof LanceOrdinaryFileAuthority ordinary
                        ? ordinary.frozenStagePreparation(intent.queryId(), intent.tenantId(), intent.principal(),
                                reservation, lance.getCatalog()) : Optional.empty();
        if (lance.hasOrdinaryFile() && org.pangrova.common.file.StorageObjectScope.remoteProvider(
                lance.getDatasetUri()).isPresent()) {
            return prepareOrdinaryInitial(request, reservation, context, frozenStage);
        }
        if (frozenStage.isPresent()) {
            throw new IllegalStateException("Frozen Stage requires the original remote ordinary publication");
        }
        var receiptAdmission = sourceReceiptAdmission(reservation, request);
        Set<WorkerExecutionIdentity> stagedBy = request.getFragmentsList().stream()
                .map(DistributedWriteFragment::getTaskAttempt)
                .filter(org.pangrova.protocol.v2.TaskAttemptId::hasWorkerExecutionIdentity)
                .map(org.pangrova.protocol.v2.TaskAttemptId::getWorkerExecutionIdentity)
                .collect(Collectors.toUnmodifiableSet());
        PreparedSourcePublication first = null;
        String after = "";
        for (int pageIndex = 0; pageIndex < SourceObjectPage.MAX_PAGES; pageIndex++) {
            var pageRequest = request.toBuilder().setObjectPageIndex(pageIndex).setAfterObjectPath(after)
                    .setObjectPageSize(SourceObjectPage.MAX_PAGE_OBJECTS).build();
            URI worker = endpoint(stagedBy);
            var invocation = sourceOperations.issuePreparation(reservation, pageIndex, after, worker.toString(),
                    ProtocolChecksums.sha256(pageRequest.toByteArray()).getDigest().toByteArray());
            pageRequest = pageRequest.toBuilder().setInvocationId(invocation.invocationId()).build();
            PreparationPage page;
            byte[] joinedResponse;
            try {
                var response = client.call(worker,
                        command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE, pageRequest),
                        deadline);
                page = decodePreparation(response, context.commitFingerprint(), catalogBinding());
                var evidence = response.getPayload().unpack(PrepareDistributedWriteResult.class);
                if (!evidence.getInvocationId().equals(invocation.invocationId())) {
                    throw new IllegalArgumentException("Preparation response differs from its durable SDK invocation");
                }
                if (!evidence.getSdkJoined()) {
                    if (page != null) {
                        throw new IllegalArgumentException("Prepared candidate has no actual SDK join proof");
                    }
                    return new NativeWritePreparation(
                            NativeWritePreparationOutcome.UNKNOWN, java.util.Optional.empty());
                }
                if (page != null) {
                    requireIssuedPage(page.objects(), pageIndex, after);
                }
                joinedResponse = evidence.toByteArray();
                sourceOperations.acknowledgePreparation(reservation, invocation,
                        ProtocolChecksums.sha256(joinedResponse).getDigest().toByteArray());
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Preparation join response is malformed", malformed);
            } catch (NativeDatasetControlRpcException uncertain) {
                LOG.warn("event=native_preparation_unknown queryId={} fingerprint={} page={}",
                        context.executionId(), context.commitFingerprint(), pageIndex, uncertain);
                return new NativeWritePreparation(NativeWritePreparationOutcome.UNKNOWN, java.util.Optional.empty());
            }
            if (page == null) {
                return new NativeWritePreparation(
                        NativeWritePreparationOutcome.UNKNOWN, java.util.Optional.empty());
            }
            requireOwner(fencer, anchor, context.executionId());
            if (first == null) {
                first = page.publication();
            } else {
                requireSamePreparation(first, page.publication());
            }
            var objects = receiptAdmission.apply(page.objects());
            sourceOperations.registerJoinedObjects(reservation, page.publication(), objects,
                    invocation, joinedResponse);
            if (page.objects().last()) {
                return new NativeWritePreparation(NativeWritePreparationOutcome.PREPARED,
                        java.util.Optional.of(page.publication()));
            }
            after = page.objects().lastPath();
        }
        throw new IllegalStateException("SDK object registration exceeds its admitted page bound");
    }

    /** Ordinary metadata uses the original terminal elected writer and separately verified final owner. */
    private NativeWritePreparation prepareOrdinaryInitial(PrepareDistributedWriteRequest request,
            SourcePublicationReservation reservation, DistributedWriteCommitContext context,
            Optional<LanceOrdinaryFileAuthority.FrozenStagePreparation> frozenStage) {
        var binding = request.getOutputBinding().getLance();
        if (!(sourceCatalog instanceof LanceOrdinaryFileAuthority ordinary)
                || (reservation.base().version() == 0) != reservation.baseSnapshot().isEmpty()
                || binding.getExpectedReadVersion() != reservation.base().version()
                || binding.getOrdinaryFile().hasBaseManifest() != reservation.baseSnapshot().isPresent()) {
            throw new IllegalStateException("Original ordinary source authority is not installed");
        }
        var retained = ordinary.preparedOrdinaryPublication(reservation);
        if (retained.isPresent()) return new NativeWritePreparation(NativeWritePreparationOutcome.PREPARED, retained);
        // Once issued, the original invocation cannot be replayed to another Worker. Current ownership may
        // independently settle both already acknowledged versions, or leave the original unknown unchanged.
        var recovery = ordinary.recoverOrdinaryFinalObjects(reservation);
        if (recovery.originalInvocation()) {
            if (recovery.recoverable().isPresent() && ordinaryStorage.isPresent()) {
                try {
                    var settled = ordinaryStorage.orElseThrow().recover(catalog, recovery.recoverable().orElseThrow());
                    return new NativeWritePreparation(NativeWritePreparationOutcome.PREPARED, Optional.of(settled));
                } catch (java.io.IOException uncertain) {
                    LOG.warn("event=ordinary_recovery_unknown queryId={} fingerprint={}",
                            context.executionId(), context.commitFingerprint(), uncertain);
                }
            }
            return new NativeWritePreparation(NativeWritePreparationOutcome.UNKNOWN, Optional.empty());
        }
        Set<WorkerExecutionIdentity> stagedBy = request.getFragmentsList().stream()
                .map(DistributedWriteFragment::getTaskAttempt)
                .filter(org.pangrova.protocol.v2.TaskAttemptId::hasWorkerExecutionIdentity)
                .map(org.pangrova.protocol.v2.TaskAttemptId::getWorkerExecutionIdentity)
                .collect(Collectors.toUnmodifiableSet());
        var worker = dependencies.workers().get().stream()
                .filter(candidate -> candidate.healthState() == HealthState.ACTIVE
                        && candidate.workerExecutionIdentity() != null
                        && stagedBy.contains(candidate.workerExecutionIdentity().toProto())
                        && canIssueOrdinaryPreparation(binding, reservation, candidate)
                        && frozenStage.map(stage -> stage.workerId().equals(candidate.workerId())
                                && stage.worker().equals(candidate.workerExecutionIdentity())
                                && stage.matchesInventory(candidate.capabilityInventory())).orElse(true))
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        URI endpoint = workerEndpoint(worker);
        var originalBuilder = OrdinaryPublicationDispatch.target(request, worker);
        frozenStage.ifPresent(stage -> originalBuilder.setFrozenStageProjection(stage.projection()));
        var original = originalBuilder.build();
        var invocation = ordinary.issueOrdinaryPreparation(reservation, original, endpoint.toString());
        try {
            OrdinaryPublicationDispatch.send(client, endpoint, original, invocation);
        } catch (NativeDatasetControlRpcException uncertain) {
            LOG.warn("event=ordinary_preparation_unknown queryId={} fingerprint={}",
                    context.executionId(), context.commitFingerprint(), uncertain);
        }
        // The outer HTTP marker is not a publisher receipt and never creates a durable candidate.
        // A lost response may still resolve through the exact original final owner.
        retained = ordinary.preparedOrdinaryPublication(reservation);
        return retained.isPresent() ? new NativeWritePreparation(NativeWritePreparationOutcome.PREPARED, retained)
                : new NativeWritePreparation(NativeWritePreparationOutcome.UNKNOWN, Optional.empty());
    }

    /** Drive the private producer's actual durable V269 -> V281 -> V286 chain. */
    private NativeWritePreparation prepareRetainedBlobCandidate(ConnectorSession session,
            ConnectorOutputTableHandle output, WriteCommitEntry intent, SourcePublicationReservation reservation) {
        long retainedBytes = 0;
        boolean supportedExtentInput;
        boolean typedBase;
        boolean creation = reservation.base().version() == 0;
        try {
            var original = WriteOutputBinding.parseFrom(intent.writeOutputBinding()).getLance();
            if (!catalogBinding().equals(original.getCatalog())
                    || !security(session).getTenantId().equals(intent.tenantId())
                    || !reservation.executionId().equals(intent.queryId())
                    || !reservation.fingerprint().equals(intent.commitFingerprint())
                    || !original.getDatasetUri().equals(reservation.base().datasetUri())
                    || original.getExpectedReadVersion() != reservation.base().version()
                    || original.hasBaseSnapshot() != reservation.baseSnapshot().isPresent()
                    || original.getOperation() != (creation
                            ? org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                            : org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)) {
                throw new SecurityException("Private Blob candidate differs from original write intent");
            }
            int baseProfile = original.hasBaseSnapshot() ? original.getBaseSnapshot().getClosureProfileValue() : 0;
            if (baseProfile != 0 && baseProfile != 2) {
                throw new IllegalArgumentException("Unrecognized original Blob APPEND base profile");
            }
            typedBase = baseProfile == 2;
            boolean retainedMedia = original.getOriginalInputAllocation().hasRetainedMedia();
            boolean retainedFile = original.getOriginalInputAllocation().hasRetainedFile();
            supportedExtentInput = supportsOriginalExtentInput(original);
            if (creation && (retainedMedia || retainedFile)) {
                throw new IllegalArgumentException("Original retained input requires its exact APPEND parent");
            }
            if (original.getOriginalInputAllocation().hasRetainedMedia()) {
                var retained = original.getOriginalInputAllocation().getRetainedMedia();
                NativeLanceBlobCodec.requireOriginalInput(retained, original);
                retainedBytes = retained.getRangeLength();
            }
            if (original.getOriginalInputAllocation().hasRetainedFile()) {
                org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(
                        original, intent.queryId(), intent.tenantId());
                retainedBytes = original.getOriginalInputAllocation().getRetainedFile().getRevision().getSizeBytes();
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed durable private Blob write intent", malformed);
        }
        var input = output.nativeOriginalArrowInputAllocation().orElseThrow();
        var timestamp = java.time.Instant.now();
        long now = Math.addExact(Math.multiplyExact(timestamp.getEpochSecond(), NANOS_PER_SECOND), timestamp.getNano());
        long stageBytes = Math.min(LanceBlobCandidateCodec.MAX_STAGE_BYTES,
                Math.max(input.maximumTotalBytes() * 2, LanceBlobCandidateCodec.MAX_METADATA_BYTES));
        stageBytes = Math.addExact(stageBytes, retainedBytes);
        if (stageBytes > LanceBlobCandidateCodec.MAX_STAGE_BYTES) {
            throw new IllegalArgumentException("Original retained media exceeds its actual stage spill grant");
        }
        var grant = new LanceBlobStageEvidence.Expected(java.util.UUID.randomUUID(), now,
                stageBytes, LanceBlobCandidateCodec.MAX_METADATA_BYTES);
        var dispatch = blobStageDispatch(session, reservation);
        // Existing profile one remains its original attempt, even if a release was installed later.
        var stages = (org.pangrova.protocol.catalog.LanceBlobStageAuthority) sourceCatalog;
        int enrollment = stages.originalClosureEnrollment(reservation);
        var qualified = qualifiedOriginalBlobExtent(reservation, catalogBinding(),
                Objects.requireNonNull(dependencies.blobExtentQualification.get()));
        Optional<org.pangrova.connector.api.metadata.PreparedSourcePublication> publication;
        if (selectOriginalBlobExtent(enrollment, typedBase, supportedExtentInput, qualified.isPresent())) {
            publication = prepareQualifiedExtent(session, reservation, grant, dispatch, stages, enrollment, typedBase,
                    qualified.orElseThrow());
        } else {
            if (stages.reopenBlobStage(reservation).isEmpty()) {
                throw new IllegalStateException("Legacy Blob recovery requires its already-issued original stage");
            }
            publication = dispatch.dispatcher().completePublication(reservation, grant, dispatch.execution(),
                    this::blobStageEndpoint, this::independentObservationTarget, dispatch.current());
        }
        // Only the existing catalog CAS can establish a committed source.
        // Signed CREATE and retained APPEND share this same original stage authority.
        return publication.isPresent()
                ? new NativeWritePreparation(NativeWritePreparationOutcome.PREPARED, publication)
                : new NativeWritePreparation(NativeWritePreparationOutcome.UNKNOWN, Optional.empty());
    }

    /** Resolve the signed source role without manufacturing an accepted version-zero snapshot. */
    static Optional<LanceBlobExtentQualification> qualifiedOriginalBlobExtent(
            SourcePublicationReservation reservation, CatalogExecutionBinding catalog,
            Optional<LanceBlobExtentQualification> signed) {
        if (reservation.baseSnapshot().isPresent()) {
            return signed.filter(role -> role.matches(reservation.baseSnapshot().orElseThrow()));
        }
        if (signed.isEmpty() || reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3
                || !Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())
                || (!reservation.base().datasetUri().startsWith("s3://")
                        && !reservation.base().datasetUri().startsWith("oss://"))) {
            return Optional.empty();
        }
        var creation = LanceBlobExtentProfile.genesis(reservation, catalog);
        return signed.filter(role -> role.matches(creation));
    }

    /** FILE uses only an already accepted typed S3 APPEND; the original P1 FILE path is unchanged. */
    static boolean supportsOriginalExtentInput(org.pangrova.protocol.v2.LanceWriteBinding original) {
        var allocation = original.getOriginalInputAllocation();
        if (allocation.hasRetainedMedia() && allocation.hasRetainedFile()) return false;
        if (allocation.hasRetainedMedia()) {
            return original.hasBaseSnapshot() && original.getBaseSnapshot().getClosureProfileValue() == 2
                    && original.getExpectedReadVersion() > 0
                    && original.getOperation()
                            == org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;
        }
        return !allocation.hasRetainedFile() || (original.hasBaseSnapshot()
                && original.getBaseSnapshot().getClosureProfileValue() == 2
                && original.getExpectedReadVersion() > 0
                && original.getOperation() == org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                && original.getDatasetUri().startsWith("s3://"));
    }

    /** Select once from immutable input kind, accepted base profile and original durable enrollment. */
    static boolean selectOriginalBlobExtent(int enrollment, boolean typedBase, boolean supportedExtentInput,
            boolean qualified) {
        if (enrollment < 0 || enrollment > 2) {
            throw new IllegalArgumentException("Unrecognized original Blob closure enrollment");
        }
        if (enrollment == 1) {
            if (typedBase) {
                throw new IllegalStateException("Accepted typed Blob parent cannot recover a legacy enrollment");
            }
            // Only the original durably enrolled legacy attempt may recover its existing physical stage.
            return false;
        }
        if (!supportedExtentInput || !qualified) {
            throw new IllegalStateException(
                    "New original Blob writes require an exact supported input and signed P2 role");
        }
        return true;
    }

    private Optional<org.pangrova.connector.api.metadata.PreparedSourcePublication> prepareQualifiedExtent(
            ConnectorSession session, SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected proposed,
            BlobStageDispatch dispatch, org.pangrova.protocol.catalog.LanceBlobStageAuthority stages, int enrollment,
            boolean typedBase, LanceBlobExtentQualification role) {
        Supplier<List<WorkerInfo>> eligible = () -> role.eligible(
                dependencies.workers().get().stream().filter(dependencies.blobExtentReady).toList());
        var existing = stages.reopenExtentBlobStage(reservation);
        boolean retired = existing.isPresent() && stages.reopenExtentBlobRetirement(reservation).isPresent();
        var producer = retired ? Optional.<WorkerInfo>empty() : Optional.of(existing
                .map(issued -> originalExtentProducer(reservation, issued, eligible.get()))
                .orElseGet(() -> {
                    var input = stages.originalExtentBlobInputRequest(reservation, proposed).request().wireRequest();
                    var workers = eligible.get();
                    var endpoint = selectBlobStageProducer(workers, input.getInputObjectBytes());
                    return workers.stream().filter(worker -> workerEndpoint(worker).equals(endpoint)).findFirst()
                            .orElseThrow(NativeDatasetWorkerUnavailableException::new);
                }));
        var grant = existing.map(org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant::expected)
                .orElseGet(() -> new LanceBlobStageEvidence.Expected(
                        LanceBlobExtentQualification.transaction(reservation, proposed.timestampNanos(),
                                producer.orElseThrow().workerExecutionIdentity()),
                        proposed.timestampNanos(), proposed.stageBytes(), proposed.metadataBytes()));
        var selectedObserver =
                new java.util.concurrent.atomic.AtomicReference<LanceBlobStageDispatcher.ObserverTarget>();
        Runnable current = () -> {
            dispatch.current().run();
            if (Objects.requireNonNull(dependencies.blobExtentQualification.get()).filter(role::equals).isEmpty()) {
                throw new IllegalStateException("Original Blob extent qualification changed during dispatch");
            }
            var workers = eligible.get();
            if (producer.isPresent() && workers.stream().noneMatch(worker ->
                    worker.workerId().equals(producer.orElseThrow().workerId())
                            && worker.workerExecutionIdentity().equals(producer.orElseThrow().workerExecutionIdentity())
                            && workerEndpoint(worker).equals(workerEndpoint(producer.orElseThrow())))) {
                throw new NativeDatasetWorkerUnavailableException();
            }
            var observer = selectedObserver.get();
            if (observer != null && workers.stream().noneMatch(worker ->
                    workerEndpoint(worker).equals(observer.endpoint())
                    && worker.workerExecutionIdentity().toProto().equals(observer.identity()))) {
                throw new NativeDatasetWorkerUnavailableException();
            }
        };
        current.run();
        if (enrollment == 0) {
            if (reservation.base().version() == 0) {
                stages.enrollOriginalExtentCreation(reservation, grant);
            } else {
                stages.enrollOriginalExtentConversion(reservation, grant);
            }
        }
        var frozenWitness = new java.util.concurrent.atomic.AtomicReference<LanceBlobExtentSuccessorWitness>();
        Supplier<Optional<LanceBlobExtentSuccessorWitness>> witness = () -> {
            if (!typedBase) return Optional.empty();
            var existingWitness = frozenWitness.get();
            if (existingWitness == null) {
                existingWitness = originalExtentSuccessorWitness(session, reservation, grant, stages, role);
                frozenWitness.set(existingWitness);
            }
            return Optional.of(existingWitness);
        };
        return dispatch.dispatcher().completeExtentPublication(reservation, grant, dispatch.execution(),
                bytes -> {
                    var chosen = producer.orElseThrow();
                    if (chosen.capabilityInventory().getImmutableArtifactCacheCapacityBytes() < bytes) {
                        throw new NativeDatasetWorkerUnavailableException();
                    }
                    return workerEndpoint(chosen);
                }, endpoint -> {
                    var worker = originalExtentObserver(reservation, grant, eligible.get(), endpoint);
                    var target = new LanceBlobStageDispatcher.ObserverTarget(workerEndpoint(worker),
                            worker.workerExecutionIdentity().toProto());
                    selectedObserver.set(target);
                    return target;
                }, current, witness);
    }

    static WorkerInfo originalExtentProducer(SourcePublicationReservation reservation,
            org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant stage, List<WorkerInfo> eligible) {
        return eligible.stream().filter(worker ->
                workerEndpoint(worker).toString().equals(stage.invocation().workerEndpoint())
                && LanceBlobExtentQualification.transaction(reservation, stage.expected().timestampNanos(),
                        worker.workerExecutionIdentity()).equals(stage.expected().transaction())).findFirst()
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    static WorkerInfo originalExtentObserver(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, List<WorkerInfo> workers, URI producerEndpoint) {
        var independent = workers.stream().filter(worker -> !LanceBlobExtentQualification.transaction(
                reservation, grant.timestampNanos(), worker.workerExecutionIdentity())
                .equals(grant.transaction())).toList();
        return selectIndependentObserverWorker(independent, producerEndpoint);
    }

    /** Private mutation request construction. A caller must durably issue the exact request
     * and reserve its candidate before sending it; this is not a SQL mutation or an SDK call. */
    PrepareRowDeleteRequest rowDeleteRequest(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            LanceMutationIntent intent, List<Long> stableRowIds) {
        var preparation = mutationPreparation(session, snapshot, intent);
        var request = PrepareRowDeleteRequest.newBuilder()
                .setCatalog(preparation.source().getAcceptedSnapshot().getCatalog())
                .setSecurity(preparation.security()).setSource(preparation.source())
                .setDatasetUri(snapshot.datasetUri()).setVersion(snapshot.version())
                .setManifestSha256(preparation.source().getAcceptedSnapshot().getManifestSha256())
                .setExecutionId(preparation.executionId()).setExecutionOwner(preparation.owner())
                .setControlEpoch(preparation.epoch()).setDeadlineEpochMs(preparation.deadline())
                .addAllStableRowIds(stableRowIds).build();
        NativeDatasetMutationCodec.requireRequest(request);
        return request;
    }

    /** Field identity originates in a catalog-owned exact schema evolution intent. */
    PrepareSchemaEvolutionRequest schemaEvolutionRequest(ConnectorSession session, SourceSchemaEvolutionIntent change,
            LanceMutationIntent intent) {
        var snapshot = change.base().reference();
        var preparation = mutationPreparation(session, snapshot, intent);
        if (!change.executionId().equals(preparation.executionId())) {
            throw new IllegalArgumentException("Schema mutation belongs to another execution");
        }
        var builder = PrepareSchemaEvolutionRequest.newBuilder()
                .setCatalog(preparation.source().getAcceptedSnapshot().getCatalog())
                .setSecurity(preparation.security()).setSource(preparation.source())
                .setDatasetUri(snapshot.datasetUri()).setVersion(snapshot.version())
                .setManifestSha256(preparation.source().getAcceptedSnapshot().getManifestSha256())
                .setExecutionId(preparation.executionId()).setExecutionOwner(preparation.owner())
                .setControlEpoch(preparation.epoch()).setDeadlineEpochMs(preparation.deadline());
        var request = NativeDatasetMutationCodec.bindSchemaChange(builder, change).build();
        NativeDatasetMutationCodec.requireRequest(request);
        return request;
    }

    /** Private managed Blob stage host; ordinary public CREATE remains gated until the full member path is proven. */
    Optional<LanceBlobStageDispatcher.Prepared> prepareOriginalBlobStage(ConnectorSession session,
            SourcePublicationReservation reservation,
            org.pangrova.protocol.catalog.LanceBlobStageEvidence.Expected grant) {
        var context = blobStageDispatch(session, reservation);
        return context.dispatcher().prepare(reservation, grant, context.execution(),
                this::blobStageEndpoint, context.current());
    }

    /** Native Worker writes and independently verifies every original immutable member before retirement. */
    Optional<org.pangrova.protocol.catalog.LanceBlobStageEvidence.StageReceipts> transferOriginalBlobMembers(
            ConnectorSession session, SourcePublicationReservation reservation) {
        var context = blobStageDispatch(session, reservation);
        return context.dispatcher().transferMembers(
                reservation, context.execution(), this::independentObservationEndpoint, context.current());
    }

    /** Complete local retirement only after durable exact member readback. Not a snapshot acceptance. */
    Optional<LanceBlobStageDispatcher.Retirement> retireOriginalBlobStage(ConnectorSession session,
            SourcePublicationReservation reservation) {
        var context = blobStageDispatch(session, reservation);
        return context.dispatcher().retire(reservation, context.execution(), context.current());
    }

    /**
     * Recover the exact replay-cache acknowledgement without preparing, transferring, observing or publishing data.
     * Only an already admitted original execution may invoke this internal lifecycle operation.
     */
    @org.pangrova.common.api.annotation.Internal
    public Optional<org.pangrova.protocol.catalog.LanceBlobRetirementProgress> reconcileOriginalBlobRetirement(
            ConnectorSession session, SourcePublicationReservation reservation) {
        var query = session.getQueryAuthority().orElseThrow(() ->
                new IllegalStateException("Blob retirement reconciliation requires its admitted query owner"));
        if (!query.queryId().equals(reservation.executionId()) || query.isClosed()) {
            throw new IllegalStateException("Blob retirement reconciliation differs from its original execution");
        }
        try (var ignored = query.enterOperation()) {
            var context = blobStageDispatch(session, reservation);
            return context.dispatcher().reconcileRetirement(reservation, context.execution(), context.current());
        }
    }

    /** Read exact retired candidate on another available Worker; not catalog acceptance. */
    Optional<org.pangrova.protocol.v2.LanceBlobCandidateObserveResult> observeOriginalBlobCandidate(
            ConnectorSession session, SourcePublicationReservation reservation) {
        var context = blobStageDispatch(session, reservation);
        return context.dispatcher().observeCandidate(
                reservation, context.execution(), this::independentObservationTarget, context.current());
    }

    private record BlobStageDispatch(LanceBlobStageDispatcher dispatcher, LanceBlobStageDispatcher.Execution execution,
            Runnable current) {}

    private BlobStageDispatch blobStageDispatch(ConnectorSession session, SourcePublicationReservation reservation) {
        if (!(sourceCatalog instanceof org.pangrova.protocol.catalog.LanceBlobStageAuthority authority)) {
            throw new IllegalStateException("Durable managed Blob stage authority is unavailable");
        }
        var fencer = Objects.requireNonNull(dependencies.fencer().get(), "Blob stage requires durable ownership");
        var anchor = fencer.currentAnchor(reservation.executionId());
        var current = ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()).build();
        var execution = new LanceBlobStageDispatcher.Execution(catalogBinding(), security(session), current,
                dependencies.controlEpoch().getAsLong(), Math.min(deadline(), anchor.expiresAt().toEpochMilli()));
        return new BlobStageDispatch(new LanceBlobStageDispatcher(authority, client), execution,
                () -> requireOwner(fencer, anchor, reservation.executionId()));
    }

    /** Private preparation host: preserve the original issued request and do not invent a new retry. */
    SourceSchemaMutationAuthority.Issued issueSchemaMutation(ConnectorSession session,
            SourceSchemaEvolutionIntent change, LanceMutationIntent intent, byte[] authorizationScope) {
        var query = session.getQueryAuthority().orElseThrow(() ->
                new IllegalStateException("Mutation requires the admitted query owner"));
        if (query.isClosed() || !query.queryId().equals(change.executionId())) {
            throw new IllegalStateException("Mutation query owner differs from its original execution");
        }
        var authority = schemaMutationAuthority.orElseThrow(() ->
                new IllegalStateException("Durable schema mutation authority is unavailable"));
        var existing = authority.reopenSchemaMutation(change);
        if (existing.isPresent()) {
            var issued = existing.orElseThrow();
            if (!issued.request().getSource().getIntent().equals(intent)
                    || !security(session).equals(issued.request().getSecurity())) {
                throw new IllegalArgumentException("Schema mutation retry differs from original request");
            }
            // The catalog must also compare the original authorization bytes. Reopening never
            // supplies another first-dispatch permit, even if the original response was lost.
            return authority.issueSchemaMutation(change, issued.request(),
                    issued.invocation().workerEndpoint(), authorizationScope);
        }
        return authority.issueSchemaMutation(change, schemaEvolutionRequest(session, change, intent),
                workerEndpoint(mutationProducer()).toString(), authorizationScope);
    }

    @Override
    public SourceSnapshot publishSchemaAlter(ConnectorSession session, SourceSchemaEvolutionIntent change,
            Set<String> originalColumns) {
        var name = change.base().table().key().table();
        var table = new QualifiedTableName(catalog.name(), name.schema(), name.table());
        var scope = DeferredAuthorizationScope.raw(table, Set.copyOf(originalColumns), table);
        var originalAuthorizationScope = DeferredAuthorizationScopeCodec.encode(scope);
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            if (!query.queryId().equals(change.executionId())
                    || !security(session).getTenantId().equals(change.base().table().key().tenant())) {
                throw new IllegalArgumentException("Schema mutation differs from its admitted execution");
            }
            var authority = schemaMutationAuthority.orElseThrow();
            var storage = mutationStorage.orElseThrow();
            var original = authority.reopenSchemaMutation(change);
            var intent = original.map(issued -> issued.request().getSource().getIntent())
                    .orElseGet(WorkerNativeDatasetControl::newMutationIdentity);
            return storage.execute(catalog, change.base().reference(), (accessor, location) ->
                    executeSchemaMutation(session, change, intent, originalAuthorizationScope, location, accessor));
        } catch (java.io.IOException failure) {
            throw new NativeDatasetControlRpcException("Schema mutation publication is unconfirmed", failure);
        }
    }

    private static LanceMutationIntent newMutationIdentity() {
        var now = java.time.Instant.now();
        long timestamp = Math.addExact(Math.multiplyExact(now.getEpochSecond(), NANOS_PER_SECOND), now.getNano());
        return LanceMutationIntent.newBuilder()
                .setPublicationIntentId(org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                        java.util.UUID.randomUUID().toString()))
                .setTransactionUuid(java.util.UUID.randomUUID().toString())
                .setTimestampEpochNanos(timestamp).build();
    }

    /**
     * Exact metadata mutation host. Only the original committed issuance can dispatch
     * the SDK once. Reopening a joined result stages the same frozen bytes and performs a new
     * read-only independent observation; neither an unknown SDK outcome nor a transport receipt
     * is treated as a publication.
     */
    SourceSnapshot executeSchemaMutation(ConnectorSession session, SourceSchemaEvolutionIntent change,
            LanceMutationIntent intent, byte[] authorizationScope,
            org.pangrova.filesystem.api.object.ObjectLocation location,
            org.pangrova.filesystem.api.object.ObjectStoreAccessor storage) throws java.io.IOException {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var authority = schemaMutationAuthority.orElseThrow();
            var original = issueSchemaMutation(session, change, intent, authorizationScope);
            var dispatcher = new SchemaMutationDispatcher(authority, readReceiptAuthority.orElseThrow(), client);
            return dispatcher.complete(change, original, storage, location,
                    () -> mutationLease(query, change.executionId()), this::independentObservationEndpoint);
        }
    }

    @Override
    public SourceSnapshot publishScalarIndex(ConnectorSession session,
            SourceScalarIndexIntent intent, byte[] originalAuthorizationScope) {
        var qualification = dependencies.requireScalarIndexQualification();
        int segments = qualification.segmentCount();
        boolean sdkAssigned = qualification.mode() != LanceScalarIndexIdentityMode.RESERVED;
        boolean signedResidual = qualification.mode() == LanceScalarIndexIdentityMode.SDK_ASSIGNED_RESIDUAL;
        if (StorageObjectScope.remoteProvider(intent.base().table().datasetUri())
                .filter(qualification.provider()::equals).isEmpty()) {
            throw new UnsupportedOperationException("Scalar index source differs from the signed storage provider");
        }
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var principal = security(session);
            if (query.isClosed() || !query.queryId().equals(intent.executionId())
                    || !principal.getTenantId().equals(intent.base().table().key().tenant())) {
                throw new IllegalArgumentException("Scalar index differs from the original admitted query");
            }
            if (!(sourceCatalog instanceof LanceScalarIndexAuthority authority)) {
                throw new IllegalStateException("Original scalar index publication authority is unavailable");
            }
            if (intent.rebuild().isPresent() && (signedResidual || !intent.rebuild().orElseThrow().equals(
                    authority.requireInvalidatedBtree(intent.base(), intent.indexName())))) {
                throw new IllegalArgumentException("B-tree rebuild requires its exact invalidation and full coverage");
            }
            var sources = readReceiptAuthority.orElseThrow();
            var proposal = scalarIndexProposal(intent, principal.getPrincipal(), sources);
            var existing = authority.reopenIssuedIndex(proposal);
            LanceScalarIndexAuthority.Issued issued;
            if (existing.isPresent()) {
                issued = existing.orElseThrow();
                if (!principal.equals(issued.request().wire().getSecurity())) {
                    throw new IllegalArgumentException("Scalar index retry differs from its original principal");
                }
                var recorded = issued.request().proposal();
                boolean recordedSdk = !recorded.sdkFragments().isEmpty();
                int recordedCount = recordedSdk ? recorded.sdkFragments().size() : recorded.segmentCount();
                if (recordedSdk != sdkAssigned || recordedCount != segments
                        || recorded.sdkResidual().isPresent() != signedResidual) {
                    throw new IllegalStateException("Scalar retry needs the signed pair for its original segment mode");
                }
            } else {
                if (!sdkAssigned && segments != 1) {
                    throw new UnsupportedOperationException(
                            "Pinned Lance does not accept preassigned UUIDs for new segmented BTree builds");
                }
                var selected = selectScalarIndexWorker(false, Optional.empty());
                var observer = selectScalarIndexWorker(true, Optional.of(selected.worker()));
                LanceScalarIndexProposal admitted;
                if (sdkAssigned) {
                    var originalFragments = scalarIndexOriginalFragments(
                            session, proposal, observer, qualification.mode());
                    admitted = signedResidual
                            ? proposal.withSdkFragments(originalFragments.subList(0, 2),
                                    Optional.of(originalFragments.get(2)))
                            : proposal.withSdkFragments(originalFragments);
                } else {
                    admitted = proposal.withSegmentCount(segments);
                }
                var lease = mutationLease(query, intent.executionId());
                var now = java.time.Instant.now();
                long timestamp = Math.addExact(Math.multiplyExact(now.getEpochSecond(), NANOS_PER_SECOND),
                        now.getNano());
                var request = LanceScalarIndexEvidence.request(admitted,
                        catalogBinding(), principal, ScalarIndexDispatcher.evidenceLease(lease),
                        selected.worker(), timestamp);
                issued = authority.issueIndex(request, selected.endpoint().toString(), originalAuthorizationScope);
            }
            var original = issued.request().worker();
            return mutationStorage.orElseThrow().executeScalarIndex(catalog, intent.base().reference(),
                    (accessor, location) -> new ScalarIndexDispatcher(authority, client).complete(issued,
                            accessor, location, () -> mutationLease(query, intent.executionId()),
                            this::resolveOriginalScalarIndexWorker,
                            () -> selectScalarIndexWorker(true, Optional.of(original)),
                            intent.budget().observerReadBytes()));
        } catch (java.io.IOException failure) {
            throw new NativeDatasetControlRpcException("Scalar index publication or stage retirement is unconfirmed",
                    failure);
        }
    }

    private static LanceScalarIndexProposal scalarIndexProposal(
            SourceScalarIndexIntent intent, String principal,
            SourceExactClosureAuthority sources) {
        var closure = sources.acceptedExactClosure(intent.base().reference()).orElseThrow(() ->
                new IllegalStateException("Scalar index requires its original accepted exact closure"));
        closure.requireLegacy();
        if (closure.dataObjects() <= 0 || closure.dataObjects() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("First scalar index cohort exceeds its original member bound");
        }
        var members = new ArrayList<ExactReceipt>();
        sources.visitAcceptedExactMembers(intent.base().reference(), member -> {
            if (members.size() >= closure.dataObjects()) {
                throw new IllegalStateException("Original scalar index source exceeds its retained seal");
            }
            members.add(member);
        });
        var budget = intent.budget();
        return new LanceScalarIndexProposal(intent.executionId(), principal,
                intent.base(), intent.target(), closure, members, intent.fieldId(), intent.fieldName(),
                intent.indexName(), intent.kind(), new LanceScalarIndexProposal.Budget(
                        budget.sourceReadBytes(), budget.indexWriteBytes(), budget.maximumIndexMembers(),
                        budget.metadataBytes()));
    }

    private List<LanceSdkScalarIndexRoster.Fragment> scalarIndexOriginalFragments(ConnectorSession session,
            LanceScalarIndexProposal proposal, ScalarIndexDispatcher.Target observer,
            LanceScalarIndexIdentityMode mode) {
        int fragments = 3;
        int indexed = mode == LanceScalarIndexIdentityMode.SDK_ASSIGNED_RESIDUAL ? 2 : fragments;
        var original = proposal.source().reference();
        var qualified = dependencies.requireScalarIndexQualification();
        var worker = dependencies.workers().get().stream().filter(WorkerNativeDatasetControl::activeScalarIndexWorker)
                .filter(candidate -> candidate.workerId().equals(observer.worker().id())
                        && sameScalarIndexProcess(candidate, observer.worker()) && qualified.qualifies(candidate, true))
                .findFirst().orElseThrow(NativeDatasetWorkerUnavailableException::new);
        var page = scan(session, original, OptionalLong.empty(), fragments, SplitPlanningBudget.standard(),
                Optional.of(worker), Optional.empty(), false, ByteString.EMPTY).page();
        var current = dependencies.requireScalarIndexQualification();
        if (current.mode() != mode || current.segmentCount() != indexed
                || dependencies.workers().get().stream().filter(WorkerNativeDatasetControl::activeScalarIndexWorker)
                        .noneMatch(candidate -> candidate.workerId().equals(observer.worker().id())
                                && sameScalarIndexProcess(candidate, observer.worker())
                                && current.qualifies(candidate, true))
                || page.version() != original.version()
                || !java.security.MessageDigest.isEqual(page.manifestSha256(), original.manifestSha256())
                || !java.security.MessageDigest.isEqual(page.schemaFingerprint(), original.schemaSha256())
                || page.nextAfter().isPresent() || page.totalPartitions() != fragments
                || page.partitions().size() != fragments) {
            throw new IllegalStateException("SDK BTree scope differs from the exact independently qualified base");
        }
        return page.partitions().stream().map(partition -> {
            long visible = partition.visibleRows().orElseThrow(
                    () -> new IllegalStateException("Original SDK BTree fragment lacks a visible-row proof"));
            if (visible != partition.physicalRows()) {
                throw new IllegalStateException("The first SDK BTree release does not admit deleted row positions");
            }
            return new LanceSdkScalarIndexRoster.Fragment(partition.id(), visible);
        }).sorted(Comparator.comparingLong(LanceSdkScalarIndexRoster.Fragment::id)).toList();
    }

    private ScalarIndexDispatcher.Target selectScalarIndexWorker(boolean observer,
            Optional<LanceScalarIndexEvidence.Worker> exclude) {
        var qualification = dependencies.requireScalarIndexQualification();
        return dependencies.workers().get().stream().filter(WorkerNativeDatasetControl::activeScalarIndexWorker)
                .filter(worker -> qualification.qualifies(worker, observer))
                .filter(worker -> exclude.filter(original -> worker.workerId().equals(original.id())
                        || sameScalarIndexProcess(worker, original)).isEmpty())
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .map(WorkerNativeDatasetControl::scalarIndexTarget)
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private ScalarIndexDispatcher.Target resolveOriginalScalarIndexWorker(
            LanceScalarIndexEvidence.Worker original) {
        var qualification = dependencies.requireScalarIndexQualification();
        return dependencies.workers().get().stream().filter(WorkerNativeDatasetControl::activeScalarIndexWorker)
                .filter(worker -> qualification.qualifies(worker, false))
                .filter(worker -> worker.workerId().equals(original.id()) && sameScalarIndexProcess(worker, original))
                .findFirst().map(WorkerNativeDatasetControl::scalarIndexTarget)
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private static boolean activeScalarIndexWorker(WorkerInfo worker) {
        return worker.healthState() == HealthState.ACTIVE && worker.workerExecutionIdentity() != null;
    }

    private static boolean sameScalarIndexProcess(WorkerInfo worker,
            LanceScalarIndexEvidence.Worker original) {
        return worker.workerExecutionIdentity().admissionDomainId().equals(original.admissionDomainId())
                && worker.workerExecutionIdentity().incarnationId().equals(original.incarnationId());
    }

    private static ScalarIndexDispatcher.Target scalarIndexTarget(WorkerInfo worker) {
        var identity = worker.workerExecutionIdentity();
        return new ScalarIndexDispatcher.Target(workerEndpoint(worker),
                new LanceScalarIndexEvidence.Worker(worker.workerId(),
                        identity.admissionDomainId(), identity.incarnationId()));
    }

    @Override
    public SourceSnapshot publishOfficialIndex(ConnectorSession session,
            SourceOfficialIndexIntent intent, byte[] originalAuthorizationScope) {
        var qualification = officialIndexQualification.get().orElseThrow(() ->
                new UnsupportedOperationException("Official index release is not qualified"));
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var principal = security(session);
            if (query.isClosed() || !query.queryId().equals(intent.executionId())
                    || !principal.getTenantId().equals(intent.base().table().key().tenant())) {
                throw new IllegalArgumentException("Official index differs from the original admitted query");
            }
            if (!(sourceCatalog instanceof LanceOfficialIndexAuthority authority)) {
                throw new IllegalStateException("Original official index publication authority is unavailable");
            }
            var sources = readReceiptAuthority.orElseThrow();
            var proposal = officialIndexProposal(intent, principal.getPrincipal(), sources);
            if (!proposal.retainedIndexMembers().isEmpty()) {
                throw new UnsupportedOperationException(
                        "Retained official index CREATE has no independently qualified joint release");
            }
            var existing = authority.reopenIndex(proposal);
            LanceOfficialIndexAuthority.Issued issued;
            if (existing.isPresent()) {
                issued = existing.orElseThrow();
                if (!principal.equals(issued.request().wire().getSecurity())) {
                    throw new IllegalArgumentException("Official index retry differs from its original principal");
                }
            } else {
                var selected = selectOfficialIndexWorker(
                        qualification, intent.specification(), false, Optional.empty());
                // New work needs an independently qualified observer before issuing the original intent.
                selectOfficialIndexWorker(qualification, intent.specification(), true,
                        Optional.of(selected.worker()));
                var lease = mutationLease(query, intent.executionId());
                var now = java.time.Instant.now();
                long timestamp = Math.addExact(Math.multiplyExact(now.getEpochSecond(), NANOS_PER_SECOND),
                        now.getNano());
                var request = LanceOfficialIndexEvidence.request(proposal,
                        catalogBinding(), principal, OfficialIndexDispatcher.evidenceLease(lease),
                        selected.worker(), timestamp);
                issued = authority.issueIndex(request, selected.endpoint().toString(), originalAuthorizationScope);
            }
            var original = issued.request().worker();
            return mutationStorage.orElseThrow().execute(catalog, intent.base().reference(),
                    (accessor, location) -> new OfficialIndexDispatcher(authority, client).complete(issued,
                            accessor, location, () -> mutationLease(query, intent.executionId()),
                            worker -> resolveOriginalOfficialIndexWorker(qualification, intent.specification(), worker),
                            () -> selectOfficialIndexWorker(qualification, intent.specification(), true,
                                    Optional.of(original)), intent.budget().observerReadBytes()));
        } catch (java.io.IOException failure) {
            throw new NativeDatasetControlRpcException("Official index publication or stage retirement is unconfirmed",
                    failure);
        }
    }

    private static LanceOfficialIndexProposal officialIndexProposal(
            SourceOfficialIndexIntent intent, String principal,
            SourceExactClosureAuthority sources) {
        var closure = sources.acceptedExactClosure(intent.base().reference()).orElseThrow(() ->
                new IllegalStateException("Official index requires its original accepted exact closure"));
        closure.requireLegacy();
        if (closure.dataObjects() <= 0 || closure.dataObjects() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("First official index cohort exceeds its original member bound");
        }
        var members = new ArrayList<ExactReceipt>();
        sources.visitAcceptedExactMembers(intent.base().reference(), member -> {
            if (members.size() >= closure.dataObjects()) {
                throw new IllegalStateException("Original official index source exceeds its retained seal");
            }
            members.add(member);
        });
        var budget = intent.budget();
        return new LanceOfficialIndexProposal(intent.executionId(), principal,
                intent.base(), intent.target(), closure, members, intent.fieldId(), intent.fieldName(),
                intent.indexName(), officialIndexSpec(intent.specification()), new LanceOfficialIndexProposal.Budget(
                        budget.sourceReadBytes(), budget.indexWriteBytes(), budget.maximumIndexMembers(),
                        budget.metadataBytes()));
    }

    /** Projects only the original already declared official index specification into its canonical typed value. */
    public static LanceOfficialIndexSpec officialIndexSpec(SourceOfficialIndexIntent.Specification specification) {
        var builder = LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID);
        if (specification instanceof SourceOfficialIndexIntent.IvfFlatL2 vector) {
            return builder.setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(vector.dimensions())).build();
        }
        if (specification instanceof SourceOfficialIndexIntent.Utf8Bm25) {
            return builder.setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                    LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15)).build();
        }
        throw new IllegalArgumentException("Unsupported original official index profile");
    }

    private OfficialIndexDispatcher.Target selectOfficialIndexWorker(OfficialIndexWorkerQualification qualification,
            SourceOfficialIndexIntent.Specification specification, boolean observer,
            Optional<LanceOfficialIndexEvidence.Worker> exclude) {
        return dependencies.workers().get().stream().filter(WorkerNativeDatasetControl::activeOfficialIndexWorker)
                .filter(worker -> qualification.qualifies(worker, specification, observer))
                .filter(worker -> exclude.filter(original -> worker.workerId().equals(original.id())
                        || sameOfficialIndexProcess(worker, original)).isEmpty())
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .map(WorkerNativeDatasetControl::officialIndexTarget)
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private OfficialIndexDispatcher.Target resolveOriginalOfficialIndexWorker(
            OfficialIndexWorkerQualification qualification, SourceOfficialIndexIntent.Specification specification,
            LanceOfficialIndexEvidence.Worker original) {
        return dependencies.workers().get().stream().filter(WorkerNativeDatasetControl::activeOfficialIndexWorker)
                .filter(worker -> qualification.qualifies(worker, specification, false))
                .filter(worker -> worker.workerId().equals(original.id()) && sameOfficialIndexProcess(worker, original))
                .findFirst().map(WorkerNativeDatasetControl::officialIndexTarget)
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private static boolean activeOfficialIndexWorker(WorkerInfo worker) {
        return worker.healthState() == HealthState.ACTIVE && worker.workerExecutionIdentity() != null;
    }

    private static boolean sameOfficialIndexProcess(WorkerInfo worker,
            LanceOfficialIndexEvidence.Worker original) {
        return worker.workerExecutionIdentity().admissionDomainId().equals(original.admissionDomainId())
                && worker.workerExecutionIdentity().incarnationId().equals(original.incarnationId());
    }

    private static OfficialIndexDispatcher.Target officialIndexTarget(WorkerInfo worker) {
        var identity = worker.workerExecutionIdentity();
        return new OfficialIndexDispatcher.Target(workerEndpoint(worker),
                new LanceOfficialIndexEvidence.Worker(worker.workerId(),
                        identity.admissionDomainId(), identity.incarnationId()));
    }

    @Override
    public StableRowDelete.Completion deleteStableRows(ConnectorSession session, SourceSnapshot base,
            StableRowDelete predicate, org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt,
            java.util.function.LongFunction<org.pangrova.connector.api.metadata.SourceTableState> target) {
        var query = session.getQueryAuthority().orElseThrow();
        try (var ignored = query.enterOperation()) {
            var principal = security(session);
            var table = base.table().key().table();
            boolean oss = base.reference().datasetUri().startsWith("oss://");
            if (!principal.getTenantId().equals(base.table().key().tenant())
                    || !receipt.declaration().table().equals(new QualifiedTableName(
                            catalog.name(), table.schema(), table.table()))
                    || (!oss && !base.reference().datasetUri().startsWith("s3://"))
                    || base.reference().exactRevisionScopeSha256().isEmpty()) {
                throw new IllegalArgumentException("Stable DELETE differs from its original admitted table");
            }
            var authority = rowMutationAuthority.orElseThrow();
            var storage = mutationStorage.orElseThrow();
            var sources = readReceiptAuthority.orElseThrow();
            var lease = mutationLease(query, query.queryId());
            var scope = receipt.authorizationScope();
            // PostgreSQL validates the original SELECT + DELETE scope before reading any data.
            var recovered = authority.reopenRowDeletionIntent(query.queryId(), base, principal.getPrincipal(), scope);
            SourceRowDeletionIntent deletion;
            SourceRowDeletionAuthority.Issued issued;
            if (recovered.isPresent()) {
                deletion = recovered.orElseThrow();
                issued = authority.reopenRowDeletion(deletion).orElseThrow();
                if (issued.firstDispatch() || !principal.equals(issued.request().getSecurity())
                        || issued.joined().isEmpty()) {
                    throw new IllegalStateException("Original row preparation outcome unknown; no redispatch");
                }
            } else {
                if (oss) requireOssDeletionSource(base.reference());
                var producer = oss ? ossDeletionProducer(base.reference()) : mutationProducer();
                var selection = selection(predicate).setReceipts(
                        NativeDatasetMutationCodec.completeReceipts(base.reference(), sources)).build();
                lease.requireCurrent().run();
                var rows = scan(session, base.reference(), OptionalLong.empty(), 1, SplitPlanningBudget.standard(),
                        Optional.of(producer), Optional.of(selection), false, ByteString.EMPTY).rows().orElseThrow();
                currentOriginalReadWorker(producer);
                if (oss) {
                    requireOssDeletionSource(base.reference());
                    var active = ossDeletionWorkers(base.reference());
                    if (active.stream().noneMatch(worker -> workerEndpoint(worker).equals(workerEndpoint(producer))
                            && worker.workerExecutionIdentity().equals(producer.workerExecutionIdentity()))) {
                        throw new NativeDatasetWorkerUnavailableException();
                    }
                    selectIndependentObserverWorker(active, workerEndpoint(producer));
                }
                lease.requireCurrent().run();
                if (rows.getVisibleRows() != base.table().rows()) {
                    throw new IllegalStateException("Stable DELETE observed another row population");
                }
                var endpoint = workerEndpoint(producer);
                if (rows.getStableRowIdsCount() == 0) {
                    return new StableRowDelete.Completion(endpoint.getHost(), query.queryId(), base);
                }
                deletion = new SourceRowDeletionIntent(query.queryId(), base,
                        target.apply(rows.getVisibleRows() - rows.getStableRowIdsCount()), rows.getStableRowIdsList());
                var request = rowDeleteRequest(session, base.reference(), newMutationIdentity(),
                        deletion.stableRowIds());
                issued = authority.issueRowDeletion(deletion, request, endpoint.toString(), scope);
            }
            var dispatcher = new RowMutationDispatcher(authority, sources, client);
            java.util.function.Function<URI, URI> observer = oss
                    ? producer -> selectIndependentObserver(ossDeletionWorkers(base.reference()), producer)
                    : this::independentObservationEndpoint;
            var published = storage.executeRowDeletion(catalog, base.reference(),
                    (accessor, location) -> dispatcher.complete(deletion, issued, accessor, location,
                            () -> mutationLease(query, deletion.executionId()), observer));
            return new StableRowDelete.Completion(URI.create(issued.invocation().workerEndpoint()).getHost(),
                    issued.invocation().invocationId(), published);
        } catch (java.io.IOException failure) {
            throw new NativeDatasetControlRpcException("Row mutation publication is unconfirmed", failure);
        }
    }

    private static LanceDeleteSelection.Builder selection(StableRowDelete predicate) {
        if (predicate instanceof StableRowDelete.AllVisible) {
            return LanceDeleteSelection.newBuilder().setAllVisible(true);
        }
        if (predicate instanceof StableRowDelete.BigintEquality eq) {
            return LanceDeleteSelection.newBuilder().setBigintEquality(
                    org.pangrova.protocol.v2.LanceBigintEquality.newBuilder()
                            .setFieldName(eq.field()).setValue(eq.value()));
        }
        throw new IllegalArgumentException("Stable DELETE requires a protected predicate");
    }

    private SourceMutationLease mutationLease(
            org.pangrova.connector.api.query.ConnectorQueryAuthority query, String executionId) {
        var fencer = dependencies.fencer().get();
        var anchor = fencer.currentAnchor(executionId);
        Runnable current = () -> {
            if (query.isClosed() || !query.queryId().equals(executionId)) {
                throw new IllegalStateException("Source mutation requires its current query owner");
            }
            requireOwner(fencer, anchor, executionId);
        };
        current.run();
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()).build();
        return new SourceMutationLease(owner, dependencies.controlEpoch().getAsLong(),
                Math.min(deadline(), anchor.expiresAt().toEpochMilli()), current);
    }

    private record MutationPreparation(LanceMutationSource source, SecurityContext security, String executionId,
            ExecutionOwnerIdentity owner, long epoch, long deadline) {}

    private MutationPreparation mutationPreparation(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            LanceMutationIntent intent) {
        var principal = security(session);
        if (!principal.getTenantId().equals(snapshot.tenant())) {
            throw new SecurityException("Mutation tenant differs from its accepted source");
        }
        var authority = session.getQueryAuthority().orElseThrow(() ->
                new IllegalStateException("Mutation needs its actual admitted query owner"));
        if (authority.isClosed()) {
            throw new IllegalStateException("Mutation query owner has closed admission");
        }
        var fencer = Objects.requireNonNull(dependencies.fencer().get(), "Mutation requires durable ownership");
        try (var ignored = authority.enterOperation()) {
            var anchor = fencer.currentAnchor(authority.queryId());
            requireOwner(fencer, anchor, authority.queryId());
            var source = NativeDatasetMutationCodec.bind(snapshot, catalogBinding(),
                    readReceiptAuthority.orElseThrow(() ->
                            new IllegalStateException("Original source receipt authority is not available")), intent);
            long epoch = dependencies.controlEpoch().getAsLong();
            long deadline = Math.min(deadline(), anchor.expiresAt().toEpochMilli());
            if (epoch <= 0 || deadline <= System.currentTimeMillis()) {
                throw new IllegalArgumentException("Invalid mutation control epoch/deadline");
            }
            requireOwner(fencer, anchor, authority.queryId());
            return new MutationPreparation(source, principal, authority.queryId(),
                    ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                            .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken())
                            .build(), epoch, deadline);
        }
    }

    private static UnaryOperator<SourceObjectPage> sourceReceiptAdmission(SourcePublicationReservation reservation,
            PrepareDistributedWriteRequest request) {
        if (reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3) {
            return UnaryOperator.identity();
        }
        return SourceWinnerChecksums.from(request)::admit;
    }

    static void requireIssuedPage(SourceObjectPage page, int pageIndex, String after) {
        if (page.index() != pageIndex || !page.afterPath().equals(after)) {
            throw new IllegalArgumentException("SDK object page sequence or cursor differs");
        }
    }

    static PrepareDistributedWriteRequest prepareRequest(SecurityContext security, WriteCommitEntry intent,
            ExecutionAnchor anchor, long deadline, long controlEpoch, SourcePublicationReservation reservation) {
        if (controlEpoch <= 0 || deadline <= System.currentTimeMillis()) {
            throw new IllegalArgumentException("Invalid preparation term/deadline");
        }
        if (intent.ownerId() == null || intent.executionFencingToken() <= 0) {
            throw new IllegalArgumentException("Winners lack durable provenance");
        }
        validateIntentOwner(intent, anchor, deadline);
        try {
            var binding = WriteOutputBinding.parseFrom(intent.writeOutputBinding());
            var allocation = org.pangrova.protocol.v2.SourcePublicationReservation.newBuilder()
                    .setTableId(reservation.base().tableId()).setTableGeneration(reservation.base().generation())
                    .setTenantId(reservation.base().key().tenant())
                    .setManifestRelativePath(reservation.manifestRelativePath())
                    .setExactRevisionScopeSha256(ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(reservation.exactRevisionScopeSha256())));
            if (binding.getLance().hasBaseSnapshot()
                    && binding.getLance().getBaseSnapshot().getClosureProfileValue() != 0) {
                throw new IllegalArgumentException("Typed extent must use its original Blob stage preparation");
            }
            reservation.baseSnapshot().ifPresent(base -> allocation.setBaseSnapshot(
                    org.pangrova.protocol.source.SourceSnapshotCodec.encode(base, binding.getLance().getCatalog())));
            var request = PrepareDistributedWriteRequest.newBuilder().setSecurity(security).setOutputBinding(binding)
                    .setExecutionId(intent.queryId()).setCommitFingerprint(intent.commitFingerprint())
                    .setReservation(allocation)
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                            .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()))
                    .setIntentExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(intent.ownerId())
                            .setOwnerIncarnation(intent.ownerIncarnation())
                            .setFencingToken(intent.executionFencingToken()))
                    .setControlEpoch(controlEpoch).setDeadlineEpochMs(deadline);
            for (byte[] bytes : intent.fragments()) {
                var fragment = LanceWriteFragment.parseFrom(bytes);
                request.addFragments(DistributedWriteFragment.newBuilder().setTaskAttempt(fragment.getTaskAttempt())
                        .setCommitMetadata(ByteString.copyFrom(bytes)).setSha256(ProtocolChecksums.sha256(bytes)));
            }
            return request.build();
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Durable Native preparation metadata is malformed", malformed);
        }
    }

    private static void validateIntentOwner(WriteCommitEntry intent, ExecutionAnchor anchor, long deadline) {
        if (!anchor.executionId().equals(intent.queryId())
                || anchor.fencingToken() < intent.executionFencingToken()
                || deadline > anchor.expiresAt().toEpochMilli()) {
            throw new SecurityException("Publication authority differs from durable execution intent");
        }
        if (anchor.fencingToken() == intent.executionFencingToken()
                && (!anchor.ownerId().equals(intent.ownerId())
                    || !anchor.ownerIncarnation().equals(intent.ownerIncarnation()))) {
            throw new SecurityException("Publication owner differs at the same fencing token");
        }
    }

    static void validateIntent(WriteCommitEntry intent, List<byte[]> fragments, DistributedWriteCommitContext context) {
        if (!intent.queryId().equals(context.executionId())
                || !intent.commitFingerprint().equals(context.commitFingerprint())
                || !intent.tenantId().equals(context.tenantId())
                || !intent.principal().equals(context.principal())
                || !intent.authorizationReceipt().equals(context.authorizationReceipt())
                || intent.baseSnapshotId() != context.baseSnapshotId()
                || !Arrays.equals(intent.writeOutputBinding(), context.writeOutputBinding())
                || !sameFragments(intent.fragments(), fragments)) {
            throw new IllegalArgumentException("Publication differs from durable intent");
        }
    }

    static void validateOutput(WriteCommitEntry intent, ConnectorOutputTableHandle output, String catalogName) {
        String target = output.targetTable().orElseThrow(
                () -> new IllegalArgumentException("Native output requires a target table")).toString();
        long base = output.writeBaseSnapshotId().orElseThrow(
                () -> new IllegalArgumentException("Native output requires its original base snapshot"));
        if (!intent.catalogName().equals(catalogName) || !intent.tableName().equals(target)
                || !intent.writeMode().equals(output.writeMode()) || intent.baseSnapshotId() != base) {
            throw new IllegalArgumentException("Native output identity differs from durable intent");
        }
        NativeWriteAllocation allocation = output.nativeWriteAllocation().orElseThrow(
                () -> new IllegalArgumentException("Native output requires its original allocation"));
        try {
            WriteOutputBinding binding = WriteOutputBinding.parseFrom(intent.writeOutputBinding());
            if (!binding.hasLance()) {
                throw new IllegalArgumentException("Durable Native output binding is missing");
            }
            validateAllocation(allocation, binding.getLance());
            if (allocation.operation().updatesStableRows()) {
                requireStableMutationOutput(binding.getLance(), output);
            }
            var originalInput = output.nativeOriginalArrowInputAllocation();
            if (originalInput.isPresent() != binding.getLance().hasOriginalInputAllocation()
                    || binding.getLance().hasOriginalInputTask()
                    || (originalInput.isPresent()
                            && !OriginalArrowInputAllocationCodec.matchesConnectorAllocation(
                                    originalInput.orElseThrow(), binding.getLance()))) {
                throw new IllegalArgumentException("Original Native input differs from its durable write intent");
            }
            var acceptedBase = output.acceptedWriteBaseSnapshot();
            if ((base > 0) != acceptedBase.isPresent()
                    || binding.getLance().hasBaseSnapshot() != acceptedBase.isPresent()
                    || (acceptedBase.isPresent() && !(output.acceptedWriteBaseExtent()
                            ? org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(
                                    acceptedBase.orElseThrow(), binding.getLance().getCatalog())
                            : org.pangrova.protocol.source.SourceSnapshotCodec.encode(
                                    acceptedBase.orElseThrow(), binding.getLance().getCatalog()))
                            .equals(binding.getLance().getBaseSnapshot()))) {
                throw new IllegalArgumentException("Native output accepted base differs from durable intent");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Durable Native output binding is malformed", malformed);
        }
    }

    /** A durable row mutation must never fall through to the generic Dataset preparation route. */
    static void requireStableMutationOutput(LanceWriteBinding binding, ConnectorOutputTableHandle output) {
        LanceOrdinaryFilePlan.requireConnectorProfile(binding, output);
        if (!binding.hasOrdinaryFile() || binding.hasOriginalInputAllocation() || binding.hasOriginalInputTask()
                || !LanceOrdinaryFilePlan.matchesMode(binding, output.writeMode())
                || !binding.getOrdinaryFile().equals(LanceOrdinaryFilePlan.template(
                        output.nativeDatasetFileLimits().orElseThrow(), binding,
                        output.nativeDatasetFileBaseRevision()))) {
            throw new IllegalArgumentException("Stable row mutation differs from its ordinary file allocation");
        }
    }

    private static void validateAllocation(NativeWriteAllocation allocation, LanceWriteBinding binding) {
        validateTransaction(allocation, binding);
        requireSha256(binding.getSchemaFenceSha256());
        if (!Arrays.equals(allocation.schemaFenceSha256(), binding.getSchemaFenceSha256().getDigest().toByteArray())
                || !allocation.stagingPrefix().equals(binding.getAllocationStagingPrefix())
                || !allocation.generation().equals(binding.getGeneration())
                || !allocation.writeColumnNames().equals(binding.getWriteColumnNamesList())) {
            throw new IllegalArgumentException("Native output allocation differs from durable intent");
        }
    }

    private static void validateTransaction(NativeWriteAllocation allocation, LanceWriteBinding binding) {
        if (!allocation.datasetUri().equals(binding.getDatasetUri())
                || !LanceWriteOperationCodec.matches(allocation.operation(), binding.getOperation())
                || allocation.readVersion() != binding.getExpectedReadVersion()
                || !allocation.writeId().equals(binding.getWriteId())) {
            throw new IllegalArgumentException("Native output transaction differs from durable intent");
        }
    }

    private static boolean sameFragments(List<byte[]> left, List<byte[]> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int index = 0; index < left.size(); index++) {
            if (!Arrays.equals(left.get(index), right.get(index))) {
                return false;
            }
        }
        return true;
    }

    private static void requireOwner(WriteCommitFencer fencer, ExecutionAnchor anchor, String executionId) {
        if (!anchor.executionId().equals(executionId) || anchor.expiresAt().toEpochMilli() <= System.currentTimeMillis()
                || !fencer.isCurrent(executionId, anchor.fencingToken())) {
            throw new SecurityException("Native publication owner is stale");
        }
    }

    record PreparationPage(PreparedSourcePublication publication, SourceObjectPage objects) {}

    static PreparationPage decodePreparation(
            RuntimeCommandResponse response, String fingerprint, CatalogExecutionBinding catalog) {
        try {
            var result = response.getPayload().unpack(PrepareDistributedWriteResult.class);
            return SourcePreparationReceipt.decode(result, fingerprint, catalog)
                    .map(page -> new PreparationPage(page.publication(), page.objects())).orElse(null);
        } catch (com.google.protobuf.InvalidProtocolBufferException | IllegalArgumentException malformed) {
            throw new NativeDatasetControlRpcException("Native preparation response is unconfirmed", malformed);
        }
    }

    private static void requireSamePreparation(PreparedSourcePublication first, PreparedSourcePublication next) {
        SourcePreparationReceipt.requireSamePublication(first, next);
    }

    private SecurityContext security(ConnectorSession session) {
        return security(catalog, session);
    }

    private static SecurityContext security(CatalogDescriptor catalog, ConnectorSession session) {
        String tenant = session.getProperties().get("tenant_id");
        if (tenant == null || tenant.isBlank() || session.getUser() == null || session.getUser().isBlank()
                || !session.getCatalog().equals(java.util.Optional.of(catalog.name()))
                || (!catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(tenant))) {
            throw new SecurityException("Native metadata catalog tenant is unauthorized");
        }
        return SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(session.getUser())
                .setPolicyContextHash(session.getProperties().getOrDefault("pangrova.policy_context_hash", "")).build();
    }

    private CatalogExecutionBinding catalogBinding() {
        return CatalogExecutionBindingFactory.from(catalog);
    }

    private URI endpoint() {
        return endpoint(Set.of());
    }

    private URI endpoint(Set<WorkerExecutionIdentity> stagedBy) {
        // Successful fragment receipts provide fresher liveness evidence than the heartbeat registry.
        WorkerInfo worker = dependencies.workers().get().stream()
                .min(Comparator.<WorkerInfo, Boolean>comparing(candidate -> candidate.workerExecutionIdentity() == null
                        || !stagedBy.contains(candidate.workerExecutionIdentity().toProto()))
                        .thenComparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        return workerEndpoint(worker);
    }

    private URI blobStageEndpoint(long inputBytes) {
        return selectBlobStageProducer(dependencies.workers().get(), inputBytes);
    }

    /** Native holds all elected Arrow object leases together until the SDK has consumed the stream. */
    static URI selectBlobStageProducer(List<WorkerInfo> workers, long inputBytes) {
        if (inputBytes <= 0) throw new IllegalArgumentException("Missing elected Blob stage input bytes");
        // WorkerInfo admits positive capacity only with validated immutable materialization readiness.
        var producer = workers.stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE)
                .filter(worker -> worker.capabilityInventory().getImmutableArtifactCacheCapacityBytes() >= inputBytes)
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .map(WorkerNativeDatasetControl::workerEndpoint)
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
        // Preflight only. Member verification and candidate observation reselect from the live registry.
        selectIndependentObserverWorker(workers, producer);
        return producer;
    }

    /** Independent candidate observations use another active registered process. */
    private URI independentObservationEndpoint(URI producer) {
        return selectIndependentObserver(dependencies.workers().get(), producer);
    }

    private LanceBlobStageDispatcher.ObserverTarget independentObservationTarget(URI producer) {
        var target = selectIndependentObserverWorker(dependencies.workers().get().stream()
                .filter(worker -> worker.workerExecutionIdentity() != null).toList(), producer);
        return new LanceBlobStageDispatcher.ObserverTarget(workerEndpoint(target),
                target.workerExecutionIdentity().toProto());
    }

    static URI selectIndependentObserver(List<WorkerInfo> workers, URI producer) {
        return workerEndpoint(selectIndependentObserverWorker(workers, producer));
    }

    private static WorkerInfo selectIndependentObserverWorker(List<WorkerInfo> workers, URI producer) {
        var producerIdentities = workers.stream().filter(worker -> workerEndpoint(worker).equals(producer))
                .map(WorkerInfo::workerExecutionIdentity).collect(Collectors.toUnmodifiableSet());
        return workers.stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE)
                .filter(worker -> !workerEndpoint(worker).equals(producer))
                .filter(worker -> !producerIdentities.contains(worker.workerExecutionIdentity()))
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    /** Calls only this enrolled process and the existing metadata control RPC; no storage binding is attached. */
    public static org.pangrova.protocol.v2.DatasetScanPartitionsResult protectedManifestPage(NativeDatasetControlClient client,
            WorkerInfo worker,org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        org.pangrova.protocol.catalog.ProtectedLanceManifestContract.require(request,true);
        return manifestOnlyPage(client,worker,request);
    }
    public static org.pangrova.protocol.v2.DatasetScanPartitionsResult ordinaryScalarManifestPage(NativeDatasetControlClient client,
            WorkerInfo worker,org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        org.pangrova.protocol.catalog.LanceScalarManifestContract.require(request,true);
        return manifestOnlyPage(client,worker,request);
    }
    public static org.pangrova.protocol.v2.DatasetScanPartitionsResult qualityManifestPage(NativeDatasetControlClient client,
            WorkerInfo worker,org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        org.pangrova.protocol.catalog.LanceQualityManifestContract.require(request,true);
        return manifestOnlyPage(client,worker,request);
    }
    private static org.pangrova.protocol.v2.DatasetScanPartitionsResult manifestOnlyPage(NativeDatasetControlClient client,
            WorkerInfo worker,org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        var response=client.call(workerEndpoint(worker),command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS,request),
                request.getDeadlineEpochMs());
        if(!response.getSuccess())throw new IllegalStateException("Protected metadata Worker rejected the exact request");
        try {return response.getPayload().unpack(org.pangrova.protocol.v2.DatasetScanPartitionsResult.class);}
        catch(com.google.protobuf.InvalidProtocolBufferException invalid){throw new IllegalStateException("Invalid protected SDK observation",invalid);}
    }

    static URI workerEndpoint(WorkerInfo worker) {
        try {
            return new URI("http", null, worker.host(), worker.httpPort(), "/v1/native-dataset/control", null, null);
        } catch (java.net.URISyntaxException invalid) {
            throw new IllegalArgumentException("Invalid registered Worker endpoint", invalid);
        }
    }

    static RuntimeCommand command(RuntimeCommandType type, com.google.protobuf.Message payload) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setCommandType(type)
                .setPayload(Any.pack(payload)).build();
    }
    private static long deadline() {
        return Math.addExact(System.currentTimeMillis(), REQUEST_TIMEOUT_MS);
    }

    private static void requireSha256(Checksum digest) {
        if (!digest.getUnknownFields().asMap().isEmpty()
                || digest.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || digest.getDigest().size() != 32) {
            throw new IllegalArgumentException("Native metadata requires exact SHA-256 evidence");
        }
    }

}
