package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.MetaDeploymentOptions;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.server.bootstrap.MetaEnrollmentReadiness;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.common.lifecycle.ProcessShutdown;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.VerifiedRealtimeDeployment;
import org.pangrova.server.bootstrap.VerifiedSdkWriteDeployment;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.dataset.NativeRealtimeHistoryControl;
import org.pangrova.protocol.catalog.LanceOssBlobReadQualification;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Process entry point for the Pangrova Worker.
 *
 * <p>Loads configuration through the {@link PangrovaConfiguration} pipeline:</p>
 * <ol>
 *   <li>{@code --config path/to/file.yml} CLI arg → YAML file merged with classpath defaults</li>
 *   <li>{@code PANGROVA_*} environment variable overrides</li>
 *   <li>Classpath default {@code worker.yml}</li>
 *   <li>{@link org.pangrova.config.ConfigOption#defaultValue()} fallback</li>
 * </ol>
 *
 * <p>If no {@code --config} argument is provided, defaults are used.</p>
 */
public final class PangrovaWorkerMain {

    private static final Logger LOG = LoggerFactory.getLogger(PangrovaWorkerMain.class);
    private static final String CLASSPATH_DEFAULT = "worker.yml";

    private PangrovaWorkerMain() {}

    static java.util.Optional<WorkerCatalogRuntime.OriginalIcebergRole> readIcebergWriter(String[] args, java.nio.file.Path workerArtifact)
            throws java.io.IOException, java.security.GeneralSecurityException {
        return VerifiedSdkWriteDeployment.worker(OriginalSdkWriter.ICEBERG_112, args, workerArtifact)
                .map(role -> new WorkerCatalogRuntime.OriginalIcebergRole(
                        role.drafts(), 1024L * 1024 * 1024, role.qualification()));
    }

    /** Worker process entry point. */
    public static void main(String[] args) {
        try {
            PangrovaConfiguration pangrovaConfig = ServerConfigurationLoader.load(args, CLASSPATH_DEFAULT);
            WorkerBootstrapConfig config = buildBootstrapConfig(pangrovaConfig);
            validateProductionConfig(config);
            var workerArtifact = VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class);
            var history = VerifiedRealtimeDeployment.workerHistory(args, workerArtifact);
            var paimonRelease = VerifiedSdkWriteDeployment.worker(OriginalSdkWriter.PAIMON_211, args, workerArtifact);
            var privateSource = PrivatePaimonWorkerDeployment.load(args, paimonRelease);
            var paimon = paimonRelease.map(role -> new org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole(
                    role.drafts(), 1024L * 1024 * 1024, role.qualification(), privateSource));
            var iceberg = readIcebergWriter(args, workerArtifact);
            var lancePlanner = LancePlanningReleaseDeployment.load(args);
            var lanceFinalizer = LanceFinalizationReleaseDeployment.loadConfigured(args, pangrovaConfig);
            var exactStage = FrozenStageWorkerReleaseDeployment.load(args, pangrovaConfig, config.fileStorageConfig());
            var retainedStageFile = RetainedStageFileWorkerReleaseDeployment.load(
                    args, pangrovaConfig, config.fileStorageConfig());
            var nativeIndexWrite = WorkerNativeIndexOutputDeployment.load(args, config.workerId());
            var generatedValuesWrite = WorkerGeneratedValuesOutputDeployment.load(args, config.workerId());
            var nativeIndexRead = WorkerNativeIndexReadDeployment.load(args, config.workerId());
            var generatedValuesRead = WorkerGeneratedValuesReadDeployment.load(args, config.workerId());
            var generatedInputWitness = WorkerGeneratedInputWitnessDeployment.load(args, config.workerId());
            var generatedInputWitnessVersioned = WorkerGeneratedInputWitnessVersionedDeployment.load(
                    args, config.workerId());
            org.pangrova.server.bootstrap.GeneratedInputWitnessVersionedDeployment.requireExclusivePrivateMode(
                    generatedInputWitness.isPresent(), generatedInputWitnessVersioned.isPresent());
            WorkerBootstrap bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
            var shutdown = new ProcessShutdown();
            try {
                Runtime.getRuntime().addShutdownHook(new Thread(shutdown, "worker-shutdown"));
                var datasets = WorkerDatasetReleaseDeployment.loadForStartup(args,
                        bootstrap::prepareLocalAdmissionIdentity);
                installConfiguredRoles(pangrovaConfig, bootstrap, paimon,
                        iceberg, history, datasets.retainedBlob(),
                        datasets.indexRoles(config.workerId()), datasets.paimonLogical(),
                        exactStage.map(TrustedFrozenStageReadWorkerRelease.Enrollment::preparation),
                        new QualifiedLanceCatalogRoles(datasets.lanceSelected(),
                                lancePlanner.map(deployment -> deployment.bind(bootstrap)), lanceFinalizer));
                var mutationKey = VerifiedRoleDeployment.argument(args, "--lance-oss-stable-mutation-trust-key");
                var mutationManifest = VerifiedRoleDeployment.argument(args, "--lance-oss-stable-mutation-release");
                if (mutationKey.isPresent() || mutationManifest.isPresent()) {
                    var selected = datasets.lanceSelected().orElseThrow();
                    var coordinator = VerifiedRoleDeployment.argument(args, "--dataset-coordinator-artifact")
                            .orElseThrow();
                    var verified = VerifiedRoleDeployment.verifiedLanceOssStableMutationWorker(
                            mutationKey.orElseThrow(), mutationManifest.orElseThrow(), coordinator, workerArtifact);
                    if (!selected.acceptance().release().equals(verified.acceptance().release())
                            || !selected.observedArtifacts().equals(verified.observedArtifacts())) {
                        throw new IllegalArgumentException("Original OSS mutation and reader releases differ");
                    }
                    bootstrap.installQualifiedOriginalOssMutation(
                            new org.pangrova.protocol.catalog.LanceOssStableMutationQualification(
                                    verified.acceptance().cohorts(), verified.observedArtifacts().inventorySha256()));
                }
                datasets.blobFlightEnrollment(config.workerId())
                        .ifPresent(bootstrap::installQualifiedRetainedBlobFlight);
                WorkerBlobExtentReleaseDeployment.load(args, workerArtifact)
                        .ifPresent(bootstrap::installQualifiedBlobExtent);
                datasets.tensorEnrollment().ifPresent(bootstrap::installQualifiedOriginalOssTensorRead);
                VerifiedRoleDeployment.icebergOssGeneratedSourceWorker(args, workerArtifact)
                        .ifPresent(bootstrap::installQualifiedIcebergOssGeneratedSource);
                datasets.typedOssTargetEnrollment(config.workerId())
                        .ifPresent(bootstrap::installQualifiedTypedOssTarget);
                exactStage.ifPresent(role -> role.install(bootstrap));
                retainedStageFile.ifPresent(bootstrap::installQualifiedRetainedStageFileRead);
                datasets.paimonSnapshotHistory().map(PangrovaWorkerMain::paimonSnapshotHistoryQualification)
                        .ifPresent(bootstrap::installQualifiedPaimonSnapshotHistory);
                datasets.icebergEqualityRead().map(PangrovaWorkerMain::icebergEqualityReadQualification)
                        .ifPresent(bootstrap::installQualifiedIcebergEqualityRead);
                datasets.externalLanceRead().map(role -> org.pangrova.protocol.catalog.ExternalLanceReadQualification
                        .decode(role.externalLanceReadReport(), role.acceptance().cohorts(),
                                role.acceptance().acceptanceSha256(), role.observedArtifacts().inventorySha256()))
                        .ifPresent(bootstrap::installQualifiedExternalLanceRead);
                datasets.externalPaimonRead().map(role -> org.pangrova.protocol.catalog.ExternalPaimonReadQualification
                        .decode(role.externalPaimonReadReport(), role.acceptance().cohorts(),
                                role.acceptance().acceptanceSha256(), role.observedArtifacts().inventorySha256()))
                        .ifPresent(bootstrap::installQualifiedExternalPaimonRead);
                datasets.icebergMixedRead().map(PangrovaWorkerMain::icebergMixedReadQualification)
                        .ifPresent(bootstrap::installQualifiedIcebergMixedRead);
                nativeIndexWrite.ifPresent(bootstrap::installQualifiedNativeIndexWrite);
                generatedValuesWrite.ifPresent(bootstrap::installQualifiedGeneratedValuesWrite);
                nativeIndexRead.ifPresent(bootstrap::installQualifiedNativeIndexRead);
                generatedValuesRead.ifPresent(bootstrap::installQualifiedGeneratedValuesRead);
                generatedInputWitness.ifPresent(bootstrap::installQualifiedGeneratedInputWitness);
                generatedInputWitnessVersioned.ifPresent(bootstrap::installQualifiedGeneratedInputWitnessVersioned);
                bootstrap.start();
                shutdown.started(bootstrap::shutdownForProcessExit);
            } catch (Exception | Error failure) {
                shutdown.failed(failure, bootstrap::shutdownForProcessExit);
                throw failure;
            }
            LOG.info("event=worker_process_started workerId={}", config.workerId());
            try {
                bootstrap.awaitShutdown();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                shutdown.run();
            }
        } catch (Exception e) {
            LOG.error("event=worker_startup_failed error={}", e.getMessage(), e);
            System.exit(1);
        }
    }

    /** Install from independently verified release evidence, not from a task or environment boolean. */
    @org.pangrova.common.api.annotation.Internal
    public static void installVerifiedNativeIndexWrite(WorkerBootstrap bootstrap, String workerId,
            TrustedReleaseEvidence.VerifiedRole release,
            org.pangrova.server.bootstrap.NativeIndexOutputConfiguration configuration) {
        bootstrap.installQualifiedNativeIndexWrite(
                WorkerNativeIndexOutputDeployment.enrollment(workerId, release, configuration));
    }

    /** The standard role composition also accepts an independently verified Paimon Worker role. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, java.util.Optional.empty());
    }

    /** Trusted composition supplies each original SDK role independently; ordinary startup supplies neither. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg, java.util.Optional.empty());
    }

    /** The independently accepted read-only history role uses the original registered Worker owner. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, java.util.Optional.empty());
    }

    /** Independently accepted read roles are installed only by this trusted Worker composition. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance, TrustedOfficialIndexWorkerRelease.unavailable());
    }

    /** Explicit trusted release composition retaining every independent original read and index owner. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            TrustedOfficialIndexWorkerRelease officialIndex) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance, officialIndex, java.util.Optional.empty());
    }

    /** Ordinary startup never supplies the independent original OSS Paimon logical release. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance, officialIndex, paimonOssLogicalReadAcceptance,
                java.util.Optional.empty());
    }

    /** The trusted deployment owner may install a separately accepted exact-only FILE preparation host. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> exactStageAcceptance) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg, realtimeHistoryAcceptance,
                ossBlobReadAcceptance, officialIndex, paimonOssLogicalReadAcceptance, exactStageAcceptance,
                java.util.Optional.empty());
    }

    /** Installs the independent selected OSS Dataset role only through verified same-release evidence. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> exactStageAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> selectedOssAcceptance) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg, realtimeHistoryAcceptance,
                ossBlobReadAcceptance, officialIndex, paimonOssLogicalReadAcceptance, exactStageAcceptance,
                new QualifiedLanceCatalogRoles(selectedOssAcceptance, java.util.Optional.empty()));
    }

    /** Installs independently accepted Lance planning along the same Worker startup path. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> exactStageAcceptance,
            QualifiedLanceCatalogRoles lanceCatalogRoles) {
        installMembership(configuration, bootstrap);
        var selectedOssAcceptance = lanceCatalogRoles.selectedOss();
        var lancePlanner = lanceCatalogRoles.lancePlanner();
        var lanceFinalization = lanceCatalogRoles.lanceFinalization();
        var selectedOss = selectedOssAcceptance.map(PangrovaWorkerMain::lanceOssSelectedPartitionProof);
        var exactStage = exactStageAcceptance.map(verified -> new ExactStagePreparationQualification(
                verified.exactStageBackendSha256(), verified.acceptance().acceptanceSha256(),
                verified.observedArtifacts().inventorySha256()));
        var paimonOssRead = paimonOssLogicalReadAcceptance.map(PangrovaWorkerMain::paimonOssLogicalReadQualification);
        var realtimeHistory = realtimeHistoryAcceptance.map(PangrovaWorkerMain::realtimeHistoryQualification);
        var ossBlobWorker = ossBlobReadAcceptance.map(
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment::retainedBlobWorkerId);
        var officialQualifications = officialIndex.qualifications();
        var scalarQualification = officialIndex.scalarQualification();
        var scalarReadQualification = officialIndex.scalarReadQualification();
        var proofs = java.util.stream.Stream.concat(
                java.util.stream.Stream.of(realtimeHistoryAcceptance, ossBlobReadAcceptance,
                                paimonOssLogicalReadAcceptance, exactStageAcceptance, selectedOssAcceptance,
                                lancePlanner.map(role -> role.release().verified()),
                                lanceFinalization.map(role -> role.release().verified()))
                        .flatMap(java.util.Optional::stream), officialIndex.proofs().stream()).toList();
        if (!proofs.isEmpty()) proofs.forEach(proof -> requireSameWorkerRelease(proofs.get(0), proof));
        if (originalPaimon.isPresent() || originalIceberg.isPresent()) {
            bootstrap.installQualifiedOriginalSdkCatalogRuntime(originalPaimon, originalIceberg);
        } else {
            bootstrap.installProductionCatalogRuntime();
        }
        WorkerCompactionRuntimeBootstrap.install(configuration, bootstrap, lancePlanner, lanceFinalization);
        installMaterializationReader(configuration, bootstrap);
        CdcWorkerRuntimeBootstrap.install(configuration, bootstrap);
        realtimeHistory.ifPresent(bootstrap::installQualifiedRealtimeHistoryRead);
        ossBlobReadAcceptance.ifPresent(verified -> bootstrap.installQualifiedOriginalOssBlobRead(
                ossBlobWorker.orElseThrow(), ossBlobReadQualification(verified)));
        paimonOssRead.ifPresent(bootstrap::installQualifiedPaimonOssLogicalRead);
        exactStage.ifPresent(bootstrap::installQualifiedExactStagePreparation);
        selectedOss.ifPresent(bootstrap::installQualifiedOriginalOssSelectedRead);
        if (!officialQualifications.isEmpty()) {
            bootstrap.installQualifiedOfficialIndex(officialIndex.searchWorkerId(), officialQualifications);
        }
        scalarQualification.ifPresent(role -> bootstrap.installQualifiedScalarIndex(
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarWorkerId(
                        officialIndex.scalar().orElseThrow()), role));
        scalarReadQualification.ifPresent(role -> bootstrap.installQualifiedScalarIndexRead(
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarReadWorkerId(
                        officialIndex.scalarRead().orElseThrow()), role));
    }

    /** Dedicated original read-only Native proof namespace; no catalog or write-provider fallback. */
    private static void installMaterializationReader(PangrovaConfiguration configuration, WorkerBootstrap bootstrap) {
        if (bootstrap.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs) {
            bootstrap.installMaterializationEmptyVerifier(new WorkerMaterializationEmptyVerifier(catalogs));
        }
        if (configuration.toMap().keySet().stream().noneMatch(key -> key.startsWith("meta.native-proof-reader.storage."))) {
            return;
        }
        if (!(bootstrap.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("No original Native catalog runtime for materialization reads");
        }
        var root = org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.read(configuration,
                org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER);
        var provider = org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(root.profile());
        boolean retained = false;
        try {
            var archive = new org.pangrova.server.bootstrap.IcebergMembershipArchiveReader(
                    root, provider, 64L * 1024 * 1024 * 1024);
            bootstrap.installMaterializationReadRole(new WorkerMaterializationReadVerifier(catalogs, archive), provider);
            retained = true;
        } finally {
            if (!retained) provider.close();
        }
    }

    static void installMembership(PangrovaConfiguration configuration, WorkerBootstrap bootstrap) {
        var membership = MetaDeploymentSettings.selectWorker(configuration).orElseThrow(
                () -> new IllegalArgumentException("Worker requires meta.client.host"));
        Path ready = workerEnrollmentDirectory(configuration);
        validateInternalSecret(configuration.getString(WorkerOptions.INTERNAL_AUTH_SECRET));
        var frameLocation = configuration.toMap().keySet().stream().anyMatch(key -> key.startsWith("meta.source-frame-provider.storage."))
                ? org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.read(configuration,
                        org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.Purpose.SOURCE_FRAME_PROVIDER)
                : null;
        bootstrap.configureMetaMembership(process -> {
            awaitWorkerEnrollment(ready, process.identity(), membership.leafSha256());
            return new WorkerMetaMembership(membership, process, frameLocation);
        });
        LOG.info("event=worker_membership_selected type=MetaServer workerId={}",
                configuration.getString(WorkerOptions.WORKER_ID));
    }

    private static Path workerEnrollmentDirectory(PangrovaConfiguration configuration) {
        var option = MetaDeploymentOptions.WORKER_ENROLLMENT_READY_DIRECTORY;
        String value = configuration.getString(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing explicit " + option.key());
        }
        Path directory = Path.of(value).toAbsolutePath();
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("Missing Worker enrollment directory for " + option.key());
        }
        return directory;
    }

    private static void awaitWorkerEnrollment(Path directory, ProcessIncarnationStore.Identity identity,
            String leafSha256) {
        try {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted before Worker Meta enrollment");
            }
            MetaEnrollmentReadiness.await(directory, identity, leafSha256, Duration.ofMinutes(10));
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Worker stopped while confirming Meta enrollment");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Worker Meta enrollment interrupted", interrupted);
        } catch (IOException failure) {
            throw new IllegalStateException("Worker Meta enrollment synchronization failed", failure);
        }
    }

    /** Optional same-release catalog installations that never activate from defaults. */
    @org.pangrova.common.api.annotation.Internal
    public record QualifiedLanceCatalogRoles(java.util.Optional<TrustedReleaseEvidence.VerifiedRole> selectedOss,
            java.util.Optional<LanceRecordedPlanningWorkerRole> lancePlanner,
            java.util.Optional<LanceFinalizationWorkerRole> lanceFinalization) {
        /** Retains existing recorded planner and selected-read configuration. */
        public QualifiedLanceCatalogRoles(java.util.Optional<TrustedReleaseEvidence.VerifiedRole> selectedOss,
                java.util.Optional<LanceRecordedPlanningWorkerRole> lancePlanner) {
            this(selectedOss, lancePlanner, java.util.Optional.empty());
        }

        public QualifiedLanceCatalogRoles {
            java.util.Objects.requireNonNull(selectedOss);
            java.util.Objects.requireNonNull(lancePlanner);
            java.util.Objects.requireNonNull(lanceFinalization);
        }
    }

    /** Creates the typed equality read profile from the original signed Worker evidence. */
    static org.pangrova.protocol.catalog.IcebergEqualityReadQualification icebergEqualityReadQualification(
            org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole role) {
        var proof = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.icebergEqualityEvidence(role);
        return org.pangrova.protocol.catalog.IcebergEqualityReadQualification.v1(proof.acceptance().cohorts(),
                proof.acceptance().acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }

    static org.pangrova.protocol.catalog.IcebergMixedReadQualification icebergMixedReadQualification(
            TrustedReleaseEvidence.VerifiedRole proof) {
        if (proof.acceptance().role() != TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ) {
            throw new IllegalArgumentException("Expected independent retained Iceberg mixed READ acceptance");
        }
        return new org.pangrova.protocol.catalog.IcebergMixedReadQualification(proof.acceptance().cohorts(),
                proof.acceptance().acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }

    /** Maps only independent verified OSS selected evidence to the existing Worker admission. */
    static org.pangrova.protocol.catalog.LanceOssSelectedReadQualification lanceOssSelectedPartitionProof(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ) {
            throw new IllegalArgumentException("Expected independent Lance OSS selected partition acceptance");
        }
        return new org.pangrova.protocol.catalog.LanceOssSelectedReadQualification(
                acceptance.cohorts(), acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    static PaimonSnapshotHistoryQualification paimonSnapshotHistoryQualification(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY) {
            throw new IllegalArgumentException("Expected independent Paimon snapshot history acceptance");
        }
        return new PaimonSnapshotHistoryQualification(acceptance.cohorts(),
                verified.observedArtifacts().inventorySha256());
    }

    static org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification paimonOssLogicalReadQualification(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ) {
            throw new IllegalArgumentException("Expected independent original Paimon OSS logical read acceptance");
        }
        return new org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification(acceptance.cohorts(),
                acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    static LanceOssBlobReadQualification ossBlobReadQualification(TrustedReleaseEvidence.VerifiedRole verified) {
        org.pangrova.server.bootstrap.VerifiedDatasetDeployment.retainedBlobWorkerId(verified);
        var acceptance = verified.acceptance();
        return new LanceOssBlobReadQualification(acceptance.acceptanceSha256(),
                verified.observedArtifacts().inventorySha256());
    }

    private static void requireSameWorkerRelease(TrustedReleaseEvidence.VerifiedRole first,
            TrustedReleaseEvidence.VerifiedRole next) {
        var left = first.observedArtifacts();
        var right = next.observedArtifacts();
        if (!first.acceptance().release().equals(next.acceptance().release())
                || !Sha256Digests.equalSha256(left.workerSha256(), right.workerSha256())
                || !Sha256Digests.equalSha256(left.nativeSha256(), right.nativeSha256())
                || !Sha256Digests.equalSha256(left.inventorySha256(), right.inventorySha256())) {
            throw new IllegalArgumentException("Read roles require the same observed Worker release");
        }
    }

    static NativeRealtimeHistoryControl.Qualification realtimeHistoryQualification(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.REALTIME_HISTORY_READ
                || !acceptance.cohorts().equals(java.util.Set.of("S3"))) {
            throw new IllegalArgumentException("Expected independent original S3 history-read acceptance");
        }
        // The existing Worker owner checks the actual advertised inventory before it can admit work.
        return new NativeRealtimeHistoryControl.Qualification(
                acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    static void validateProductionConfig(WorkerBootstrapConfig config) {
        if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()) {
            throw new IllegalStateException("Production Worker requires worker.coordinator-url");
        }
        validateInternalSecret(config.internalAuthSecret());
    }

    private static void validateInternalSecret(String secret) {
        if (secret == null || secret.getBytes(java.nio.charset.StandardCharsets.UTF_8).length < 32) {
            throw new IllegalStateException(
                    "Production Worker requires an internal auth secret of at least 32 bytes");
        }
    }

    static WorkerBootstrapConfig buildBootstrapConfig(PangrovaConfiguration config) {
        return WorkerConfiguration.from(config, config.getString(WorkerOptions.COORDINATOR_URL));
    }
}
