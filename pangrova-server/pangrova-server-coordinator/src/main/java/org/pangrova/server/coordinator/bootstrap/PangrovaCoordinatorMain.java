package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.observability.sdk.config.ObservabilityConfig;

import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;

import java.nio.file.Path;
import java.util.Locale;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.ConfigValidator;
import org.pangrova.config.constants.CoordinatorOptions;
import org.pangrova.config.constants.MetaDeploymentOptions;
import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.VerifiedRealtimeDeployment;
import org.pangrova.server.bootstrap.VerifiedSdkWriteDeployment;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.protocol.catalog.LanceGeneratedSourceQualification;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Process entry point for the Pangrova Coordinator.
 *
 * <p>Loads configuration through the {@link PangrovaConfiguration} pipeline:</p>
 * <ol>
 *   <li>{@code --config path/to/file.yml} CLI arg → YAML file merged with classpath defaults</li>
 *   <li>{@code PANGROVA_*} environment variable overrides</li>
 *   <li>Classpath default {@code coordinator.yml}</li>
 *   <li>{@link org.pangrova.config.ConfigOption#defaultValue()} fallback</li>
 * </ol>
 *
 * <p>If no {@code --config} argument is provided, defaults are used. Per R1.3, all feature
 * flags default to {@code true} except {@code security.enabled} which defaults to {@code false}.</p>
 */
public final class PangrovaCoordinatorMain {
    private static final int MAX_TCP_PORT = 65535;

    private static final Logger LOG = LoggerFactory.getLogger(PangrovaCoordinatorMain.class);
    private static final String CLASSPATH_DEFAULT = "coordinator.yml";

    private PangrovaCoordinatorMain() {}

    static TrustedCoordinatorRelease loadRelease(String[] args, Path coordinator)
            throws java.io.IOException, java.security.GeneralSecurityException, java.net.URISyntaxException {
        var datasets = DatasetReleaseDeployment.load(args);
        var roles = VerifiedRealtimeDeployment.coordinator(args, coordinator);
        var initialization = java.util.Optional.ofNullable(roles.get(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION));
        var events = new TrustedRealtimeEventRelease(
                initialization.filter(role -> role.acceptance().cohorts().contains("S3")),
                initialization.filter(role -> role.acceptance().cohorts().contains("OSS")),
                java.util.Optional.ofNullable(roles.get(TrustedReleaseRole.REALTIME_EVENT_PUBLICATION)));
        var exactStage = CoordinatorExactStageReleaseDeployment.load(args, coordinator);
        return new TrustedCoordinatorRelease(java.util.Optional.empty(), datasets,
                java.util.Optional.ofNullable(roles.get(TrustedReleaseRole.REALTIME_HISTORY_READ)), events,
                java.util.Optional.empty(), TrustedExternalLanceRegistration.load(args, coordinator),
                TrustedExternalTableMetadataRelease.load(args, coordinator), exactStage);
    }

    /** Starts the coordinator from its command-line configuration. */
    public static void main(String[] args) {
        try {
            PangrovaConfiguration pangrovaConfig = ServerConfigurationLoader.load(args, CLASSPATH_DEFAULT);
            coordinatorValidator().validate(pangrovaConfig);
            CoordinatorBootstrapConfig config = buildBootstrapConfig(pangrovaConfig);
            validateProductionInternalAuth(config);
            logSecurityPosture(pangrovaConfig);
            var coordinatorArtifact = VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class);
            var release = loadRelease(args, coordinatorArtifact);
            var paimon = VerifiedSdkWriteDeployment.coordinator(
                    OriginalSdkWriter.PAIMON_211, args, coordinatorArtifact)
                    .map(role -> new PaimonOriginalSdkWriteDeployment(role.qualification()::supports, role.drafts()));
            var iceberg = VerifiedSdkWriteDeployment.coordinator(
                    OriginalSdkWriter.ICEBERG_112, args, coordinatorArtifact)
                    .map(role -> new IcebergOriginalSdkWriteDeployment(role.qualification()::supports,
                            role.drafts(), 1024L * 1024 * 1024));
            CoordinatorBootstrap bootstrap = configuredBootstrap(pangrovaConfig, config, paimon, iceberg, release);
            var localWitness = CoordinatorGeneratedInputWitnessDeployment.load(args, coordinatorArtifact);
            var versionedWitness = CoordinatorGeneratedInputWitnessVersionedDeployment.load(args, coordinatorArtifact);
            org.pangrova.server.bootstrap.GeneratedInputWitnessVersionedDeployment.requireExclusivePrivateMode(
                    localWitness.isPresent(), versionedWitness.isPresent());
            localWitness.ifPresent(bootstrap::configureGeneratedInputWitness);
            versionedWitness.ifPresent(bootstrap::configureGeneratedInputWitness);
            DatasetReleaseDeployment.loadBlobFlight(args,
                    VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class), release.datasets())
                    .ifPresent(bootstrap::configureBlobFlight);
            release.datasets().publicOssBlobRead().ifPresent(bootstrap::configureOssBlobRest);
            release.datasets().publicOssBlobFlight().ifPresent(bootstrap::configureOssBlobFlight);
            DatasetReleaseDeployment.loadOssTensor(args, coordinatorArtifact, release.datasets())
                    .ifPresent(bootstrap::configureOssTensor);
            configureRetainedStageFile(args, bootstrap);
            var originalResult = CoordinatorOriginalResultRelease.load(args, coordinatorArtifact);
            originalResult.ifPresent(bootstrap::configureOriginalResultContinuation);
            CoordinatorOriginalAdaptiveRelease.load(args, coordinatorArtifact, originalResult)
                    .ifPresent(bootstrap::configureOriginalAdaptiveContinuation);
            configureLanceOssStableMutation(args, bootstrap, coordinatorArtifact, release.datasets());
            configureLanceOssOverwrite(args, bootstrap,
                    VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class));
            CoordinatorGeneratedValuesOutputDeployment.load(args, coordinatorArtifact)
                    .ifPresent(bootstrap::configureGeneratedValuesOutput);
            CoordinatorNativeIndexOutputDeployment.load(args,
                    VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class))
                    .ifPresent(bootstrap::configureNativeIndexOutput);
            CoordinatorGeneratedAnnModelDeployment.load(args, coordinatorArtifact)
                    .ifPresent(bootstrap::configureGeneratedAnnModel);
            configureBlobExtent(args, bootstrap);
            VerifiedRoleDeployment.icebergOssGeneratedSource(args, coordinatorArtifact, java.util.Optional.empty())
                    .ifPresent(bootstrap::configureIcebergOssGeneratedSource);
            CoordinatorGeneratedValuesReadDeployment.load(args, coordinatorArtifact)
                    .ifPresent(bootstrap::configureGeneratedValuesRead);
            CoordinatorNativeIndexReadDeployment.load(args,
                    VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class))
                    .ifPresent(bootstrap::configureNativeIndexRead);
            CoordinatorNativeIndexRetirementDeployment.load(args,
                    VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class))
                    .ifPresent(bootstrap::configureNativeIndexRetirement);
            Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdown, "coordinator-shutdown"));
            bootstrap.start();
            LOG.info("event=coordinator_process_started coordinatorId={}", config.coordinatorId());
            try {
                bootstrap.awaitShutdown();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                bootstrap.shutdown();
            }
        } catch (java.io.IOException | java.net.URISyntaxException | java.security.GeneralSecurityException
                | RuntimeException e) {
            LOG.error("event=coordinator_startup_failed error={}", e.getMessage(), e);
            System.exit(1);
        }
    }

    /** The packaged and embedded hosts verify the same retained FILE proof against their running artifact. */
    @org.pangrova.common.api.annotation.Internal
    public static void configureRetainedStageFile(String[] args, CoordinatorBootstrap bootstrap)
            throws java.io.IOException, java.security.GeneralSecurityException, java.net.URISyntaxException {
        CoordinatorRetainedStageFileDeployment.load(args,
                VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class))
                .ifPresent(bootstrap::configureRetainedStageFileRead);
    }

    /** Packaged and embedded hosts verify the identical source-scoped extent release and running artifact. */
    @org.pangrova.common.api.annotation.Internal
    public static void configureBlobExtent(String[] args, CoordinatorBootstrap bootstrap)
            throws java.io.IOException, java.net.URISyntaxException {
        CoordinatorBlobExtentDeployment.load(args,
                VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class))
                .ifPresent(bootstrap::configureBlobExtent);
    }

    private static void configureLanceOssStableMutation(String[] args, CoordinatorBootstrap bootstrap,
            Path coordinator, TrustedDatasetRelease datasets)
            throws java.io.IOException, java.security.GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--lance-oss-stable-mutation-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--lance-oss-stable-mutation-release");
        if (key.isEmpty() && manifest.isEmpty()) return;
        if (key.isEmpty() || manifest.isEmpty()) {
            throw new IllegalArgumentException("Lance OSS stable mutation requires a separate key and release proof");
        }
        var reader = datasets.selectedOssPartition().orElseThrow(() ->
                new IllegalArgumentException("Original OSS mutation requires an independent reader release"));
        var writer = VerifiedRoleDeployment.verifiedLanceOssStableMutation(
                key.orElseThrow(), manifest.orElseThrow(), coordinator);
        if (!reader.acceptance().release().equals(writer.acceptance().release())
                || !reader.observedArtifacts().equals(writer.observedArtifacts())) {
            throw new IllegalArgumentException("Original OSS mutation and reader releases differ");
        }
        bootstrap.configureLanceOssStableMutation(writer);
    }

    private static void configureLanceOssOverwrite(String[] args, CoordinatorBootstrap bootstrap, Path coordinator)
            throws java.io.IOException, java.security.GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--lance-oss-overwrite-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--lance-oss-overwrite-release");
        if (key.isEmpty() && manifest.isEmpty()) return;
        if (key.isEmpty() || manifest.isEmpty()) {
            throw new IllegalArgumentException("Lance OSS overwrite requires a separate public key and release proof");
        }
        bootstrap.configureLanceOssOverwrite(VerifiedRoleDeployment.verifiedLanceOssOverwrite(
                key.orElseThrow(), manifest.orElseThrow(), coordinator));
    }

    /** Shared normal CLI/embedded role configuration path; opens no resources. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config) {
        return configuredBootstrap(configuration, config, java.util.Optional.empty());
    }

    /** Existing startup composition accepts a separately verified original SDK role; absence is unchanged. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, java.util.Optional<PaimonOriginalSdkWriteDeployment> ordinaryWrites) {
        return configuredBootstrap(configuration, config, ordinaryWrites, java.util.Optional.empty());
    }

    /** Trusted composition carries the independently verified format roles; ordinary configuration is unchanged. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, java.util.Optional<PaimonOriginalSdkWriteDeployment> ordinaryWrites,
            java.util.Optional<IcebergOriginalSdkWriteDeployment> icebergWrites) {
        return configuredBootstrap(configuration, config, ordinaryWrites, icebergWrites, java.util.Optional.empty());
    }

    /** An independent trusted release may explicitly install the original SYNC role, not any other role. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, java.util.Optional<PaimonOriginalSdkWriteDeployment> ordinaryWrites,
            java.util.Optional<IcebergOriginalSdkWriteDeployment> icebergWrites,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance) {
        return configuredBootstrap(configuration, config, ordinaryWrites, icebergWrites,
                synchronousAcceptance, TrustedDatasetRelease.unavailable());
    }

    /** Independent SYNC and each independent Dataset release slot enter the original query owner. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, java.util.Optional<PaimonOriginalSdkWriteDeployment> ordinaryWrites,
            java.util.Optional<IcebergOriginalSdkWriteDeployment> icebergWrites,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance,
            TrustedDatasetRelease datasetAcceptance) {
        return configuredBootstrap(configuration, config, ordinaryWrites, icebergWrites, synchronousAcceptance,
                datasetAcceptance, java.util.Optional.empty());
    }

    /** The independent retained history cohort is neither an ordinary SQL nor a public Dataset role. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, java.util.Optional<PaimonOriginalSdkWriteDeployment> ordinaryWrites,
            java.util.Optional<IcebergOriginalSdkWriteDeployment> icebergWrites,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance,
            TrustedDatasetRelease datasetAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistoryAcceptance) {
        return configuredBootstrap(configuration, config, ordinaryWrites, icebergWrites,
                new TrustedCoordinatorRelease(synchronousAcceptance, datasetAcceptance, retainedHistoryAcceptance,
                        TrustedRealtimeEventRelease.unavailable()));
    }

    /** One trusted deployment entry, carrying independent typed release evidence and no ordinary settings. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap configuredBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, java.util.Optional<PaimonOriginalSdkWriteDeployment> ordinaryWrites,
            java.util.Optional<IcebergOriginalSdkWriteDeployment> icebergWrites,
            TrustedCoordinatorRelease release) {
        var synchronous = release.synchronous();
        var datasets = release.datasets();
        var history = release.retainedHistory();
        history.ifPresent(proof -> requireSameHistoryCoordinatorRelease(proof, synchronous, datasets));
        var generated = release.generatedSource().map(proof -> generatedSourcePolicy(proof, release));
        var originalProofs = existingCoordinatorProofs(release);
        var selectedOss = datasets.selectedOssPolicy(java.util.stream.Stream.concat(originalProofs.stream(),
                release.exactStage().stream().map(TrustedExactStageRelease::verified)));
        var paimonOss = datasets.paimonOssPolicy(java.util.stream.Stream.concat(originalProofs.stream(),
                release.exactStage().stream().map(TrustedExactStageRelease::verified)));
        var paimonHistory = datasets.paimonSnapshotHistoryPolicy(java.util.stream.Stream.concat(
                originalProofs.stream(), release.exactStage().stream().map(TrustedExactStageRelease::verified)));
        var retainedBlob = datasets.retainedBlobPolicy(java.util.stream.Stream.concat(originalProofs.stream(),
                release.exactStage().stream().map(TrustedExactStageRelease::verified)));
        var roles = new CoordinatorQueryReleasePolicies(
                synchronous.map(PangrovaCoordinatorMain::synchronousPolicy), datasets.policy(synchronous),
                history.map(proof -> retainedHistoryPolicy(proof, config.trainingDatasetSourceReadBytesPerTask())),
                release.realtimeEvents().resolve(synchronous, datasets, history), generated,
                release.externalRegistration().resolveRoles(release),
                externalMetadataRoles(release, originalProofs), release.exactStage(), selectedOss, paimonOss,
                retainedBlob, datasets.scalarPublication(), datasets.scalarRead(), datasets.searchPublication(),
                datasets.searchRead(), paimonHistory);
        var deployment = CoordinatorCompactionDeployments.prepareLaunch(configuration, config);
        var bootstrap = new CoordinatorBootstrap(config,
                Path.of(configuration.getString(CoordinatorOptions.ADMISSION_STATE_DIRECTORY)),
                deployment.map(CoordinatorCompactionDeploymentFactory.Launch::base).orElse(null),
                ordinaryWrites.orElse(null), icebergWrites.orElse(null), roles,
                deployment.flatMap(CoordinatorCompactionDeploymentFactory.Launch::lance).orElse(null));
        datasets.icebergEqualityPolicy(java.util.stream.Stream.concat(
                originalProofs.stream(), release.exactStage().stream().map(TrustedExactStageRelease::verified)))
                .ifPresent(bootstrap::configureIcebergEqualityRead);
        datasets.externalLanceRead().map(role -> org.pangrova.protocol.catalog.ExternalLanceReadQualification
                .decode(role.externalLanceReadReport(), role.acceptance().cohorts(),
                        role.acceptance().acceptanceSha256(), role.observedArtifacts().inventorySha256()))
                .ifPresent(bootstrap::configureExternalLanceRead);
        datasets.externalPaimonRead().map(role -> org.pangrova.protocol.catalog.ExternalPaimonReadQualification
                .decode(role.externalPaimonReadReport(), role.acceptance().cohorts(),
                        role.acceptance().acceptanceSha256(), role.observedArtifacts().inventorySha256()))
                .ifPresent(bootstrap::configureExternalPaimonRead);
        datasets.icebergMixedPolicy(java.util.stream.Stream.concat(
                originalProofs.stream(), release.exactStage().stream().map(TrustedExactStageRelease::verified)))
                .ifPresent(bootstrap::configureIcebergMixedRead);
        configureMetaDeployment(configuration, bootstrap);
        return bootstrap;
    }

    /** Meta mode is selected only by an explicit meta.client.host; partial or malformed values fail startup. */
    private static void configureMetaDeployment(PangrovaConfiguration configuration, CoordinatorBootstrap bootstrap) {
        if (!configuration.getOptional(MetaDeploymentOptions.HOST).isPresent()) {
            if (configuration.toMap().keySet().stream().anyMatch(key -> key.startsWith("meta.client."))) {
                throw new IllegalArgumentException("Partial meta.client configuration requires meta.client.host");
            }
            return;
        }
        bootstrap.configureMetaDeployment(MetaDeploymentSettings.from(configuration));
        bootstrap.configureMetaSqlSession(org.pangrova.config.MetaSqlSessionSettings.from(configuration));
        var journalLocation = org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.read(configuration,
                org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.Purpose.QUERY_JOURNAL_PROVIDER);
        var journalAccessor = org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(
                journalLocation.profile());
        try {
            bootstrap.configureMetaQueryJournalProvider(journalLocation, journalAccessor);
        } catch (RuntimeException failure) {
            journalAccessor.close();
            throw failure;
        }
        boolean catalogConfigRoute = configuration.toMap().keySet().stream()
                .anyMatch(key -> key.startsWith("meta.catalog-config-provider.storage."));
        if (catalogConfigRoute) {
            var location = org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.read(configuration,
                    org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.Purpose.CATALOG_CONFIG_PROVIDER);
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider accessor =
                    org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(location.profile());
            try {
                bootstrap.configureMetaCatalogConfigProvider(location, accessor);
            } catch (RuntimeException failure) {
                accessor.close();
                throw failure;
            }
        }
        boolean sourceFrameRoute = configuration.toMap().keySet().stream()
                .anyMatch(key -> key.startsWith("meta.source-frame-provider.storage."));
        if (sourceFrameRoute) {
            var location = org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.read(configuration,
                    org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.Purpose.SOURCE_FRAME_PROVIDER);
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider accessor =
                    org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(location.profile());
            try {
                bootstrap.configureMetaSourceFrameProvider(location, accessor);
            } catch (RuntimeException failure) {
                accessor.close();
                throw failure;
            }
        }
        LOG.info("event=coordinator_membership_selected type=MetaServer catalogConfigRoute={} sourceFrameRoute={}",
                catalogConfigRoute, sourceFrameRoute);
    }

    static CoordinatorQueryReleasePolicies.GeneratedSourceRole generatedSourcePolicy(
            TrustedReleaseEvidence.VerifiedRole verified, TrustedCoordinatorRelease release) {
        var accepted = verified.acceptance();
        if (accepted.role() != TrustedReleaseRole.LANCE_GENERATED_SOURCE
                || !accepted.cohorts().equals(java.util.Set.of("S3"))) {
            throw new IllegalArgumentException("Expected independent fixed S3 Lance generated-source acceptance");
        }
        String observedCoordinator = verified.observedArtifacts().coordinatorSha256();
        java.util.stream.Stream.of(release.synchronous(), release.datasets().physicalVector(),
                release.datasets().physicalSingleton(), release.datasets().publicS3BlobRead(),
                release.datasets().singletonTerminalExport(),
                release.datasets().terminalExport(),
                release.datasets().computeExport(),
                release.datasets().publicMaterialized(), release.datasets().typedMaterialized(),
                release.retainedHistory(),
                release.realtimeEvents().initializeS3(), release.realtimeEvents().initializeOss(),
                release.realtimeEvents().publishS3()).flatMap(java.util.Optional::stream).forEach(other -> {
                    if (!accepted.release().equals(other.acceptance().release())
                            || !org.pangrova.common.crypto.Sha256Digests.equalSha256(observedCoordinator,
                                    other.observedArtifacts().coordinatorSha256())) {
                        throw new IllegalArgumentException("Generated source requires the same Coordinator release");
                    }
                });
        return new CoordinatorQueryReleasePolicies.GeneratedSourceRole(observedCoordinator,
                new LanceGeneratedSourceQualification(accepted.artifacts().coordinatorSha256(),
                        accepted.acceptanceSha256(), verified.observedArtifacts().inventorySha256()));
    }

    private static java.util.List<TrustedReleaseEvidence.VerifiedRole> existingCoordinatorProofs(
            TrustedCoordinatorRelease release) {
        var datasets = release.datasets();
        var events = release.realtimeEvents();
        return java.util.stream.Stream.of(
                release.synchronous(), release.retainedHistory(), release.generatedSource(),
                release.externalRegistration().acceptance(),
                release.externalRegistration().oss().map(TrustedExternalLanceRegistration.OssEvidence::acceptance),
                datasets.physicalVector(), datasets.physicalSingleton(), datasets.publicS3BlobRead(),
                datasets.singletonTerminalExport(),
                datasets.terminalExport(),
                datasets.computeExport(), datasets.publicMaterialized(), datasets.typedMaterialized(),
                datasets.paimonOssLogicalRead(),
                datasets.externalPaimonRead(), datasets.externalLanceRead(), datasets.retainedOssBlob(),
                datasets.scalarPublication().map(pair -> pair.producer()),
                datasets.scalarRead(), datasets.searchPublication().map(pair -> pair.producer()), datasets.searchRead(),
                events.initializeS3(), events.initializeOss(),
                events.publishS3()).flatMap(java.util.Optional::stream).toList();
    }

    private static TrustedExternalTableMetadataRelease.Roles externalMetadataRoles(TrustedCoordinatorRelease release,
            java.util.List<TrustedReleaseEvidence.VerifiedRole> original) {
        release.exactStage().ifPresent(stage -> stage.requireSameCoordinator(original.stream()));
        var proofs = java.util.stream.Stream.concat(original.stream(),
                release.exactStage().stream().map(TrustedExactStageRelease::verified));
        return release.externalMetadata().resolve(java.util.stream.Stream.concat(proofs,
                release.datasets().selectedOssPartition().stream()));
    }

    private static void requireSameHistoryCoordinatorRelease(TrustedReleaseEvidence.VerifiedRole history,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> synchronous, TrustedDatasetRelease datasets) {
        java.util.stream.Stream.of(synchronous, datasets.physicalVector(), datasets.physicalSingleton(),
                datasets.publicS3BlobRead(),
                datasets.singletonTerminalExport(), datasets.terminalExport(),
                datasets.computeExport(), datasets.publicMaterialized(), datasets.typedMaterialized())
                .flatMap(java.util.Optional::stream)
                .forEach(other -> {
                    String coordinator = history.observedArtifacts().coordinatorSha256();
                    if (!history.acceptance().release().equals(other.acceptance().release())
                            || !org.pangrova.common.crypto.Sha256Digests.equalSha256(coordinator,
                                    other.observedArtifacts().coordinatorSha256())) {
                        throw new IllegalArgumentException("Retained history requires the same Coordinator release");
                    }
                });
    }

    static org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReadRole retainedHistoryPolicy(
            TrustedReleaseEvidence.VerifiedRole verified, long explicitSourceReadBytesPerTask) {
        var accepted = verified.acceptance();
        if (accepted.role() != TrustedReleaseRole.REALTIME_HISTORY_READ
                || !accepted.cohorts().equals(java.util.Set.of("S3"))) {
            throw new IllegalArgumentException("Expected independently accepted fixed S3 history read cohort");
        }
        return new org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReadRole(
                accepted.acceptanceSha256(), verified.observedArtifacts().inventorySha256(),
                explicitSourceReadBytesPerTask);
    }

    static SynchronousGeneratedWritePolicy synchronousPolicy(TrustedReleaseEvidence.VerifiedRole verified) {
        var accepted = verified.acceptance();
        if (accepted.role() != TrustedReleaseRole.SYNCHRONOUS_GENERATED_WRITE) {
            throw new IllegalArgumentException("Expected independent synchronous generated-write acceptance");
        }
        var formats = accepted.cohorts().stream().map(ConnectorFormat::fromFormatName)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        return SynchronousGeneratedWritePolicy.forQualifiedRelease(
                verified.observedArtifacts().coordinatorSha256(), accepted.artifacts().coordinatorSha256(),
                accepted.acceptanceSha256(), accepted.artifacts().inventorySha256(), formats);
    }

    /** Explicit trusted embedding is exclusive of a configured named deployment. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap qualifiedBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, CoordinatorCompactionDeployment deployment) {
        CoordinatorCompactionDeployments.requireUnconfigured(configuration);
        var bootstrap = new CoordinatorBootstrap(config,
                Path.of(configuration.getString(CoordinatorOptions.ADMISSION_STATE_DIRECTORY)),
                java.util.Objects.requireNonNull(deployment, "qualified compaction deployment"));
        configureMetaDeployment(configuration, bootstrap);
        return bootstrap;
    }

    /** Trusted packaged embedding: compose Lance with the same owner before recovery and public admission. */
    @org.pangrova.common.api.annotation.Internal
    public static CoordinatorBootstrap qualifiedLanceBootstrap(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig config, CoordinatorCompactionDeployment base,
            LanceRecordedCompactionDeployment.Startup lance) {
        CoordinatorCompactionDeployments.requireUnconfigured(configuration);
        var bootstrap = new CoordinatorBootstrap(config,
                Path.of(configuration.getString(CoordinatorOptions.ADMISSION_STATE_DIRECTORY)),
                java.util.Objects.requireNonNull(base, "qualified compaction deployment"), null, null,
                new CoordinatorQueryReleasePolicies(java.util.Optional.empty(), java.util.Optional.empty()),
                java.util.Objects.requireNonNull(lance, "verified Lance startup"));
        configureMetaDeployment(configuration, bootstrap);
        return bootstrap;
    }

    static void validateProductionInternalAuth(CoordinatorBootstrapConfig config) {
        String secret = config.internalAuthSecret();
        if (secret == null || secret.isBlank()
                || secret.getBytes(java.nio.charset.StandardCharsets.UTF_8).length < 32) {
            throw new IllegalStateException(
                    "Production Coordinator requires an internal auth secret of at least 32 bytes");
        }
    }

    /**
     * Validator for required coordinator configuration. Enforces:
     * <ul>
     *   <li>{@code coordinator.id} must be present and non-blank</li>
     *   <li>{@code coordinator.port} must be in 1..65535</li>
     *   <li>{@code metadata.cache.l1-max-size} must be positive when set</li>
     * </ul>
     */
    public static ConfigValidator coordinatorValidator() {
        return new ConfigValidator()
                .require(CoordinatorOptions.COORDINATOR_ID)
                .intRange(CoordinatorOptions.COORDINATOR_PORT, 1, MAX_TCP_PORT)
                .positiveInt(CoordinatorOptions.METADATA_CACHE_L1_MAX_SIZE)
                .positiveInt(CoordinatorOptions.QUERY_MAX_CONCURRENT);
    }

    /**
     * Translates an {@link PangrovaConfiguration} into the existing {@link CoordinatorBootstrapConfig}
     * record hierarchy, bridging the new typed config system with the current bootstrap flow.
     */
    public static CoordinatorBootstrapConfig buildBootstrapConfig(PangrovaConfiguration config) {
        String coordinatorId = config.getString(CoordinatorOptions.COORDINATOR_ID);
        int httpPort = config.getInt(CoordinatorOptions.COORDINATOR_PORT);
        CoordinatorDeploymentRole role = parseRole(
                config.getString(CoordinatorOptions.COORDINATOR_ROLE));
        var core = new CoordinatorBootstrapConfig.CoreConfig(
                coordinatorId, httpPort,
                CoordinatorBootstrapConfig.CoreConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                role, config.getString(CoordinatorOptions.COORDINATOR_HOST),
                org.pangrova.config.constants.ConnectorOptions.pluginDirectory(config));
        var queryConfig = new CoordinatorBootstrapConfig.QueryConfig(
                config.getDuration(CoordinatorOptions.QUERY_TIMEOUT).toSeconds(),
                CoordinatorBootstrapConfig.QueryConfig.DEFAULT_TIMEOUT_CHECK_INTERVAL_SECONDS,
                CoordinatorBootstrapConfig.QueryConfig.DEFAULT_TASK_TIMEOUT_SECONDS,
                CoordinatorBootstrapConfig.QueryConfig.DEFAULT_QUERY_RETENTION_SECONDS,
                CoordinatorBootstrapConfig.QueryConfig.DEFAULT_QUERY_CLEANUP_INTERVAL_SECONDS,
                new SpillBudget(
                        config.getLong(CoordinatorOptions.TASK_SPILL_MAX_BYTES)),
                config.getInt(CoordinatorOptions.WORKER_MAX_RETRY),
                config.getString(CoordinatorOptions.PLACEMENT_PROVIDER),
                config.getBoolean(CoordinatorOptions.QUERY_ADAPTIVE_ENABLED));
        if (config.getBoolean(CoordinatorOptions.EMBEDDING_ENABLED)
                && !config.getBoolean(CoordinatorOptions.METADATA_ENABLED)) {
            throw new IllegalArgumentException("embedding.enabled requires metadata.enabled");
        }
        boolean indexingEnabled = config.getBoolean(CoordinatorOptions.INDEXING_ENABLED);
        String indexBasePath = config.getString(CoordinatorOptions.INDEX_BASE_PATH);
        if (indexBasePath == null || indexBasePath.isBlank()) {
            indexBasePath = System.getProperty("pangrova.index.basePath");
        }
        var bootstrap = new CoordinatorBootstrapConfig(
                core, buildFeatureFlags(config), queryConfig,
                loadTransportConfig(config),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                loadMetadataJdbcConfig(config), SecurityConfigurationLoader.load(config),
                ObservabilityConfig.fromDeployment(config).orElse(null),
                indexBasePath,
                indexingEnabled ? CoordinatorIndexingConfiguration.from(config, indexBasePath) : null,
                new org.pangrova.coordinator.generation.DurableGenerationDispatcher.Settings(
                        config.getDuration(org.pangrova.config.constants.IndexingOptions.ARTIFACT_DISPATCH_LEASE),
                        config.getDuration(org.pangrova.config.constants.IndexingOptions.ARTIFACT_DISPATCH_RETRY_DELAY),
                        config.getInt(org.pangrova.config.constants.IndexingOptions.ARTIFACT_DISPATCH_MAX_IN_FLIGHT)),
                new org.pangrova.coordinator.generation.DurableGenerationPublisher.PollSettings(
                        config.getDuration(org.pangrova.config.constants.IndexingOptions.ARTIFACT_PUBLISH_CLAIM_TTL),
                        config.getDuration(org.pangrova.config.constants.IndexingOptions.ARTIFACT_PUBLISH_RETRY_DELAY),
                        config.getDuration(
                                org.pangrova.config.constants.IndexingOptions.ARTIFACT_PUBLISH_POLL_INTERVAL),
                        config.getInt(org.pangrova.config.constants.IndexingOptions.ARTIFACT_PUBLISH_BATCH_SIZE),
                        java.time.Clock.systemUTC()),
                config.getLong(CoordinatorOptions.TRAINING_DATASET_SOURCE_READ_BYTES_PER_TASK),
                new CoordinatorBootstrapConfig.RealtimeEventIoBudget(
                        config.getLong(CoordinatorOptions.REALTIME_EVENT_READ_BYTES_PER_TASK),
                        config.getLong(CoordinatorOptions.REALTIME_EVENT_WRITE_BYTES_PER_TASK)),
                new org.pangrova.config.DatasetMediaCacheSettings(
                        config.get(CoordinatorOptions.DATASET_MEDIA_CACHE_MODE),
                        config.getOptional(CoordinatorOptions.DATASET_MEDIA_CACHE_PRIVATE_ROOT)
                                .filter(root -> !root.isEmpty()).map(Path::of)));
        try {
            CoordinatorShuffleProviders.validate(bootstrap);
        } catch (IllegalArgumentException invalid) {
            throw new PangrovaException(PangrovaErrorCode.CONFIG_INVALID_VALUE, invalid.getMessage(), invalid);
        }
        return bootstrap;
    }

    private static CoordinatorBootstrapConfig.TransportConfig loadTransportConfig(
            PangrovaConfiguration config) {
        var transport = new CoordinatorBootstrapConfig.TransportConfig(
                config.getInt(CoordinatorOptions.TRANSPORT_PORT),
                config.getLong(CoordinatorOptions.TRANSPORT_ALLOCATOR_LIMIT_BYTES),
                config.getString(CoordinatorOptions.TRANSPORT_ADVERTISED_HOST), null);
        boolean enabled = config.getBoolean(CoordinatorOptions.TRANSPORT_TLS_ENABLED);
        String certificate = config.getString(
                CoordinatorOptions.TRANSPORT_TLS_CERTIFICATE_CHAIN_PATH);
        String privateKey = config.getString(
                CoordinatorOptions.TRANSPORT_TLS_PRIVATE_KEY_PATH);
        String rootCa = config.getString(CoordinatorOptions.TRANSPORT_TLS_ROOT_CA_PATH);
        String serverIdentity = config.getString(
                CoordinatorOptions.SHUFFLE_TLS_SERVER_IDENTITY);
        String roster = config.getString(CoordinatorOptions.ORDINARY_FILE_PEER_ROSTER);
        boolean materialConfigured = !roster.isBlank() || !certificate.isBlank()
                || !privateKey.isBlank() || !rootCa.isBlank()
                || !serverIdentity.isBlank();
        if (!enabled) {
            if (materialConfigured) {
                throw new PangrovaException(
                        PangrovaErrorCode.CONFIG_INVALID_VALUE,
                        "coordinator transport TLS material requires tls.enabled=true");
            }
            return transport;
        }
        if (certificate.isBlank() || privateKey.isBlank()
                || rootCa.isBlank() || serverIdentity.isBlank()) {
            throw new PangrovaException(
                    PangrovaErrorCode.CONFIG_MISSING_KEY,
                    "enabled coordinator transport TLS requires certificate, private key, "
                            + "root CA and shuffle server identity");
        }
        var tls = new org.pangrova.coordinator.transport.ShuffleTlsConfig(
                Path.of(certificate), Path.of(privateKey), Path.of(rootCa),
                serverIdentity);
        return new CoordinatorBootstrapConfig.TransportConfig(
                transport.port(), transport.allocatorLimitBytes(),
                transport.advertisedHost(), tls,
                roster.isEmpty() ? java.util.Optional.empty() : java.util.Optional.of(Path.of(roster)));
    }

    private static CoordinatorBootstrapConfig.FeatureFlags buildFeatureFlags(PangrovaConfiguration config) {
        if (config.getBoolean(CoordinatorOptions.TENANT_ENABLED)
                && !config.getBoolean(CoordinatorOptions.SECURITY_ENABLED)) {
            throw new PangrovaException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "tenant.enabled=true requires security.enabled=true and authenticated tenant membership");
        }
        if (config.getBoolean(CoordinatorOptions.TENANT_ENABLED)
                && "NOOP".equalsIgnoreCase(
                        config.getString(CoordinatorOptions.SECURITY_AUTH_TYPE))) {
            throw new PangrovaException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "tenant.enabled=true cannot use the NOOP authenticator");
        }
        var shuffleMode = config.get(CoordinatorOptions.SHUFFLE_MODE);
        var shuffleEndpoints = parseShuffleEndpoints(config.getString(CoordinatorOptions.SHUFFLE_ENDPOINTS));
        String provider = config.getString(CoordinatorOptions.SHUFFLE_PROVIDER);
        String prefix = "coordinator.shuffle.provider." + provider + ".";
        var settings = new java.util.HashMap<String, String>();
        config.toMap().forEach((key, value) -> {
            if (key.startsWith(prefix)) settings.put(key.substring(prefix.length()), value);
        });
        return new CoordinatorBootstrapConfig.FeatureFlags(
                config.getBoolean(CoordinatorOptions.OBSERVABILITY_ENABLED),
                config.getBoolean(CoordinatorOptions.SECURITY_ENABLED),
                config.getBoolean(CoordinatorOptions.METADATA_ENABLED),
                config.getBoolean(CoordinatorOptions.STREAMING_ENABLED),
                config.getBoolean(CoordinatorOptions.GOVERNANCE_ENABLED),
                config.getBoolean(CoordinatorOptions.RESILIENCE_ENABLED),
                config.getBoolean(CoordinatorOptions.TENANT_ENABLED),
                config.getBoolean(CoordinatorOptions.OPERATIONS_ENABLED),
                config.getBoolean(CoordinatorOptions.SPECULATION_ENABLED),
                false, config.getBoolean(CoordinatorOptions.INDEXING_ENABLED),
                config.getBoolean(CoordinatorOptions.EMBEDDING_ENABLED), false,
                shuffleMode, shuffleEndpoints, provider, settings);
    }

    private static java.util.List<String> parseShuffleEndpoints(String csv) {
        if (csv == null || csv.isBlank()) {
            return java.util.List.of();
        }
        return java.util.Arrays.stream(csv.split(","))
                .map(String::trim)
                .filter(entry -> !entry.isEmpty())
                .toList();
    }

    private static CoordinatorBootstrapConfig.MetadataJdbcConfig loadMetadataJdbcConfig(
            PangrovaConfiguration config) {
        String jdbcUrl = config.getString(CoordinatorOptions.METADATA_JDBC_URL);
        String directory = config.getString(CoordinatorOptions.METADATA_CATALOG_SEED_DIRECTORY);
        if (directory != null && (directory.isBlank() || !config.getBoolean(CoordinatorOptions.METADATA_ENABLED)
                || jdbcUrl == null || jdbcUrl.isBlank())) {
            throw new IllegalArgumentException("Catalog seeds require a directory and enabled JDBC metadata");
        }
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            return null;
        }
        return new CoordinatorBootstrapConfig.MetadataJdbcConfig(jdbcUrl,
                config.getString(CoordinatorOptions.METADATA_JDBC_USERNAME),
                config.getString(CoordinatorOptions.METADATA_JDBC_PASSWORD), MetadataCacheDeployment.from(config),
                java.util.Optional.ofNullable(directory).map(java.nio.file.Path::of));
    }

    /**
     * Logs the effective security posture at startup so operators can immediately
     * see whether authentication, RLS, column masking, and tracing are enforced.
     * Emitted at WARN when security is disabled (high visibility to catch an
     * accidentally insecure production deployment), INFO otherwise.
     */
    private static void logSecurityPosture(PangrovaConfiguration config) {
        boolean securityEnabled = config.getBoolean(CoordinatorOptions.SECURITY_ENABLED);
        String authType = securityEnabled
                ? config.getString(CoordinatorOptions.SECURITY_AUTH_TYPE) : null;
        boolean tracingEnabled = config.getBoolean(CoordinatorOptions.OBSERVABILITY_ENABLED);
        for (String line : SecurityPostureSummary.format(securityEnabled, authType, tracingEnabled)) {
            if (securityEnabled) {
                LOG.info("{}", line);
            } else {
                LOG.warn("{}", line);
            }
        }
    }

    private static CoordinatorDeploymentRole parseRole(String value) {
        try {
            return CoordinatorDeploymentRole.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new PangrovaException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "coordinator.role must be QUERY, MAINTENANCE or COMBINED", e);
        }
    }
}
