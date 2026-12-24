package org.pangrova.server.coordinator.embedding;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.server.coordinator.bootstrap.TrustedExactStageRelease;
import org.pangrova.config.ConfigValidator;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.TrustedDatasetRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedCoordinatorRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedRealtimeEventRelease;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;
import org.pangrova.server.coordinator.bootstrap.PaimonOriginalSdkWriteDeployment;
import org.pangrova.server.coordinator.bootstrap.IcebergOriginalSdkWriteDeployment;

import java.util.Optional;

/**
 * Public entry point for running a Coordinator inside another JVM process.
 *
 * <p>Owns the full coordinator lifecycle (configuration, validation, startup and
 * shutdown) so embedders such as the standalone distribution do not depend on
 * internals of {@code org.pangrova.server.coordinator.bootstrap}.</p>
 */
public final class EmbeddedCoordinator implements AutoCloseable {

    private final CoordinatorBootstrapConfig config;
    private final CoordinatorBootstrap bootstrap;

    private EmbeddedCoordinator(CoordinatorBootstrapConfig config, CoordinatorBootstrap bootstrap) {
        this.config = config;
        this.bootstrap = bootstrap;
    }

    /** Validates {@code configuration} and starts a coordinator. */
    public static EmbeddedCoordinator start(PangrovaConfiguration configuration) {
        validator().validate(configuration);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
        return start(config, PangrovaCoordinatorMain.configuredBootstrap(configuration, config));
    }

    /**
     * Trusted deployment entry for a qualified Worker compaction stage channel and placement policy.
     * The supplied transport has its own authentication and shutdown ownership.
     */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedCompaction(PangrovaConfiguration configuration,
            org.pangrova.server.coordinator.bootstrap.CoordinatorCompactionDeployment deployment) {
        validator().validate(configuration);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
        return start(config, PangrovaCoordinatorMain.qualifiedBootstrap(configuration, config, deployment));
    }

    /** Trusted embedding supplies its already verified role object, not an implicit data-source setting. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedPaimonWrites(PangrovaConfiguration configuration,
            PaimonOriginalSdkWriteDeployment role) {
        return startQualifiedOriginalSdkWrites(configuration, Optional.of(role), Optional.empty());
    }

    /** Independent original SDK role objects must already be verified by the trusted deployment. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedOriginalSdkWrites(PangrovaConfiguration configuration,
            Optional<PaimonOriginalSdkWriteDeployment> paimon, Optional<IcebergOriginalSdkWriteDeployment> iceberg) {
        return startQualifiedRelease(configuration, paimon, iceberg, Optional.empty());
    }

    /** Explicit trusted release owner; the ordinary entry point and independent format roles are unchanged. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedRelease(PangrovaConfiguration configuration,
            Optional<PaimonOriginalSdkWriteDeployment> paimon, Optional<IcebergOriginalSdkWriteDeployment> iceberg,
            Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance) {
        return startQualifiedRelease(configuration, paimon, iceberg, synchronousAcceptance,
                TrustedDatasetRelease.unavailable());
    }

    /** The trusted deployment supplies the separately verified Dataset roles, not an ordinary setting. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedRelease(PangrovaConfiguration configuration,
            Optional<PaimonOriginalSdkWriteDeployment> paimon, Optional<IcebergOriginalSdkWriteDeployment> iceberg,
            Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance, TrustedDatasetRelease datasets) {
        return startQualifiedRelease(configuration, paimon, iceberg, synchronousAcceptance, datasets,
                Optional.empty());
    }

    /** The separately verified original history role remains an internal embedding operation only. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedRelease(PangrovaConfiguration configuration,
            Optional<PaimonOriginalSdkWriteDeployment> paimon, Optional<IcebergOriginalSdkWriteDeployment> iceberg,
            Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance, TrustedDatasetRelease datasets,
            Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistoryAcceptance) {
        return startQualifiedRelease(configuration, paimon, iceberg,
                new TrustedCoordinatorRelease(synchronousAcceptance, datasets, retainedHistoryAcceptance,
                        TrustedRealtimeEventRelease.unavailable()));
    }

    /** Independently verified typed roles enter only the existing trusted deployment path. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedRelease(PangrovaConfiguration configuration,
            Optional<PaimonOriginalSdkWriteDeployment> paimon, Optional<IcebergOriginalSdkWriteDeployment> iceberg,
            TrustedCoordinatorRelease release, String... retainedFileArguments) {
        validator().validate(configuration);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
        var bootstrap = PangrovaCoordinatorMain.configuredBootstrap(configuration, config, paimon, iceberg, release);
        if (retainedFileArguments.length != 0) {
            try {
                PangrovaCoordinatorMain.configureRetainedStageFile(retainedFileArguments, bootstrap);
                PangrovaCoordinatorMain.configureBlobExtent(retainedFileArguments, bootstrap);
            } catch (java.io.IOException | java.security.GeneralSecurityException | java.net.URISyntaxException e) {
                throw new IllegalStateException("Cannot qualify the retained FILE or typed Blob deployment", e);
            }
        }
        return start(config, bootstrap);
    }

    /** Consumes and closes the authentication request. The original write query selects and pins the FILE. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<org.pangrova.query.api.submission.QuerySubmissionResult>
            submitRetainedStageFileInsert(String queryId, String sql, AuthenticationRequest authentication,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName target,
                    org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName source, long version,
                    String membershipId, String field, org.pangrova.filesystem.api.blob.ExactManagedFileReference file,
                    String destinationColumn) {
        return bootstrap.submitRetainedStageFileInsert(queryId, sql, authentication, target, limits,
                source, version, membershipId, field, file, destinationColumn);
    }

    /** Only an installed independent history reader supplies this private original Dataset owner. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.RetainedHistoryAccess>
            retainedRealtimeHistory() {
        return bootstrap.retainedRealtimeHistory();
    }

    /** Invokes a format's private official publication using the authenticated original source. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<org.pangrova.connector.api.metadata.SourceSnapshot>
            publishOfficialIndex(org.pangrova.coordinator.indexing.ddl.OfficialIndexPublicationExecutor.Request request,
                    org.pangrova.query.api.session.QuerySession caller) {
        return bootstrap.publishOfficialIndex(request, caller);
    }

    /** Existing trusted embedding path, independent of public Dataset capabilities. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.RetainedPartitionEnrollment>
            retainedSelectedOssDataset() {
        return bootstrap.retainedSelectedOssDataset();
    }

    /**
     * Trusted host explicitly installs an independently accepted retained OSS reader after
     * the exact Worker has registered. The original registration owner rechecks the process.
     */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedOriginalOssBlobRead(TrustedReleaseEvidence.VerifiedRole verified,
            org.pangrova.coordinator.worker.WorkerInfo registeredWorker) {
        bootstrap.installVerifiedOriginalOssBlobRead(verified, registeredWorker);
    }

    /** Installs only a separately verified Paimon OSS role in the original Coordinator. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedPaimonOssLogicalRead(TrustedReleaseEvidence.VerifiedRole verified) {
        bootstrap.installVerifiedPaimonOssLogicalRead(verified);
    }

    /** Explicit independent original index role installation after the exact Workers have registered. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedOfficialIndexRoles(
            org.pangrova.server.coordinator.bootstrap.TrustedOfficialIndexCoordinatorRelease release) {
        bootstrap.installVerifiedOfficialIndexRoles(release);
    }

    /** Starts a coordinator from an already-built bootstrap configuration. */
    public static EmbeddedCoordinator start(CoordinatorBootstrapConfig config) {
        return start(config, new CoordinatorBootstrap(config));
    }

    private static EmbeddedCoordinator start(CoordinatorBootstrapConfig config, CoordinatorBootstrap bootstrap) {
        bootstrap.start();
        return new EmbeddedCoordinator(config, bootstrap);
    }

    /** Configuration validator for coordinator options. */
    public static ConfigValidator validator() {
        return PangrovaCoordinatorMain.coordinatorValidator();
    }

    public String coordinatorId() {
        return config.coordinatorId();
    }

    /** Actual bound HTTP port, or {@code -1} when the server is not listening. */
    public int httpPort() {
        return bootstrap.getHttpPort();
    }

    /** The enrolling host can submit exact preparation only. Consumes and closes the authentication request. */
    @org.pangrova.common.api.annotation.Internal
    public void submitExactStagePreparation(TrustedExactStageRelease owner, AuthenticationRequest authentication,
            StageImportRequest request) {
        bootstrap.submitExactStagePreparation(owner, authentication, request);
    }

    /** Uses the same installed role and a fresh authentication request for cancellation. */
    @org.pangrova.common.api.annotation.Internal
    public void cancelExactStagePreparation(TrustedExactStageRelease owner, AuthenticationRequest authentication,
            java.util.UUID importId) {
        bootstrap.cancelExactStagePreparation(owner, authentication, importId);
    }

    public boolean isStarted() {
        return bootstrap.isStarted();
    }

    @Override
    public void close() {
        bootstrap.shutdown();
    }
}
