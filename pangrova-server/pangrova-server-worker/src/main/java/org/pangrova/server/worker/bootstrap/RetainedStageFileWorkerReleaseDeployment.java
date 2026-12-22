package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.stage.RetainedStageFileQualification;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.ownership.WorkerRetainedStageFileDeployment;
import org.pangrova.worker.transport.CompactionStageChannel;
import org.pangrova.worker.catalog.WorkerRetainedStageFileSource;
import org.pangrova.worker.copy.WorkerRetainedStageFileReader;

import java.net.URI;
import java.time.Clock;
import java.util.Optional;
import java.util.ServiceLoader;

/** Explicit same-version deployment; cannot be activated by ordinary FILE preparation or readback arguments. */
final class RetainedStageFileWorkerReleaseDeployment {
    private RetainedStageFileWorkerReleaseDeployment() {}

    static Optional<WorkerRetainedStageFileDeployment> load(String[] args, PangrovaConfiguration config,
            FileStorageConfig storage) throws Exception {
        var key = VerifiedRoleDeployment.argument(args, "--retained-file-worker-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--retained-file-worker-release");
        var coordinator = VerifiedRoleDeployment.argument(args, "--retained-file-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--retained-file-worker-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) {
            return Optional.empty();
        }
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Retained FILE Worker requires its four explicit deployment paths");
        }
        var verified = VerifiedRoleDeployment.verifiedRetainedStageFile(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        var proof = new RetainedStageFileQualification(
                verified.retainedStageFileBackendSha256(), verified.acceptance().acceptanceSha256(),
                verified.observedArtifacts().inventorySha256());
        var deployment = FrozenStageWorkerReleaseDeployment.readSettings(settings.orElseThrow());
        var peer = FrozenStageWorkerReleaseDeployment.peerCredential(deployment.peerCredentialFile());
        if (peer.equals(config.getString(WorkerOptions.INTERNAL_AUTH_SECRET))) {
            throw new IllegalArgumentException("Retained FILE peer credential must differ from internal auth");
        }
        var tls = WorkerCompactionRuntimeBootstrap.stageTls(config, deployment.rootCa(), true);
        var certificate = FrozenStageWorkerReleaseDeployment.originalCertificateDigest(
                deployment.coordinatorCertificate());
        var loader = WorkerRetainedStageFileDeployment.class.getClassLoader();
        var target = BlobStorageFactory.requireExactManagedLocation(storage.providerProperties(),
                ServiceLoader.load(BlobStorageFactory.class, loader));
        if (!proof.backendSha256().equals(target.revisionScopeSha256())) {
            throw new IllegalArgumentException("Retained FILE installation differs from the signed backend scope");
        }
        var keys = new FileCapabilityKeys(deployment.keys().activeGeneration(), deployment.keys().generations());
        var secrets = SecretResolverRegistry.discover(loader);
        var control = URI.create(deployment.controlOrigin());
        return Optional.of(new WorkerRetainedStageFileDeployment(proof, (identity, localTasks) -> {
            var openedKeys = keys.open(secrets);
            try {
                var channel = new CompactionStageChannel(control, peer, deployment.maxConcurrent(), tls);
                try {
                    var original = new WorkerRetainedStageFileSource(channel, value ->
                            FrozenStageWorkerReleaseDeployment.matchesCertificate(value, certificate));
                    var reader = new WorkerRetainedStageFileReader(identity, target, openedKeys,
                            () -> ObjectStoreProviders.open(target.profile().type(), loader), original,
                            localTasks, Clock.systemUTC());
                    return new WorkerRetainedStageFileDeployment.Bound(reader,
                            () -> ResourceCloser.closeAll(null, channel::close, openedKeys::close));
                } catch (RuntimeException | Error failure) {
                    ResourceCloser.closeOnFailure(failure, channel);
                    throw failure;
                }
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, openedKeys);
                throw failure;
            }
        }, deployment.maxConcurrent()));
    }
}
