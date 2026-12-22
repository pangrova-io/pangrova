package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.server.coordinator.bootstrap.LanceRecordedCompactionDeployment.CatalogTenant;

import java.net.http.HttpClient;
import java.nio.file.Path;
import java.security.cert.CertificateEncodingException;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;

/** Opt-in S3 Lance COMPACT using the serving catalog and an independently qualified Worker fleet. */
public final class LanceCompactionDeploymentFactory implements CoordinatorCompactionDeploymentFactory {
    @Override public String providerId() { return "lance-static"; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override
    public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials) {
        throw new IllegalStateException("Lance compaction requires verified late Coordinator startup");
    }

    @Override
    public Launch prepareLaunch(Map<String, String> properties, IndependentPeerCredentialPolicy credentials) {
        var manifest = StaticCompactionTransport.readManifest(properties, Manifest.class);
        var enrollments = LanceCompactionEnrollmentManifest.read(Path.of(manifest.enrollments()));
        var limits = manifest.run().limits();
        var peers = manifest.workers().stream().map(Worker::resources).toList();
        var admission = new StaticCompactionAdmission(ConnectorFormat.LANCE, limits,
                manifest.catalogs().stream().map(Catalog::scope).toList(), peers);
        var scopes = manifest.catalogs().stream().map(catalog -> new LanceCompactionCatalogs.Scope(
                catalog.scope().binding(ConnectorFormat.LANCE), catalog.scope().tenant(), catalog.profile())).toList();
        var profiles = scopes.stream().collect(Collectors.toUnmodifiableMap(
                scope -> new CatalogTenant(scope.binding(), scope.tenant()), LanceCompactionCatalogs.Scope::profile));
        var stages = new LanceRecordedCompactionDeployment.StageAdmission(limits, (worker, security, work) ->
                admission.grant(worker, security, work).flatMap(grant -> rewriteGrant(grant,
                        worker.availableMemoryBytes(), work.attempt(),
                        profiles.get(new CatalogTenant(work.catalog(), security.getTenantId())))));
        var transport = transport(manifest, enrollments, credentials);
        try {
            var startup = LanceRecordedCompactionDeployment.verifiedHostedStartup(Path.of(manifest.trustKey()),
                    Path.of(manifest.release()), enrollments, scopes, manifest.finalization(), transport, stages);
            var base = new CoordinatorCompactionDeployment(admission::qualify, admission::grant,
                    manifest.run().maxActiveRuns(), StaticCompactionTransport.millis(manifest.run().leaseTtlMs()),
                    roles -> { throw new IllegalStateException("Lance runtime was not composed"); });
            return new Launch(base, Optional.of(startup));
        } catch (java.io.IOException | java.security.GeneralSecurityException | java.net.URISyntaxException failure) {
            throw new IllegalArgumentException("Invalid independently verified Lance deployment", failure);
        }
    }

    static Optional<StageResourceGrant> rewriteGrant(StageResourceGrant base, long available,
            CompactionStage.Attempt attempt, LanceOrdinaryRewriteGroup.Profile profile) {
        // The JVM envelope is still occupied while the Worker reserves its Native SDK allocation.
        if (profile == null || !profile.equals(LanceOrdinaryRewriteGroup.fromRecordedAttempt(attempt).profile())
                || attempt.group().workingSetBytes() != profile.nativeBytes()) {
            throw new IllegalArgumentException("Original Lance group differs from its provisioned rewrite profile");
        }
        long bytes = profile.nativeBytes();
        if (bytes > available || base.getJvmHeapBytes() > available - bytes) return Optional.empty();
        return Optional.of(base.toBuilder().setNativeMemoryBytes(bytes).build());
    }

    private static LanceRecordedCompactionDeployment.PrivateTransport transport(Manifest manifest,
            List<LanceRecordedCompactionDeployment.EnrolledPeer> enrolled, IndependentPeerCredentialPolicy policy) {
        var workers = manifest.workers().stream().collect(Collectors.toUnmodifiableMap(
                worker -> worker.resources().key(), Function.identity()));
        for (var peer : enrolled) {
            var bound = peer.worker();
            var worker = workers.get(new StaticCompactionAdmission.PeerKey(bound.workerId(), bound.identity()));
            if (worker == null || !Sha256Digests.equalSha256(worker.tlsLeafSha256(), peer.tlsLeafSha256())) {
                throw new IllegalArgumentException("Lance release role differs from the provisioned TLS peer");
            }
        }
        var authorization = StaticCompactionTransport.credential(manifest.coordinatorCredentialFile(), ignored -> {});
        IndependentPeerCredentialPolicy incoming = credential -> {
            policy.requireIndependent(credential);
            if (credential.equals(authorization)) {
                throw new IllegalArgumentException("Coordinator and Worker credentials must be independent");
            }
        };
        var tokens = StaticCompactionTransport.qualifiedPeers(
                manifest.workers().stream().map(Worker::resources).toList(), incoming);
        var listener = StaticCompactionTransport.settings(manifest.listener());
        var client = HttpClient.newBuilder().sslContext(listener.tls()).followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(StaticCompactionTransport.millis(manifest.connectTimeoutMs())).build();
        return new LanceRecordedCompactionDeployment.PrivateTransport(client, () -> authorization, Clock.systemUTC(),
                listener.drainTimeout(), listener, (session, token) ->
                        StaticCompactionTransport.authenticatedPeer(tokens, token)
                                .filter(peer -> pinned(session, workers, peer)), ignored -> List.of());
    }

    private static boolean pinned(SSLSession session, Map<StaticCompactionAdmission.PeerKey, Worker> workers,
            IssuedCompactionStages.Peer peer) {
        if (session == null) return false;
        try {
            var worker = workers.get(new StaticCompactionAdmission.PeerKey(peer.id(), peer.identity()));
            var chain = session.getPeerCertificates();
            return worker != null && chain.length != 0 && Sha256Digests.matchesSha256(
                    chain[0].getEncoded(), worker.tlsLeafSha256());
        } catch (SSLPeerUnverifiedException | CertificateEncodingException rejected) {
            return false;
        }
    }

    record Worker(StaticCompactionAdmission.PeerResources resources, String tlsLeafSha256) {
        Worker {
            java.util.Objects.requireNonNull(resources);
            Sha256Digests.requireSha256(tlsLeafSha256, "qualified Lance Worker leaf");
        }
    }

    record Catalog(StaticCompactionAdmission.CatalogScope scope, LanceOrdinaryRewriteGroup.Profile profile) {
        Catalog {
            java.util.Objects.requireNonNull(scope);
            java.util.Objects.requireNonNull(profile);
        }
    }

    record Manifest(int version, String trustKey, String release, String enrollments, String coordinatorCredentialFile,
            StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run, long connectTimeoutMs,
            List<Catalog> catalogs, List<Worker> workers, LanceCompactionFinalizationBudget finalization) {
        Manifest {
            catalogs = List.copyOf(catalogs);
            workers = List.copyOf(workers);
            java.util.Objects.requireNonNull(finalization);
            for (var catalog : catalogs) {
                if (catalog.profile().nativeBytes() > run.budget().maxWorkingSetBytesPerGroup()) {
                    throw new IllegalArgumentException("Lance rewrite exceeds the configured stage working set");
                }
            }
            if (version != 1 || catalogs.isEmpty() || catalogs.size() > 64 || workers.isEmpty()
                    || workers.size() > 64 || !Path.of(trustKey).isAbsolute() || !Path.of(release).isAbsolute()
                    || !Path.of(enrollments).isAbsolute() || connectTimeoutMs <= 0) {
                throw new IllegalArgumentException("Invalid bounded Lance compaction deployment manifest");
            }
        }
    }
}
