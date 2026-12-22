package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.coordinator.query.statement.LanceCompactionPeerIdentity;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

import static org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER;
import static org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER;
import static org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER;

/** Writes provisioned roles for the packaged lance-static Coordinator, without a substitute runtime. */
public final class LanceIndexedCompactionFixtureManifest {
    private static final long MIB = 1024L * 1024L;
    private static final long GROUP_OUTPUT_BYTES = 16 * MIB;

    public enum Cohort {
        INDEXED_S3(LanceRecordedPlanningQualification.COHORT, LanceFinalizationQualification.BTREE_S3_COHORT,
                GROUP_OUTPUT_BYTES),
        ORDINARY_OSS(LanceRecordedPlanningQualification.OSS_COHORT, LanceFinalizationQualification.OSS_COHORT, 0);

        private final String planning;
        private final String finalization;
        private final long indexedSpillBytes;

        Cohort(String planning, String finalization, long indexedSpillBytes) {
            this.planning = planning;
            this.finalization = finalization;
            this.indexedSpillBytes = indexedSpillBytes;
        }

        public String planning() { return planning; }
        public String finalization() { return finalization; }
        public long indexedSpillBytes() { return indexedSpillBytes; }
    }

    private LanceIndexedCompactionFixtureManifest() {}

    public record Peer(LanceCompactionPeerIdentity worker, String tlsLeafSha256, Path token) {
        private LanceCompactionDeploymentFactory.Worker resources(String tenant) {
            return new LanceCompactionDeploymentFactory.Worker(new StaticCompactionAdmission.PeerResources(
                    worker.workerId(), worker.identity().admissionDomainId(), worker.identity().incarnationId(),
                    token.toString(), Set.of(tenant), 1, 64 * MIB, 64 * MIB, 64 * MIB, 64 * MIB), tlsLeafSha256);
        }
    }

    public static Path write(Path root, int port, TestTlsAuthority.Identity coordinator, Path ca,
            Path coordinatorToken, String tenant, CatalogExecutionBinding binding, Peer producer, Peer observer,
            Cohort cohort)
            throws IOException {
        if (producer.worker().workerId().equals(observer.worker().workerId())
                || producer.worker().identity().equals(observer.worker().identity())
                || producer.tlsLeafSha256().equals(observer.tlsLeafSha256())
                || producer.token().equals(observer.token())) {
            throw new IllegalArgumentException("Lance COMPACT requires independent live producer and observer");
        }
        var enrollment = new LanceCompactionEnrollmentManifest(1, List.of(
                new LanceRecordedCompactionDeployment.EnrolledPeer(
                        LANCE_COMPACT_RECORDED_PLANNER, producer.worker(), producer.tlsLeafSha256()),
                new LanceRecordedCompactionDeployment.EnrolledPeer(
                        LANCE_COMPACT_FINAL_PRODUCER, producer.worker(), producer.tlsLeafSha256()),
                new LanceRecordedCompactionDeployment.EnrolledPeer(
                        LANCE_COMPACT_FINAL_OBSERVER, observer.worker(), observer.tlsLeafSha256())));
        var mapper = JsonMapperFactory.shared();
        var enrollmentPath = root.resolve("lance-enrollments.json");
        mapper.writeValue(enrollmentPath.toFile(), enrollment);
        var scope = new StaticCompactionAdmission.CatalogScope(binding.getCatalogName(),
                binding.getCatalogIncarnationId(), binding.getCatalogRevision(),
                HexFormat.of().formatHex(binding.getConfigurationFingerprint().getDigest().toByteArray()), tenant);
        var profile = new LanceOrdinaryRewriteGroup.Profile(1024, 8 * MIB, 8 * MIB, 64, 16,
                8 * MIB, 0, 16, MIB, MIB, 32, 1024, 16 * MIB, 0);
        var listener = new StaticCompactionTransport.Listener("127.0.0.1", port,
                coordinator.certificateChain().toString(), coordinator.privateKey().toString(), ca.toString(),
                16, 4, 16, 2000);
        var budget = new CompactionPlan.Budget(8, 65536, 32, 16 * MIB, 64 * MIB, 8, GROUP_OUTPUT_BYTES);
        var run = new StaticCompactionTransport.Run(1, 120_000, budget, 90_000, 4, 8, 10_000, 50);
        var manifest = new LanceCompactionDeploymentFactory.Manifest(1, root.resolve("trust-key").toString(),
                root.resolve("lance-coordinator-release.json").toString(), enrollmentPath.toString(),
                coordinatorToken.toString(), listener, run, 2000,
                List.of(new LanceCompactionDeploymentFactory.Catalog(scope, profile)),
                List.of(producer.resources(tenant), observer.resources(tenant)),
                new LanceCompactionFinalizationBudget(64 * MIB, 64 * MIB, 64 * MIB, 90_000, cohort.indexedSpillBytes()));
        var path = root.resolve("lance-compaction-deployment.json");
        mapper.writeValue(path.toFile(), manifest);
        return path;
    }
}
