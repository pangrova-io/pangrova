package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class OfficialIndexRoleEnrollmentTest {

    @Test
    void eachAcceptedVectorWidthIsAnIndependentGrant() {
        var prefix = "LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:";
        var digest = Sha256Digests.sha256Hex(new byte[] {2});
        var role = LanceIndexQualificationRole.SELECTED_READ;
        var accepted = LanceOfficialIndexQualification.fromCanonicalCohorts(role, Set.of(prefix + "384"),
                digest, digest);
        assertTrue(accepted.supports(WorkerNativeDatasetControl.officialIndexSpec(
                new SourceOfficialIndexIntent.IvfFlatL2(384))));
        assertFalse(accepted.supports(WorkerNativeDatasetControl.officialIndexSpec(
                new SourceOfficialIndexIntent.IvfFlatL2(4))));
        for (var value : List.of("0", "04", "4097", "4:worker", "4.0", "+4", "*", "4 ", "")) {
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                    LanceOfficialIndexQualification.fromCanonicalCohorts(role, Set.of(prefix + value), digest, digest));
        }
    }

    @Test
    void independentRolesUseTheOriginalActiveWorkerAndExactProfile() {
        var buildWorker = TestWorkerInfoBuilder.active("build", "localhost", 8101, 8201);
        var observeWorker = TestWorkerInfoBuilder.active("observe", "localhost", 8102, 8202);
        var readWorker = TestWorkerInfoBuilder.active("read", "localhost", 8103, 8203);
        var cohorts = Set.of("LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:4",
                "LANCE15:S3:STABLE_ID:UTF8_BM25:SIMPLE_ENGLISH_15");
        String inventorySha = Sha256Digests.sha256Hex(buildWorker.capabilityInventory().toByteArray());
        String acceptanceSha = Sha256Digests.sha256Hex(new byte[] {1});
        var build = LanceOfficialIndexQualification.fromCanonicalCohorts(
                LanceIndexQualificationRole.BUILD, cohorts,
                acceptanceSha, inventorySha);
        var observe = LanceOfficialIndexQualification.fromCanonicalCohorts(
                LanceIndexQualificationRole.INDEPENDENT_OBSERVE, cohorts,
                acceptanceSha, inventorySha);
        var read = LanceOfficialIndexQualification.fromCanonicalCohorts(
                LanceIndexQualificationRole.SELECTED_READ, cohorts,
                acceptanceSha, inventorySha);
        var enrolled = List.of(new WorkerNativeDatasetControl.OfficialIndexWorkerEnrollment(buildWorker, build),
                new WorkerNativeDatasetControl.OfficialIndexWorkerEnrollment(observeWorker, observe),
                new WorkerNativeDatasetControl.OfficialIndexWorkerEnrollment(readWorker, read));
        var publication = WorkerNativeDatasetControl.officialIndexQualification(enrolled);
        var workers = List.of(buildWorker, observeWorker, readWorker);
        var readTarget = new NativeDatasetReadReceiptPort.OfficialReadTarget(readWorker.workerId(),
                readWorker.workerExecutionIdentity().toProto(), readWorker.capabilityInventory());
        for (var specification : List.of(new SourceOfficialIndexIntent.IvfFlatL2(4),
                new SourceOfficialIndexIntent.Utf8Bm25())) {
            var spec = WorkerNativeDatasetControl.officialIndexSpec(specification);
            assertTrue(publication.qualifies(buildWorker, specification, false));
            assertTrue(publication.qualifies(observeWorker, specification, true));
            assertFalse(publication.qualifies(readWorker, specification, false));
            assertTrue(WorkerNativeDatasetControl.qualifiedOfficialReadTarget(enrolled, workers, spec, readTarget));
        }
    }
}
