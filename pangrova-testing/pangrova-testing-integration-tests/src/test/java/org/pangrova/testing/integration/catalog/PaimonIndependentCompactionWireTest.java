package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.testing.integration.e2e.speculation.IndependentManagedPaimonOssE2ETest;
import org.pangrova.testing.integration.e2e.speculation.IndependentPaimonFixedSequenceE2ETest;
import org.pangrova.testing.integration.e2e.speculation.ProcessPaimonPartitionCompaction;

import java.nio.file.Path;

/** Actual independent Paimon SQL, Meta, Worker and official S3/OSS SDKs at the original positive and failure cuts. */
@Isolated
class PaimonIndependentCompactionWireTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void s3WorkerUsesExactOriginalAuthority(boolean multiplePartitions) throws Exception {
        ProcessPaimonPartitionCompaction.s3(directory,multiplePartitions);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void ossWorkerUsesExactOriginalAuthority(boolean multiplePartitions) throws Exception {
        IndependentManagedPaimonOssE2ETest.originalPartitionCompaction(directory,multiplePartitions);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void unsubmittedMetadataRetiresWithoutPublishing(boolean replace) throws Exception {
        IndependentPaimonFixedSequenceE2ETest.retireUnsubmitted(directory,replace);
    }

}
