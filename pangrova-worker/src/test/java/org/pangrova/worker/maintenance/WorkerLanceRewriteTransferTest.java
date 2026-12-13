package org.pangrova.worker.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerLanceRewriteTransferTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "a".repeat(64);
    private static final String DIGEST = "b".repeat(64);

    @Test
    void exactClosedOutputsDoNotDependOnSdkEnumerationOrder() {
        var first = output("first.lance", 11);
        var second = output("second.lance", 17);
        var receipts = List.of(receipt(first, DIGEST), receipt(second, DIGEST));
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var exact = WorkerLanceRewriteTransfer.verifyClosedInventory(scope, List.of(second, first), receipts);
        assertThat(exact.digest(scope)).hasSize(64);
    }

    @Test
    void sameTotalAndCountCannotSubstituteAnIndividuallyVerifiedObject() {
        var first = output("first.lance", 11);
        var second = output("second.lance", 17);
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var outputs = List.of(first, second);
        assertThatThrownBy(() -> WorkerLanceRewriteTransfer.verifyClosedInventory(scope, outputs,
                List.of(receipt(first, DIGEST), receipt(second, "c".repeat(64)))))
                .hasMessageContaining("differs from its closed output");
        assertThatThrownBy(() -> WorkerLanceRewriteTransfer.verifyClosedInventory(scope, outputs,
                List.of(receipt(output("first.lance", 17), DIGEST), receipt(output("second.lance", 11), DIGEST))))
                .hasMessageContaining("differs from its closed output");
    }

    private static MaintenanceStageObjectAuthority.Output output(String name, long size) {
        return new MaintenanceStageObjectAuthority.Output(ROOT + "/data/" + name, size, DIGEST);
    }

    private static CatalogObjectMembership.ExactReceipt receipt(MaintenanceStageObjectAuthority.Output output,
            String digest) {
        var key = java.net.URI.create(output.uri()).getRawPath().substring(1);
        return new CatalogObjectMembership.ExactReceipt(output.uri(),
                new ExactObjectRevision(StorageType.S3, SCOPE, key, "version-1", output.bytes()), digest);
    }
}
