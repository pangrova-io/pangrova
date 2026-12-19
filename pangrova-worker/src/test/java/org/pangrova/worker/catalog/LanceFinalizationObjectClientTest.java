package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationObjectClientTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String INTENT = "a".repeat(64);
    private static final String SCOPE = "b".repeat(64);
    private static final String HASH = "c".repeat(64);

    @Test
    void indexedClientAcceptsOnlyAllAssignedOutputSlots() {
        var manifest = new Output(ROOT + "/_pangrova/prepared/" + INTENT + ".manifest", 50, HASH);
        var transaction = new Output(ROOT + "/_transactions/1-original.txn", 10, HASH);
        var index = new Output(ROOT + "/_indices/" + UUID.randomUUID() + "/pages.lance", 90, HASH);
        var identity = new LanceCompactionAuthority.FinalIdentity(UUID.randomUUID(), INTENT, 123, ROOT, SCOPE,
                manifest.uri(), transaction.uri());
        var wanted = List.of(manifest, transaction, index);
        var data = slot(index, INTENT, SCOPE);
        var txn = slot(transaction, INTENT, SCOPE);
        var man = slot(manifest, INTENT, SCOPE);
        assertThat(LanceFinalizationObjectClient.requireIndexedReservations(identity, wanted, List.of(data, txn, man)))
                .containsExactly(data, txn, man);
        assertThatThrownBy(() -> LanceFinalizationObjectClient.requireIndexedReservations(
                identity, wanted, List.of(txn, man))).hasMessageContaining("omitted");
        assertThatThrownBy(() -> LanceFinalizationObjectClient.requireIndexedReservations(
                identity, wanted, List.of(txn, man, man))).hasMessageContaining("original roster");
        assertThatThrownBy(() -> LanceFinalizationObjectClient.requireIndexedReservations(
                identity, wanted, List.of(txn, man, slot(index, "e".repeat(64), SCOPE))))
                .hasMessageContaining("original roster");
        assertThatThrownBy(() -> LanceFinalizationObjectClient.requireIndexedReservations(
                identity, wanted, List.of(txn, man, slot(index, INTENT, "e".repeat(64)))))
                .hasMessageContaining("original roster");
    }

    private static Recorded slot(Output output, String owner, String scope) {
        var target = new ExactObjectRevision.Target(StorageType.S3, scope,
                URI.create(output.uri()).getRawPath().substring(1), output.bytes());
        return new Recorded(new Slot(UUID.randomUUID(), owner, output, target),
                CatalogWriteObjectState.RESERVED, Optional.empty());
    }
}
