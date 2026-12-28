package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metastore.client.IcebergInputReader.Column;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Snapshot;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaTableReadAuthorizationTest {
    private final UUID uuid = UUID.randomUUID();
    private final String root = "s3://bucket/orders";
    private final String digest = "ab".repeat(32);
    private final MetadataReceipt receipt = new MetadataReceipt(root + "/metadata/v2.json",
            new ExactObjectRevision(StorageType.S3, "44".repeat(32), "orders/metadata/v2.json", "v1", 200), digest);
    private final SelectedTableRead selected = new SelectedTableRead("tenant", "alice", 7,
            new SourceCatalogDeployment("lake", "inc", 1), new QualifiedTableName("lake", "sales", "orders"),
            new TableIdentity(ConnectorFormat.ICEBERG.formatName(), uuid.toString(), root, "schema"), 2, 3, digest, receipt);

    private Input input(UUID id, long snapshot, boolean readable) {
        var table = new Table("sales", "orders", id.toString(), root, receipt.uri(), null, 2, 2);
        return new Input(id, table, new Snapshot(2, snapshot, digest), receipt.revision(), receipt.sha256(),
                Optional.empty(), Optional.empty(), List.of(), Optional.of("id > 0"),
                List.of(new Column(1, "id", readable, Optional.empty()),
                        new Column(2, "amount", true, Optional.of("0"))), Instant.now().plusSeconds(1));
    }

    @Test
    void consumesCapturedFilterAndMasksAndRejectsMissingFields() {
        var policy = MetaTableReadAuthorization.Policy.require(selected, input(uuid, 3, true));
        assertThat(policy.rowFilter()).contains("id > 0");
        assertThat(policy.mask("id")).isEmpty();
        assertThat(policy.mask("amount")).contains("0");
        assertThatThrownBy(() -> policy.mask("other")).isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void rejectsRecreationSnapshotDriftAndPartialPermissions() {
        for (var changed : List.of(input(UUID.randomUUID(), 3, true), input(uuid, 4, true), input(uuid, 3, false))) {
            assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.require(selected, changed))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void namesDoNotBindAPolicy() {
        var unbound = new MetaTableReadAuthorization(null, null);
        assertThatThrownBy(() -> unbound.requireSelect("lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> unbound.rowFilter("lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
    }
}
