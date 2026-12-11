package org.pangrova.connector.paimon;

import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.testfixtures.tableformat.PaimonCommitFixture;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonOrdinaryBucketWriteLayoutTest extends PaimonDeleteFixture {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void ordinarySdkWritePreservesUnbucketedOrFixedLayout(boolean append) throws Exception {
        createTable(false, append);
        var table = (FileStoreTable) freshTable();
        assertThat(table.bucketMode()).isEqualTo(append ? BucketMode.BUCKET_UNAWARE : BucketMode.HASH_FIXED);
        var metadata = new PaimonMetadata(catalog, "delete_catalog", new PaimonSplitRegistry());
        var prior = new StoredRow(1, "east", "one", "real");
        writeRows(prior);
        assertThat(readRows()).containsExactly(prior);
        // The normal product writer prepares and publishes through the original durable commit fixture.
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME));
        var output = metadata.beginInsert(SESSION, handle);
        var provider = new PaimonPageSinkProvider(catalog, warehouse.resolve("ordinary-spill").toString());
        byte[] fragment;
        try (var sink = provider.createPageSink(ConnectorTransactionHandle.empty(), SESSION, output)) {
            var row = TypedRow.builder().putLong("id", 2).putString("region", "west")
                    .putString("day", "two").putString("payload", "new").build();
            sink.appendPage(new Page(List.of("id", "region", "day", "payload"), List.of(row)));
            fragment = sink.finishWithMetadata();
        }
        PaimonCommitFixture.finish(metadata, SESSION, output, List.of(fragment));
        assertThat(readRows()).containsExactlyInAnyOrder(prior, new StoredRow(2, "west", "two", "new"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "-2"})
    void ordinaryDmlRequiresTheIndependentlyQualifiedOfficialBucketWriter(String bucket) throws Exception {
        createTable(rowSchema().primaryKey("id").option("bucket", bucket).build());
        var metadata = new PaimonMetadata(catalog, "delete_catalog", new PaimonSplitRegistry());
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME));
        assertThatThrownBy(() -> metadata.beginInsert(SESSION, handle)).isInstanceOf(ConnectorException.class)
                .hasMessageContaining("independent qualified bucket writer");
        assertThatThrownBy(() -> metadata.beginMerge(SESSION, handle)).isInstanceOf(ConnectorException.class);
        assertThatThrownBy(() -> metadata.beginOverwrite(SESSION, handle)).isInstanceOf(ConnectorException.class);
        assertThatThrownBy(() -> metadata.beginDelete(SESSION, handle)).isInstanceOf(ConnectorException.class);
        assertThat(snapshotId()).isEqualTo(-1L);
    }
}
