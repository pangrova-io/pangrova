package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.testfixtures.tableformat.PaimonCommitFixture;
import org.pangrova.types.value.TypedRow;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Proves Paimon preserves CDC row kinds in one merge commit. */
class PaimonCdcMergeCommitTest extends PaimonDeleteFixture {

    @Test
    void updateBeforeAndAfterCommitAsOneMergeSnapshot() throws Exception {
        createTable(false, false);
        StoredRow original = new StoredRow(1, "east", "one", "old");
        StoredRow survivor = new StoredRow(2, "west", "two", "keep");
        StoredRow updated = new StoredRow(1, "east", "one", "new");
        writeRows(original, survivor);
        var metadata = new PaimonMetadata(catalog, "delete_catalog", new PaimonSplitRegistry());
        var handle = metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, TABLE_NAME));
        PaimonOutputTableHandle output = (PaimonOutputTableHandle) metadata.beginMerge(SESSION, handle);
        assertThat(output.tableIdentity()).hasValueSatisfying(identity -> {
            assertThat(identity.format()).isEqualTo("PAIMON");
            assertThat(identity.formatTableUuid()).isEqualTo(output.tableUuid());
            assertThat(identity.location()).isEqualTo(output.tableLocation());
            assertThat(identity.schemaFingerprint()).isEqualTo(output.schemaFingerprint());
        });
        var provider = new PaimonPageSinkProvider(catalog, warehouse.resolve("spill").toString());
        ConnectorCdcPageSink sink = provider.createCdcPageSink(
                ConnectorTransactionHandle.empty(), SESSION, output);
        byte[] fragment;
        try {
            sink.appendRow(row(original), CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(row(updated), CdcRowKind.UPDATE_AFTER);
            fragment = sink.finishWithMetadata();
        } finally {
            sink.close();
        }

        assertThat(readRows()).containsExactlyInAnyOrder(original, survivor);
        var range = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 3, 4);
        var sourceTime = Instant.ofEpochSecond(1700000000L, 123456789);
        var evidence = new CdcCommitEventTimeEvidence("canal-json", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(range, 1, 0, 1, 0,
                        Optional.of(sourceTime), Optional.of(sourceTime))));
        var source = new CdcSourceCommitIdentity("orders", "checkpoint", List.of(range), Optional.of(evidence), Optional.empty());
        var context = PaimonCommitFixture.context(metadata, SESSION, output, List.of(fragment), source);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);

        long published = snapshotId();
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);
        assertThat(snapshotId()).isEqualTo(published);

        assertThat(readRows()).containsExactlyInAnyOrder(updated, survivor);
    }

    private static TypedRow row(StoredRow row) {
        return TypedRow.builder()
                .putLong("id", row.id()).putString("region", row.region())
                .putString("day", row.day()).putString("payload", row.payload()).build();
    }
}
