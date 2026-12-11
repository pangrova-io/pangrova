package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.options.Options;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.connector.paimon.write.PaimonSdkWriteFragment;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.pangrova.testfixtures.tableformat.PaimonCommitFixture;
import org.pangrova.types.value.TypedRow;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
            assertThat(sink.targetKeyColumns()).singleElement().satisfies(key -> {
                assertThat(key.name()).isEqualTo("id");
                assertThat(key.type()).isEqualTo(org.pangrova.types.enums.PangrovaType.BIGINT);
                assertThat(key.fieldId()).isPresent();
            });
            sink.appendRow(row(original), CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(row(updated), CdcRowKind.UPDATE_AFTER);
            fragment = sink.finishWithMetadata();
        } finally {
            sink.close();
        }

        requireExactSdkV14Receipt(fragment, output, true);
        assertThat(readRows()).containsExactlyInAnyOrder(original, survivor);
        var range = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 3, 4);
        var sourceTime = Instant.ofEpochSecond(1700000000L, 123456789);
        var evidence = new CdcCommitEventTimeEvidence("canal-json", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(range, 1, 0, 1, 0,
                        Optional.of(sourceTime), Optional.of(sourceTime))));
        var source = new CdcSourceCommitIdentity("orders", "checkpoint", List.of(range), Optional.of(evidence), Optional.empty(), Optional.empty());
        var context = PaimonCommitFixture.context(metadata, SESSION, output, List.of(fragment), source);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);

        long published = snapshotId();
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);
        assertThat(snapshotId()).isEqualTo(published);

        assertThat(readRows()).containsExactlyInAnyOrder(updated, survivor);
    }

    @ParameterizedTest
    @CsvSource({"INSERT,true", "MERGE,true", "INSERT,false", "MERGE,false"})
    void exactEmptyCdcModePublishesSdkMarkerAndCanRecoverIndependently(String mode, boolean populated)
            throws Exception {
        createTable(false, false);
        StoredRow original = new StoredRow(1, "east", "one", "keep");
        if (populated) {
            writeRows(original);
        }
        long base = snapshotId();
        var metadata = new PaimonMetadata(catalog, "delete_catalog", new PaimonSplitRegistry());
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME));
        var output = "INSERT".equals(mode) ? metadata.beginInsert(SESSION, handle) : metadata.beginMerge(SESSION, handle);
        var provider = new PaimonPageSinkProvider(catalog, warehouse.resolve("spill").toString());
        byte[] fragment;
        try (var sink = "INSERT".equals(mode)
                ? provider.createPageSink(ConnectorTransactionHandle.empty(), SESSION, output)
                : provider.createCdcPageSink(ConnectorTransactionHandle.empty(), SESSION, output)) {
            fragment = sink.finishWithMetadata();
        }
        requireExactSdkV14Receipt(fragment, (PaimonOutputTableHandle) output, false);
        var range = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 5, 8);
        var evidence = new CdcCommitEventTimeEvidence("canal-json", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(range, 0, 0, 0, 0, Optional.empty(), Optional.empty())));
        var source = new CdcSourceCommitIdentity("orders", "checkpoint", List.of(range),
                Optional.of(evidence), Optional.empty(), Optional.empty());
        var context = PaimonCommitFixture.context(metadata, SESSION, output, List.of(fragment), source);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);
        long published = snapshotId();
        assertThat(published).isGreaterThan(base);
        assertThat(((org.apache.paimon.table.FileStoreTable) freshTable()).snapshotManager()
                .latestSnapshotOfUser(context.commitFingerprint()))
                .hasValueSatisfying(snapshot -> assertThat(snapshot.id()).isEqualTo(published));
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        try (var peer = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var reopened = new PaimonMetadata(peer, "delete_catalog", new PaimonSplitRegistry());
            reopened.finishDistributedWrite(SESSION, output, List.of(fragment), context);
        }
        assertThat(snapshotId()).isEqualTo(published);
        assertThat(readRows()).containsExactlyElementsOf(populated ? List.of(original) : List.of());
    }

    @Test
    void ordinaryNonCdcEmptyInsertDoesNotMintACdcMarker() throws Exception {
        createTable(false, false);
        var original = new StoredRow(1, "east", "one", "keep");
        writeRows(original);
        long base = snapshotId();
        var metadata = new PaimonMetadata(catalog, "delete_catalog", new PaimonSplitRegistry());
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME));
        var output = metadata.beginInsert(SESSION, handle);
        var provider = new PaimonPageSinkProvider(catalog, warehouse.resolve("spill").toString());
        byte[] fragment;
        try (var sink = provider.createPageSink(ConnectorTransactionHandle.empty(), SESSION, output)) {
            fragment = sink.finishWithMetadata();
        }
        var context = PaimonCommitFixture.context(metadata, SESSION, output, List.of(fragment));
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);
        assertThat(snapshotId()).isEqualTo(base);
        assertThat(readRows()).containsExactly(original);
    }

    private static void requireExactSdkV14Receipt(byte[] fragment, PaimonOutputTableHandle handle,
            boolean containsMessages) throws Exception {
        var serializer = new CommitMessageSerializer();
        assertThat(serializer.getVersion()).isEqualTo(14);
        int versionOffset;
        var originalMessages = new ArrayList<byte[]>();
        try (var input = new DataInputStream(new ByteArrayInputStream(fragment))) {
            assertThat(input.readInt()).isEqualTo(4); // Pangrova's original envelope is unchanged.
            input.readLong();
            input.readLong();
            input.readUTF();
            input.readUTF();
            input.readUTF();
            input.readUTF();
            versionOffset = fragment.length - input.available();
            assertThat(input.readInt()).isEqualTo(serializer.getVersion());
            int count = input.readInt();
            assertThat(count > 0).isEqualTo(containsMessages);
            for (int index = 0; index < count; index++) {
                originalMessages.add(input.readNBytes(input.readInt()));
            }
        }
        var decoded = PaimonSdkWriteFragment.decode(fragment, handle);
        assertThat(decoded.messages()).hasSize(originalMessages.size());
        for (int index = 0; index < originalMessages.size(); index++) {
            assertThat(serializer.serialize(decoded.messages().get(index))).isEqualTo(originalMessages.get(index));
        }
        // Alter only this test fixture's version field. No message is reinterpreted,
        // rewritten or published under a previous SDK identity, including zero messages.
        for (int unsupported : new int[]{11, 13, 15}) {
            var wrongVersion = fragment.clone();
            ByteBuffer.wrap(wrongVersion).putInt(versionOffset, unsupported);
            assertThatThrownBy(() -> PaimonSdkWriteFragment.decode(wrongVersion, handle))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unsupported Paimon SDK commit message serializer version");
        }
    }

    private static TypedRow row(StoredRow row) {
        return TypedRow.builder()
                .putLong("id", row.id()).putString("region", row.region())
                .putString("day", row.day()).putString("payload", row.payload()).build();
    }
}
