package org.pangrova.streaming.cdc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.types.value.TypedRow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BoundCdcPageSinkWriterTest {

    @Test
    void appendsThroughTheExactOutputHandleWhenTheConnectorHasNoCdcSink() {
        FakeProvider provider = new FakeProvider("INSERT");
        BoundCdcPageSinkWriter writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);

        List<byte[]> fragments = writer.writeBatch(List.of(envelope(CdcOperation.INSERT, null, row(1)),
                envelope(CdcOperation.INSERT, null, row(2))));

        assertThat(provider.insertHandles).containsExactly(provider.handle);
        assertThat(fragments).containsExactly(new byte[]{2});
        assertThat(provider.insertSink.pages).singleElement().satisfies(page ->
                assertThat(page.getPositionCount()).isEqualTo(2));
    }

    @Test
    void evolvedSourceRowsKeepTheirActualFieldsAndTypeWithoutReopeningTheSink() {
        var provider = new FakeProvider("INSERT");
        var writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);
        var added = new LinkedHashMap<String, Object>();
        added.put("id", 2);
        added.put("annotation", "present");
        var reordered = new LinkedHashMap<String, Object>();
        reordered.put("annotation", null);
        reordered.put("id", 3);
        var fragments = writer.writeBatch(List.of(envelope(CdcOperation.INSERT, null, row(1)),
                envelope(CdcOperation.INSERT, null, CdcRow.of(added)),
                envelope(CdcOperation.INSERT, null, CdcRow.of(reordered)),
                envelope(CdcOperation.INSERT, null, row(4))));

        assertThat(provider.insertHandles).containsExactly(provider.handle);
        assertThat(fragments).containsExactly(new byte[]{2});
        assertThat(provider.insertSink.pages).hasSize(3);
        var first = provider.insertSink.pages.get(0);
        var evolved = provider.insertSink.pages.get(1);
        var last = provider.insertSink.pages.get(2);
        assertThat(first.columns()).containsExactly("id");
        assertThat(first.rows().get(0).containsColumn("annotation")).isFalse();
        assertThat(evolved.columns()).containsExactly("id", "annotation");
        assertThat(evolved.rows()).extracting(row -> row.getInt("id")).containsExactly(2, 3);
        assertThat(evolved.rows()).extracting(row -> row.getString("annotation")).containsExactly("present", null);
        assertThat(evolved.rows().get(1).containsColumn("annotation")).isTrue();
        assertThat(last.columns()).containsExactly("id");
        assertThat(last.rows().get(0).getInt("id")).isEqualTo(4);
    }

    @ParameterizedTest
    @EnumSource(value = CdcOperation.class, names = {"UPDATE", "DELETE"})
    void rejectsMutationsBeforeAnOverwriteOrPartialAppendCanBeStaged(CdcOperation operation) {
        FakeProvider provider = new FakeProvider("INSERT");
        BoundCdcPageSinkWriter writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);
        CdcRow after = operation == CdcOperation.UPDATE ? row(3) : null;

        assertThatThrownBy(() -> writer.writeBatch(List.of(envelope(CdcOperation.INSERT, null, row(1)),
                envelope(operation, row(2), after))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("CDC INSERT allocation cannot stage UPDATE/DELETE");
        assertThat(provider.insertHandles).isEmpty();
    }

    @Test
    void stagesOneFragmentInSourceOrderUsingTheExactOutputHandle() {
        var provider = new FakeProvider("MERGE");
        provider.cdcSink = new RecordingCdcSink();
        var writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);

        var fragments = writer.writeBatch(List.of(
                envelope(CdcOperation.INSERT, null, row(1)),
                envelope(CdcOperation.UPDATE, row(1), row(2)),
                envelope(CdcOperation.DELETE, row(3), null)));

        assertThat(provider.cdcHandles).containsExactly(provider.handle);
        assertThat(provider.insertHandles).isEmpty();
        assertThat(provider.cdcSink.rows).containsExactly(new Mutation(CdcRowKind.INSERT, 1),
                new Mutation(CdcRowKind.UPDATE_BEFORE, 1), new Mutation(CdcRowKind.UPDATE_AFTER, 2),
                new Mutation(CdcRowKind.DELETE, 3));
        assertThat(fragments).containsExactly(new byte[]{4});
        assertThat(provider.cdcSink.finished).isTrue();
        assertThat(provider.cdcSink.closed).isTrue();
        assertThat(provider.cdcSink.aborted).isFalse();
    }

    @Test
    void orderedSessionWritesAllPollsIntoOneExactSinkAndFinishesOnlyOnRequest() {
        var provider = new FakeProvider("MERGE");
        provider.cdcSink = new RecordingCdcSink();
        var writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);
        List<byte[]> fragments;
        try (var range = writer.openOrderedRange().orElseThrow()) {
            range.append(List.of(envelope(CdcOperation.INSERT, null, row(1))));
            assertThat(provider.cdcSink.rows).containsExactly(new Mutation(CdcRowKind.INSERT, 1));
            assertThat(provider.cdcSink.finished).isFalse();
            range.append(List.of(envelope(CdcOperation.UPDATE, row(1), row(2))));
            fragments = range.finish();
        }
        assertThat(provider.cdcHandles).containsExactly(provider.handle);
        assertThat(provider.cdcSink.rows).containsExactly(new Mutation(CdcRowKind.INSERT, 1),
                new Mutation(CdcRowKind.UPDATE_BEFORE, 1), new Mutation(CdcRowKind.UPDATE_AFTER, 2));
        assertThat(fragments).containsExactly(new byte[]{3});
        assertThat(provider.cdcSink.finished).isTrue();
        assertThat(provider.cdcSink.aborted).isFalse();
        assertThat(provider.cdcSink.closed).isTrue();
    }

    @Test
    void orderedTypedTransportUsesTheExactDestinationKeyWithoutChangingOtherImages() {
        var provider = new FakeProvider("MERGE");
        provider.cdcSink = new RecordingCdcSink();
        provider.cdcSink.targetKey = List.of(new Column("id", PangrovaType.BIGINT));
        var writer = ScopedCdcRangeWriter.restrict(
                new BoundCdcPageSinkWriter(provider, new Session(), provider.handle), operation -> true);
        try (var ordered = writer.openOrderedRange().orElseThrow()) {
            var positioned = (PositionedCdcRangeWriter.PositionedOrderedRange) ordered;
            assertThat(positioned.observesDeclaredKeys()).isTrue();
            assertThat(positioned.observesImageSchemas()).isFalse();
            positioned.appendPositioned(List.of(positioned(10, 7,
                    envelope(CdcOperation.INSERT, null, row(7))),
                    positioned(11, 7, envelope(CdcOperation.UPDATE, row(7), row(7))),
                    positioned(12, 7, envelope(CdcOperation.DELETE, row(7), null))));
            // A normal key-changing record still uses both original ordered images.
            positioned.appendPositioned(List.of(positioned(13, 7,
                    envelope(CdcOperation.UPDATE, row(7), row(8)))));
            assertThat(ordered.finish()).containsExactly(new byte[]{6});
        }
        assertThat(provider.cdcHandles).containsExactly(provider.handle);
        assertThat(provider.cdcSink.rows).containsExactly(new Mutation(CdcRowKind.INSERT, 7L),
                new Mutation(CdcRowKind.UPDATE_BEFORE, 7L), new Mutation(CdcRowKind.UPDATE_AFTER, 7L),
                new Mutation(CdcRowKind.DELETE, 7L), new Mutation(CdcRowKind.UPDATE_BEFORE, 7),
                new Mutation(CdcRowKind.UPDATE_AFTER, 8));
    }

    private static CdcPositionedRecord positioned(long offset, int key, CdcEnvelope envelope) {
        byte[] encoded = {(byte) key};
        String sha256 = Sha256Digests.sha256Hex(encoded);
        var transport = new CdcDeclaredSourceEvidence.TransportKey(Optional.empty(), sha256, sha256,
                List.of(new CdcDeclaredSourceEvidence.KeyField("id", CdcSourceScalarType.INT32, false, key)));
        return CdcPositionedRecord.observed(new CdcSourceIncarnation("fixture", "source"),
                new SourceRecord("orders", 0, offset, encoded, new byte[]{1}, 0), List.of(envelope),
                Optional.empty(), new CdcDeclaredSourceEvidence(Optional.of(transport), Optional.empty()));
    }

    @Test
    void orderedSessionAbortsAndClosesOnNormalCancellation() {
        var provider = new FakeProvider("MERGE");
        provider.cdcSink = new RecordingCdcSink();
        var writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);
        try (var range = writer.openOrderedRange().orElseThrow()) {
            range.append(List.of(envelope(CdcOperation.INSERT, null, row(1))));
        }
        assertThat(provider.cdcHandles).containsExactly(provider.handle);
        assertThat(provider.cdcSink.finished).isFalse();
        assertThat(provider.cdcSink.aborted).isTrue();
        assertThat(provider.cdcSink.closed).isTrue();
        assertThat(provider.cdcSink.rows).isEmpty();
    }

    @Test
    void actualBoundModeSelectsTheSinkEvenForZeroRows() {
        var append = new FakeProvider("INSERT");
        append.cdcSink = new RecordingCdcSink();
        var appendWriter = new BoundCdcPageSinkWriter(append, new Session(), append.handle);
        assertThat(appendWriter.writeBatch(List.of())).containsExactly(new byte[]{2});
        assertThat(append.insertSink.pages).isEmpty();
        assertThat(append.insertHandles).containsExactly(append.handle);
        assertThat(append.cdcHandles).isEmpty();
        assertThat(append.cdcSink.finished).isFalse();

        var merge = new FakeProvider("MERGE");
        merge.cdcSink = new RecordingCdcSink();
        var mergeWriter = new BoundCdcPageSinkWriter(merge, new Session(), merge.handle);
        assertThat(mergeWriter.writeBatch(List.of())).containsExactly(new byte[]{0});
        assertThat(merge.cdcSink.rows).isEmpty();
        assertThat(merge.cdcSink.finished).isTrue();
        assertThat(merge.cdcHandles).containsExactly(merge.handle);
        assertThat(merge.insertHandles).isEmpty();
    }

    @Test
    void mutationAllocationNeverFallsBackToAppendOrUnknownMode() {
        var merge = new FakeProvider("MERGE");
        assertThatThrownBy(() -> new BoundCdcPageSinkWriter(merge, new Session(), merge.handle)
                .writeBatch(List.of(envelope(CdcOperation.INSERT, null, row(1)))))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("CDC MERGE row-kind");
        assertThat(merge.insertHandles).isEmpty();
        var unknown = new FakeProvider("UNKNOWN");
        assertThatThrownBy(() -> new BoundCdcPageSinkWriter(unknown, new Session(), unknown.handle)
                .writeBatch(List.of()))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("output allocation mode");
    }

    @ParameterizedTest
    @EnumSource(value = CdcOperation.class, names = {"INSERT", "UPDATE", "DELETE"})
    void missingImageAbortsTheSingleStagingSinkWithoutReturningAFragment(CdcOperation operation) {
        assertMissingImage(envelope(operation, null, null), operation == CdcOperation.INSERT ? "after" : "before");
    }

    @Test
    void missingUpdateAfterImageAlsoDiscardsTheStagedBeforeImage() {
        assertMissingImage(envelope(CdcOperation.UPDATE, row(2), null), "after");
    }

    private static void assertMissingImage(CdcEnvelope invalid, String image) {
        var provider = new FakeProvider("MERGE");
        provider.cdcSink = new RecordingCdcSink();
        var writer = new BoundCdcPageSinkWriter(provider, new Session(), provider.handle);

        assertThatThrownBy(() -> writer.writeBatch(List.of(envelope(CdcOperation.INSERT, null, row(1)), invalid)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no " + image + " image");
        assertThat(provider.cdcHandles).containsExactly(provider.handle);
        assertThat(provider.insertHandles).isEmpty();
        assertThat(provider.cdcSink.finished).isFalse();
        assertThat(provider.cdcSink.aborted).isTrue();
        assertThat(provider.cdcSink.closed).isTrue();
        assertThat(provider.cdcSink.rows).isEmpty();
    }

    private record Mutation(CdcRowKind kind, Object id) {}

    private static final class RecordingCdcSink implements ConnectorCdcPageSink {
        private final List<Mutation> rows = new ArrayList<>();
        private List<Column> targetKey = List.of();
        private boolean finished;
        private boolean aborted;
        private boolean closed;

        @Override
        public List<Column> targetKeyColumns() {
            return targetKey;
        }

        @Override
        public void appendRow(TypedRow row, CdcRowKind kind) {
            rows.add(new Mutation(kind, row.getRaw("id")));
        }

        @Override
        public void appendPage(Page page) {
            throw new AssertionError("CDC staging requires a row kind");
        }

        @Override
        public byte[] finishWithMetadata() {
            finished = true;
            return new byte[]{(byte) rows.size()};
        }

        @Override
        public void abort() {
            aborted = true;
            rows.clear();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static CdcEnvelope envelope(CdcOperation operation, CdcRow before, CdcRow after) {
        return new CdcEnvelope(operation, "target", before, after, java.util.Optional.of(Instant.EPOCH), 0, Map.of());
    }

    private static CdcRow row(int id) {
        return CdcRow.of(Map.of("id", id));
    }

    private static final class FakeProvider implements ConnectorPageSinkProvider {
        private final FakeHandle handle;
        private final FakeSink insertSink = new FakeSink((byte) 2);
        private final List<ConnectorOutputTableHandle> insertHandles = new ArrayList<>();
        private final List<ConnectorOutputTableHandle> cdcHandles = new ArrayList<>();
        private RecordingCdcSink cdcSink;

        private FakeProvider(String mode) {
            handle = new FakeHandle(mode);
        }

        @Override
        public ConnectorCdcPageSink createCdcPageSink(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorOutputTableHandle outputTableHandle) {
            if (cdcSink == null) throw new UnsupportedOperationException();
            cdcHandles.add(outputTableHandle);
            return cdcSink;
        }

        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorOutputTableHandle outputTableHandle) {
            insertHandles.add(outputTableHandle);
            return insertSink;
        }

        @Override
        public ConnectorPageSink createDeletePageSink(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorOutputTableHandle outputTableHandle) {
            throw new AssertionError("CDC UPDATE/DELETE cannot use the relational delete sink");
        }
    }

    private record FakeHandle(String writeMode) implements ConnectorOutputTableHandle {
        @Override
        public boolean requiresSingleCdcRange() {
            return "MERGE".equals(writeMode);
        }
    }

    private static final class FakeSink implements ConnectorPageSink {
        private final byte fragment;
        private final List<Page> pages = new ArrayList<>();

        private FakeSink(byte fragment) {
            this.fragment = fragment;
        }

        @Override
        public void appendPage(Page page) {
            pages.add(page);
        }

        @Override
        public byte[] finishWithMetadata() {
            return new byte[]{fragment};
        }

        @Override
        public void abort() {
        }

        @Override
        public void close() {
        }
    }

    private static final class Session implements ConnectorSession {
        @Override
        public String getUser() {
            return "test-user";
        }

        @Override
        public Optional<String> getCatalog() {
            return Optional.of("catalog");
        }

        @Override
        public Optional<String> getSchema() {
            return Optional.of("schema");
        }

        @Override
        public Map<String, String> getProperties() {
            return Map.of("tenant_id", "tenant-a");
        }

        @Override
        public Optional<ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    }
}
