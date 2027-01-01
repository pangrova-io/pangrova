package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.connector.api.session.ConnectorSession;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual normal S3/OSS accepted empty CREATE read, including its frozen view after the first APPEND. */
final class IcebergOriginalEmptyReadFixture {
    record Captured(ConnectorReadDiscovery discovery, ConnectorReadSelection binding) {}

    private IcebergOriginalEmptyReadFixture() {}

    static Captured capture(CatalogHandle connector, ConnectorSession session, SchemaTableName name) {
        var metadata = connector.getMetadata(session);
        var discovered = metadata.discoverRead(session, name);
        var bound = discovered.binder().bind(session, discovered.handle(),
                identity -> assertThat(identity).isPresent());
        assertThat(bound.state()).isEqualTo(ReadSnapshotState.EMPTY);
        assertThat(bound.snapshotId()).isEmpty();
        assertThat(metadata.bindRead(session, discovered.handle()).state()).isEqualTo(ReadSnapshotState.EMPTY);
        assertThat(metadata.bindReadWithIdentityCheck(session, discovered.handle(), discovered.handle(),
                identity -> assertThat(identity).isPresent()).state()).isEqualTo(ReadSnapshotState.EMPTY);
        metadata.validateReadBinding(session, bound);
        var splits = connector.getSplitManager().getSplits(null, session, discovered.handle(),
                DynamicFilter.ALL, Constraint.EMPTY);
        try {
            assertThat(splits.getNextBatch(16)).isEmpty();
            assertThat(splits.isFinished()).isTrue();
        } finally {
            splits.close();
        }
        return new Captured(discovered, bound);
    }

    static void verifyAfterFirstAppend(CatalogHandle connector, ConnectorSession session, SchemaTableName name,
            Captured captured) {
        var metadata = connector.getMetadata(session);
        metadata.validateReadBinding(session, captured.binding());
        assertThat(captured.discovery().binder().bind(session, captured.discovery().handle(), null).state())
                .isEqualTo(ReadSnapshotState.EMPTY);
        assertThat(metadata.bindRead(session, captured.discovery().handle()).state()).isEqualTo(ReadSnapshotState.EMPTY);
        assertThat(metadata.bindReadWithIdentityCheck(session, captured.discovery().handle(),
                captured.discovery().handle(), identity -> assertThat(identity).isPresent()).state())
                .isEqualTo(ReadSnapshotState.EMPTY);
        var splits = connector.getSplitManager().getSplits(null, session, captured.binding().handle(),
                DynamicFilter.ALL, Constraint.EMPTY);
        try {
            assertThat(splits.getNextBatch(16)).isEmpty();
            assertThat(splits.isFinished()).isTrue();
        } finally {
            splits.close();
        }
        var fresh = metadata.discoverRead(session, name);
        var latest = fresh.binder().bind(session, fresh.handle(), null);
        assertThat(latest.state()).isEqualTo(ReadSnapshotState.SNAPSHOT);
        var target = metadata.getTableHandle(session, name);
        var current = metadata.beginInsert(session, target);
        assertThat(current.tableIdentity()).isPresent();
        assertThat(current.writeBaseSnapshotId().orElseThrow())
                .isEqualTo(latest.snapshotId().orElseThrow());
        var ids = new java.util.ArrayList<Long>();
        var columns = metadata.getColumnHandles(session, target);
        var source = connector.getSplitManager().getSplits(null, session, latest.handle(),
                DynamicFilter.ALL, Constraint.EMPTY);
        try {
            while (!source.isFinished()) {
                for (var split : source.getNextBatch(16)) {
                    var pages = connector.getPageSourceProvider().createPageSource(null, session, split,
                            latest.handle(), java.util.List.of(columns.get("id")), DynamicFilter.ALL);
                    try {
                        while (!pages.isFinished()) {
                            var page = pages.getNextPage();
                            if (page != null) page.rows().forEach(row -> ids.add(row.getLong("id")));
                        }
                    } finally {
                        pages.close();
                    }
                }
            }
        } finally {
            source.close();
        }
        assertThat(ids).containsExactlyInAnyOrder(7L, 9L);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                metadata.beginInsert(session, captured.discovery().handle()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exact current accepted snapshot");
    }
}
