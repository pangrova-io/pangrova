package org.pangrova.connector.lance;

import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceSplitManagerTest extends org.pangrova.testing.testkit.ContainerTestBase {
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path warehouse;

    @Test
    void partitionSplitPinsManifestVersionAndRejectsByteRangeSubstitution() throws Exception {
        var fixture = new LanceManagedSourceFixture("splits_" + java.util.UUID.randomUUID(), warehouse);
        var sdk = new LanceNativeSdkFixture(fixture, warehouse);
        String uri = warehouse.resolve("pinned.lance").toString();
        var input = LancePgSdkTestInputs.stream(warehouse, "pinned-create", 1, 2, 3, 4, 5, 6, 7, 8, 9);
        var allocation = sdk.allocate(input, uri, "pinned-create", org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE,
                0, 0, LancePgSdkTestInputs.SCHEMA);
        var empty = allocation.output().table();
        var fragments = new java.util.ArrayList<byte[]>();
        for (int partition = 0; partition <= 42; partition++) {
            var actual = sdk.allocate(input, uri, "pinned-create", org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE,
                    0, partition, LancePgSdkTestInputs.SCHEMA);
            fragments.add(sdk.write(input, actual));
        }
        var accepted = sdk.accept(allocation, sdk.prepare(allocation, fragments));
        var original = accepted;
        for (long base = 1; base < 7; base++) {
            var appendInput = LancePgSdkTestInputs.stream(warehouse, "pinned-append-" + base, (int) base);
            var append = sdk.allocate(appendInput, uri, "pinned-append-" + base,
                    org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, base, 0, LancePgSdkTestInputs.SCHEMA);
            accepted = sdk.accept(append, sdk.prepare(append, java.util.List.of(sdk.write(appendInput, append))));
        }
        var pinned = fixture.store().load(empty.catalog(), empty.tenantId(), empty.table());
        var page = sdk.scanPage(accepted, java.util.OptionalLong.empty(), 64);
        var actualPartition = page.getPartitionsList().stream().filter(partition -> partition.getPartitionId() == 42)
                .findFirst().orElseThrow();
        assertThat(actualPartition.getPhysicalRows()).isEqualTo(9);
        assertThat(actualPartition.hasVisibleRows()).isTrue();
        assertThat(actualPartition.getVisibleRows()).isEqualTo(9);
        var catalog = fixture.catalog();
        var split = new LanceDataSplit(pinned, new NativeDatasetScanPage.Partition(actualPartition.getPartitionId(),
                actualPartition.getPhysicalRows(), java.util.OptionalLong.of(actualPartition.getVisibleRows())),
                catalog.toByteArray(), accepted.getManifestSha256().getDigest().toByteArray(),
                org.pangrova.protocol.source.SourceSnapshotCodec.decode(accepted, catalog));
        var proto = DataSplit.parseFrom(CanonicalConnectorSplit.from(split).toByteArray());
        assertThat(proto.getSourceSnapshot()).isEqualTo("7");
        assertThat(proto.getOpaqueLocation()).isEqualTo(pinned.datasetUri());
        assertThat(DataSplitProtoCodec.fileDetail(proto).getFileFormat()).isEqualTo(FileFormat.FILE_FORMAT_LANCE);
        assertThat(DataSplitProtoCodec.fileDetail(proto).getScanPartition().getPartitionId()).isEqualTo(42);
        assertThat(DataSplitProtoCodec.fileDetail(proto).getScanPartition().getPhysicalRows()).isEqualTo(9);
        assertThat(DataSplitProtoCodec.fileDetail(proto).getScanPartition().hasVisibleRows()).isFalse();
        assertThat(DataSplitProtoCodec.fileDetail(proto).getScanPartition().getAcceptedSnapshot()).isEqualTo(accepted);
        assertThat(proto.getCatalog()).isEqualTo(catalog);
        assertThat(proto.getStartOffset()).isZero();
        assertThat(proto.getLength()).isZero();
        assertThat(new LancePartitionSplitSource(empty, session("tenant-a"), Optional.empty(), null).isFinished()).isTrue();
        var manager = new LanceSplitManager(Optional.empty(), () -> fixture.store(), empty.catalog(), warehouse.toString());
        assertThatThrownBy(() -> manager.getSplits(ConnectorTransactionHandle.empty(), session("tenant-b"), pinned,
                DynamicFilter.ALL, Constraint.EMPTY)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> manager.getSplits(ConnectorTransactionHandle.empty(), session("tenant-a"), pinned,
                DynamicFilter.ALL, Constraint.EMPTY)).isInstanceOf(IllegalStateException.class).hasMessageContaining("Native control");
        verifyRetainedEnumeration(fixture, sdk, pinned, original, catalog, warehouse.toString());
    }

    private static void verifyRetainedEnumeration(LanceManagedSourceFixture fixture, LanceNativeSdkFixture sdk,
            LanceTableHandle pinned, org.pangrova.protocol.v2.AcceptedSourceSnapshotRef original,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String warehouse) {
        // The accepted historical numeric version and its persisted physical row count survive newer heads.
        var historical = fixture.store().loadSnapshot((LanceTableHandle) pinned.withTimeTravelSnapshot("1"));
        var held = org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset("a".repeat(64));
        var key = LanceCatalogStore.state(historical.table()).key();
        var identity = historical.table().tableIdentity().orElseThrow();
        var retained = fixture.authority().pinRetainedSnapshot(key, 1, identity, held);
        assertThat(retained.reference().membershipId()).isEqualTo(original.getMembershipId());
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var budgets = new java.util.ArrayList<SplitPlanningBudget>();
        var scan = LanceScanTestSupport.controlWithBudget((reference, after, limit, budget) -> {
            calls.incrementAndGet();
            budgets.add(budget);
            try {
                var result = sdk.scanPage(org.pangrova.protocol.source.SourceSnapshotCodec.encode(reference, catalog),
                        after, limit);
                return new NativeDatasetScanPage(result.getVersion(),
                        result.getManifestSha256().getDigest().toByteArray(),
                        result.getPhysicalSchemaSha256().getDigest().toByteArray(), catalog.toByteArray(),
                        result.getTotalPartitions(), result.getPartitionsList().stream().map(partition ->
                                new NativeDatasetScanPage.Partition(partition.getPartitionId(), partition.getPhysicalRows(),
                                        partition.hasVisibleRows() ? java.util.OptionalLong.of(partition.getVisibleRows())
                                                : java.util.OptionalLong.empty()))
                                .toList(), result.getHasMore() ? java.util.OptionalLong.of(result.getNextPartitionId())
                                        : java.util.OptionalLong.empty());
            } catch (Exception failure) {
                throw new IllegalStateException("Actual retained SDK enumeration failed", failure);
            }
        });
        var connector = new LanceConnector(pinned.catalog(), warehouse, Map.of(),
                Optional.of(scan), Optional.of(fixture.authority()));
        var actor = session(pinned.tenantId(), pinned.catalog(), pinned.table().schema());
        var metadata = connector.getMetadata(actor);
        assertThat(metadata.getTableMetadata(actor, historical.table()).columns())
                .containsExactlyElementsOf(historical.table().columns().stream().map(LanceColumn::name).toList());
        assertThat(calls).hasValue(0);
        var selected = metadata.bindRead(actor, historical.table());
        assertThat(selected.statistics().sourceWorkUnits()).isEqualTo(43);
        assertThat(metadata.retainedSnapshotUses(actor, selected)).containsExactly(
                org.pangrova.connector.api.enums.RetainedSnapshotUse.DIRECT_READ);
        var publication = metadata.retainedPublication(actor, selected).orElseThrow();
        assertThat(org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(publication))
                .isEqualTo(org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(retained.reference()));
        assertThat(publication.exactRevisionScopeSha256()).isEqualTo(retained.reference().exactRevisionScopeSha256());
        int before = calls.get();
        var stageBudget = SplitPlanningBudget.standard();
        var historicalSplits = connector.getSplitManager().getBoundSplits(ConnectorTransactionHandle.empty(), actor,
                metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, stageBudget);
        try {
            assertThat(calls).hasValue(before + 1);
            var ids = new java.util.HashSet<Long>();
            long rows = 0;
            long visibleRows = 0;
            while (!historicalSplits.isFinished()) {
                var next = historicalSplits.getNextBatch(16);
                assertThat(next).hasSizeLessThanOrEqualTo(16);
                if (ids.isEmpty()) {
                    assertThat(next).hasSize(1);
                    assertThat(calls).hasValue(before + 1);
                }
                for (var item : next) {
                    var member = (LanceDataSplit) item;
                    assertThat(member.snapshot().membershipId()).isEqualTo(original.getMembershipId());
                    assertThat(ids.add(member.partition().id())).isTrue();
                    rows = Math.addExact(rows, member.partition().physicalRows());
                    visibleRows = Math.addExact(visibleRows, member.partition().visibleRows().orElseThrow());
                    var physical = DataSplitProtoCodec.fileDetail(member.toDataSplit()).getScanPartition();
                    assertThat(physical.getPhysicalRows()).isEqualTo(member.partition().physicalRows());
                    assertThat(physical.hasVisibleRows()).isFalse();
                }
            }
            assertThat(ids).hasSize(43);
            assertThat(rows).isEqualTo(historical.table().rowCount()).isEqualTo(43 * 9L);
            assertThat(visibleRows).isEqualTo(rows);
            assertThat(budgets.subList(before, budgets.size())).hasSize(4)
                    .allSatisfy(budget -> assertThat(budget).isSameAs(stageBudget));
        } finally {
            historicalSplits.close();
            fixture.authority().unpinRetainedSnapshot(key, 1, identity, held);
        }
        assertThatThrownBy(() -> fixture.authority().validateRetainedSnapshot(key, 1, identity, held))
                .isInstanceOf(IllegalStateException.class);
        verifyGenerationOutput(metadata, actor, fixture, historical, original);
    }

    /** Same actual official Native manifest reader; generation hold survives new head and is independently released. */
    private static void verifyGenerationOutput(org.pangrova.connector.api.metadata.ConnectorMetadata metadata,
            ConnectorSession actor, LanceManagedSourceFixture fixture, LanceCatalogStore.Snapshot historical,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef original) {
        var generation = java.util.UUID.randomUUID();
        var attempt = java.util.UUID.randomUUID();
        var owner = org.pangrova.connector.api.index.SnapshotPinOwner.forMaterializationGeneration(generation, attempt);
        var receipt = new org.pangrova.connector.api.metadata.RetainedGenerationOutput.Receipt(
                historical.table().table(), 1, original.getMembershipId(),
                java.util.HexFormat.of().formatHex(original.getManifestSha256().getDigest().toByteArray()), owner);
        var retention = metadata.generationOutputRetention(actor).orElseThrow();
        assertThat(retention.restore(receipt)).isEmpty();
        retention.acquire(receipt);
        retention.acquire(receipt);
        var reopened = retention.restore(receipt).orElseThrow();
        assertThat(reopened.version()).isOne();
        assertThat(reopened.readIdentity()).isEqualTo("lance-v1:" + original.getMembershipId()
                + ":" + receipt.manifestSha256());
        var selected = metadata.bindRead(actor, historical.table());
        retention.requireSelection(receipt, selected);
        var key = org.pangrova.connector.lance.LanceCatalogStore.state(historical.table()).key();
        assertThat(fixture.authority().retainedGenerationOutput(key, receipt)).isPresent();
        retention.release(receipt);
        retention.release(receipt);
        assertThat(retention.restore(receipt)).isEmpty();
        var current = fixture.store().load(historical.table().catalog(), historical.table().tenantId(),
                historical.table().table());
        assertThat(current.version()).isEqualTo(7);
        var retirement = new org.pangrova.connector.api.metadata.RetainedGenerationOutput.Receipt(
                receipt.table(), receipt.version(), receipt.fingerprint(), receipt.manifestSha256(),
                org.pangrova.connector.api.index.SnapshotPinOwner.forMaterializationGeneration(
                        java.util.UUID.randomUUID(), java.util.UUID.randomUUID()));
        retention.acquire(retirement);
        assertThat(retention.finishRetirementWithoutHead(retirement)).isFalse();
        assertThat(fixture.authority().retainedGenerationOutput(key, retirement)).isPresent();
        metadata.dropTable(actor, current); // existing Lance metadata-only retirement, no object deletion
        assertThat(fixture.authority().retainedGenerationOutput(key, retirement)).isPresent();
        assertThat(retention.finishRetirementWithoutHead(retirement)).isTrue();
        assertThat(fixture.authority().retainedGenerationOutput(key, retirement)).isEmpty();
        assertThat(retention.finishRetirementWithoutHead(retirement)).isTrue();
        var unknown = new org.pangrova.connector.api.metadata.RetainedGenerationOutput.Receipt(
                retirement.table(), retirement.version(), retirement.fingerprint(), retirement.manifestSha256(),
                org.pangrova.connector.api.index.SnapshotPinOwner.forMaterializationGeneration(
                        java.util.UUID.randomUUID(), java.util.UUID.randomUUID()));
        assertThat(retention.finishRetirementWithoutHead(unknown)).isFalse();
        var replacement = new LanceTableHandle(current.catalog(), current.tenantId(), current.table(),
                java.util.UUID.randomUUID().toString(), current.datasetUri() + "-replacement",
                current.columns(), current.properties(), current.schemaFence(), 0, 1, 0);
        fixture.store().create(replacement);
        assertThat(retention.finishRetirementWithoutHead(retirement)).isFalse();
        assertThat(fixture.store().load(current.catalog(), current.tenantId(), current.table()).tableId())
                .isEqualTo(replacement.tableId());
    }

    static ConnectorSession session(String tenant) {
        return session(tenant, "lance_catalog", "db");
    }

    private static ConnectorSession session(String tenant, String catalog, String schema) {
        return new ConnectorSession() {
            @Override
            public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return java.util.Optional.empty();
            }

            @Override public String getUser() { return "test-user"; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of(schema); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant); }
        };
    }
}
