package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts.ScalarQualification;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceScalarRead;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.OriginalEquality;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** A single SDK selection for the original admitted query. A lost planning reply cannot start another call. */
final class MetaBtreeSelection {
    private final ConnectorQueryAuthority owner;
    private final CatalogDescriptor catalog;
    private final LanceScalarRead.Btree index;
    private final SourceSnapshot snapshot;
    private final List<DataSplit> partitions;
    private final AtomicBoolean entered = new AtomicBoolean();
    private final AtomicReference<Planned> issued = new AtomicReference<>();

    private record Planned(DataSplit split, ScalarReadTarget worker, Runnable current) {}

    MetaBtreeSelection(ConnectorQueryAuthority owner, CatalogDescriptor catalog, LanceScalarRead.Ordinary original,
            LanceScalarRead.Btree index, Optional<Path> plugins, DatasetScanPartitionsResult result) {
        this.owner = owner;
        this.catalog = catalog;
        this.index = index;
        var src = original.source();
        var key = new SourceTableKey(src.tenant(), new SchemaTableName(src.schema(), src.table()));
        var head = index.members().head();
        var table = MetaLanceCreation.installed(plugins, format -> format.project(catalog.name(),
                MetaLanceInsert.declaration(key, head), head.version(), head.rows()));
        if (!Sha256Digests.matchesSha256(table.payload(), head.payloadSha256()) || table.revision() != head.revision()
                || table.rows() != head.rows() || result.getPartitionsCount() == 0) throw denied();
        snapshot = new SourceSnapshot(table, MetaLanceInsert.snapshot(catalog, table, head).orElseThrow());
        var binding = CatalogExecutionBindingFactory.from(catalog);
        var accepted = SourceSnapshotCodec.encode(snapshot.reference(), binding);
        var name = src.catalog() + "." + src.schema() + "." + src.table();
        partitions = result.getPartitionsList().stream().map(part -> {
            var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                    .setScanPartition(part.toBuilder().clearOrdinaryLanceScalarPin().setAcceptedSnapshot(accepted)).build();
            var input = new DataSplitProtoCodec.FileSplitInput("lance", name, Long.toString(table.version()),
                    table.tableId() + ":" + part.getPartitionId(), table.datasetUri(), 0, 0, Map.of(), detail);
            return DataSplitProtoCodec.buildFileSplit(input).toBuilder().setCatalog(binding).build();
        }).toList();
    }

    List<DataSplit> partitions() { return partitions; }

    static Optional<ScalarQualification> qualify(MetaOrdinaryLanceEvidence evidence, ConnectorQueryAuthority owner,
            SourceTableKey key, AcceptedSourceSnapshot source, OriginalEquality predicate, ScalarReadTarget worker,
            MetaNativeDatasetAuthorities.EligibleReads roles, WorkerNativeDatasetControl.Dependencies dependencies,
            NativeDatasetControlClient client, MetaBtreeWorkerCommands commands, Runnable active) {
        if (!predicate.fieldName().equals("id")) return Optional.empty();
        try (var ignored = owner.enterOperation()) {
            var selected = original(evidence);
            if (selected.owner != owner || owner.isClosed() || !selected.partitions.equals(evidence.splits())) throw denied();
            Runnable current = () -> {
                active.run();
                if (owner.isClosed() || original(evidence) != selected) throw denied();
            };
            var held = new MetaObservedBtreeCatalog(selected.catalog, roles, selected.snapshot, selected.index, owner, current);
            var pin = new SnapshotPinOwner("index-read:" + owner.queryId(), 0, source.membershipId());
            var field = held.pinObservedScalarIndex(key, source, predicate.fieldName(), owner.queryId(), pin, 1)
                    .orElseThrow(MetaBtreeSelection::denied);
            var port = new WorkerNativeDatasetControl(selected.catalog, dependencies, client, held);
            return Optional.of(new ScalarQualification(owner, SourceRetentionIdentity.from(source), pin, field, worker,
                    "", Optional.of((session, request) -> {
                        if (session.getQueryAuthority().orElseThrow() != owner || !request.pin().equals(pin)
                                || !request.key().equals(key) || !request.worker().equals(worker)
                                || !request.equality().equals(predicate) || request.fieldId() != field
                                || !selected.partitions.equals(request.originalSplits())
                                || !Sha256Digests.matchesSha256(request.originalPlan().toByteArray(), evidence.planSha256())
                                || !selected.entered.compareAndSet(false, true)) throw denied();
                        current.run();
                        var split = port.planScalarRead(session, request, (target, command, deadline) ->
                                commands.dispatch(client, target, command, deadline, () -> {
                                    current.run();
                                    requireControlOwner(evidence, command);
                                })).orElseThrow(MetaBtreeSelection::denied);
                        current.run();
                        if (!selected.issued.compareAndSet(null, new Planned(split, worker, active))) throw denied();
                        return Optional.of(split);
                    })));
        }
    }

    private static void requireControlOwner(MetaOrdinaryLanceEvidence evidence,
            org.pangrova.protocol.v2.RuntimeCommand command) {
        try {
            var plan = command.getPayload().unpack(org.pangrova.protocol.v2.LanceScalarIndexReadControlRequest.class);
            var source = evidence.selection();
            var access = evidence.catalogs().read(source.tenant(), source.principal());
            var runtime = access.runtime();
            var actual = runtime.currentReadOwner(plan.getExecutionId(), access.deadline(), access.workflow());
            var expected = plan.getExecutionOwner();
            if (!source.queryPin().orElseThrow().queryId().equals(plan.getExecutionId())
                    || !source.tenant().equals(plan.getSecurity().getTenantId())
                    || !source.principal().equals(plan.getSecurity().getPrincipal())
                    || access.revision() != source.authorizationRevision()
                    || !actual.ownerId().equals(expected.getOwnerId())
                    || !actual.ownerIncarnation().equals(expected.getOwnerIncarnation())
                    || actual.fencingToken() != expected.getFencingToken()
                    || runtime.executionAuthorityEpoch() != plan.getControlEpoch()
                    || actual.expiresAt().toEpochMilli() < plan.getPlan().getDeadlineEpochMs()
                    || plan.getPlan().getDeadlineEpochMs() <= System.currentTimeMillis()) throw denied();
            access.requireLive();
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw denied();
        }
    }

    private static MetaBtreeSelection original(MetaOrdinaryLanceEvidence evidence) {
        var selection = evidence.selection();
        var catalogs = evidence.catalogs();
        var access = catalogs.read(selection.tenant(), selection.principal());
        return catalogs.protectedLance().orElseThrow().ordinary.require(access, selection)
                .btree().orElseThrow(MetaBtreeSelection::denied);
    }

    void requireIssued(TaskRequest task) {
        var planned = issued.get();
        if (planned == null || owner.isClosed() || !task.getSplitsList().equals(List.of(planned.split()))
                || !planned.worker().identity().equals(task.getAttempt().getWorkerExecutionIdentity())) throw denied();
        planned.current().run();
    }

    private static SecurityException denied() {
        return new SecurityException("B-tree selection differs from the original SQL owner or its selected Worker");
    }
}
