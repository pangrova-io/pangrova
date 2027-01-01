// SPDX-License-Identifier: Apache-2.0
package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.indexing.ddl.ManagedIndexDeclarations;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.coordinator.metadata.LanceScalarIndexTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.LanceOfficialBtreeIssuance;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeRetainedManifestScan;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceScalarIndexObserveResult;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexRetireResult;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import static org.pangrova.protocol.v2.RuntimeCommandType.*;

/** One original SQL, a signed builder and a different signed observer over a single exact source. */
record MetaOfficialOssBtreePublication(MetaOfficialOssBtreeOriginal.Qualified original,
        MetaBtreeWorkerCommands.Pair workers, CatalogDescriptor catalog, SourceSnapshot snapshot,
        SourceTableState target, AcceptedSourceClosure closure, Instant deadline,
        MetaCallDeadline workflow, Runnable current) {
    private static final LanceScalarIndexProposal.Budget BUDGET =
            new LanceScalarIndexProposal.Budget(8L << 20, 8L << 20, 8, 320L << 10);

    static StatementResult create(CreateIndexStatement ddl, StatementExecutionContext context,
            CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
            MetaIndexDeclarations.LanceInput input, SecretResolver secrets) {
        var runtime = catalogs.indexWorkRuntime();
        var workers = input.controls().scalarWorkers(runtime);
        var capture = MetaOfficialOssBtreeOriginal.capture(ddl, context, catalogs, projection, workers.roles());
        var original = capture.qualify(context, catalogs);
        var name = capture.selected().name();
        var deployment = new SourceCatalogDeployment(name.catalog(), name.catalogIncarnation(), name.catalogRevision());
        var catalog = projection.requireLancePublication(deployment, name.tenant());
        var access = catalogs.compactionAccess(name.tenant(), name.principal(), name.catalog(), name.schema(), name.table());
        var admitted = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        if (access.runtime() != runtime || !admitted.owner().equals(capture.selected().owner())
                || !admitted.acceptanceSha256().equals(capture.selected().acceptance())
                || access.revision() != name.authorizationRevision()) {
            throw new SecurityException("Changed original OSS B-tree owner");
        }
        var until = java.util.stream.Stream.of(access.deadline(), admitted.admissionExpiry(),
                admitted.owner().anchor().expiresAt()).min(Instant::compareTo).orElseThrow()
                .truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        access.workflow().limit(until);
        Runnable current = () -> {
            workers.requireCurrent().run();
            access.requireLive();
            if (!admitted.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))
                    || !catalog.equals(projection.requireLancePublication(deployment, name.tenant()))) {
                throw new SecurityException("Changed original OSS B-tree source");
            }
        };
        current.run();
        var head = capture.source().head();
        var key = new SourceTableKey(name.tenant(), new SchemaTableName(name.schema(), name.table()));
        var declaration = MetaLanceInsert.declaration(key, head);
        try (var lease = input.inventory().acquireService(catalog.provider(), LanceDeclarationFormat.class).orElseThrow()) {
            var base = lease.call(format -> format.project(catalog.name(), declaration, head.version(), head.rows()));
            if (!Sha256Digests.sha256Hex(base.payload()).equals(head.payloadSha256())
                    || base.revision() != head.revision()) {
                throw new SecurityException("Changed B-tree physical source payload");
            }
            var target = lease.call(format -> format.project(catalog.name(), declaration,
                    Math.incrementExact(head.version()), head.rows()));
            var accepted = MetaLanceInsert.snapshot(catalog, base, head).orElseThrow();
            var scope = new CatalogObjectMembership.Scope(head.storageScope(), head.uri());
            var data = capture.source().data();
            var required = data.stream().map(member ->
                    new CatalogObjectMembership.Required(member.uri(), member.revision().sizeBytes()));
            var members = CatalogObjectMembership.verifyExact(scope, required.iterator(), data.iterator());
            var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(accepted),
                    head.parent().orElseThrow().manifest(), members.objectCount(scope), members.digest(scope));
            var publication = new MetaOfficialOssBtreePublication(original, workers, catalog,
                    new SourceSnapshot(base, accepted), target, closure, until, access.workflow(), current);
            return publication.execute(runtime.sourcePublicationAuthority().lanceDeclarations(), secrets);
        } catch (IOException uncertain) {
            throw new CatalogBackendException("Original B-tree result is unconfirmed; do not resubmit", uncertain);
        }
    }

    private DatasetScanPartitionsRequest scan(SecurityContext security) {
        var source = original.source().selected();
        var table = new QualifiedTableName(catalog.name(), source.name().schema(), source.name().table());
        var scope = DeferredAuthorizationScope.raw(table, Set.of("id"), table);
        var binding = CatalogExecutionBindingFactory.from(catalog);
        var accepted = snapshot.reference();
        var anchor = source.owner().anchor();
        var worker = workers.release().observer().worker();
        var scan = DatasetScanPartitionsRequest.newBuilder().setCatalog(binding).setSecurity(security)
                .setDatasetUri(accepted.datasetUri()).setVersion(accepted.version())
                .setPhysicalSchemaSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(accepted.schemaSha256())))
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(accepted, binding))
                .setPageSize(1).setIncludeOriginalFields(true)
                .setOriginalSchemaAuthorizationScope(ByteString.copyFrom(DeferredAuthorizationScopeCodec.encode(scope)))
                .setOriginalOssSelectedOwner(LanceOssSelectedPartitionPlanOwner.newBuilder()
                        .setExecutionId(anchor.executionId()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                                .setFencingToken(anchor.fencingToken()))
                        .setControlEpoch(workers.epoch()).setWorkerId(worker.workerId())
                        .setWorker(worker.workerExecutionIdentity().toProto()))
                .setDeadlineEpochMs(deadline.toEpochMilli());
        NativeRetainedManifestScan.attachQualifiedOssSelected(scan, accepted, closure,
                NativeRetainedManifestScan.MAX_METADATA_BYTES);
        return scan.build();
    }

    private StatementResult execute(LanceDeclarationClient api, SecretResolver secrets) throws IOException {
        var selection = original.source().selected();
        var anchor = selection.owner().anchor();
        var security = SecurityContext.newBuilder().setTenantId(selection.name().tenant())
                .setPrincipal(selection.name().principal()).build();
        var scan = scan(security);
        current.run();
        var schema = api.issueOriginalOssBtreeSchema(original.receipt(), scan, deadline, workflow);
        var response = workers.call(RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS, scan, deadline, schema, workflow);
        var fields = NativeRetainedManifestScan.observation(scan, response).schema().orElseThrow();
        var id = fields.fields().stream().filter(field -> field.name().equals("id")).findFirst().orElseThrow();
        var proposal = new LanceScalarIndexProposal(anchor.executionId(), security.getPrincipal(), snapshot,
                target, closure, original.source().source().data(), id.fieldId(), id.name(), selection.index(),
                SourceScalarIndexKind.BTREE, BUDGET);
        var lease = new LanceScalarIndexEvidence.Lease(anchor.ownerId(), anchor.ownerIncarnation(),
                anchor.fencingToken(), workers.epoch(), deadline.toEpochMilli());
        var now = Instant.now();
        long timestamp = Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
        var build = LanceScalarIndexEvidence.request(proposal, scan.getCatalog(), security, lease,
                workers.builder(), timestamp);
        current.run();
        var issued = schema.prepare(Sha256Digests.sha256Hex(target.payload()),
                response.getPayload().unpack(DatasetScanPartitionsResult.class), build.wire(), workflow);
        var result = workers.call(RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX, build.wire(), deadline, issued, workflow);
        var prepared = LanceScalarIndexEvidence.prepared(build,
                result.getPayload().unpack(LanceScalarIndexPrepareResult.class));
        var joined = issued.prepared(prepared.wire(), workflow);
        var slots = new Slots(joined);
        var verified = LanceScalarIndexTransfer.publish(catalog, secrets, prepared, slots);
        current.run();
        var read = LanceScalarIndexEvidence.observe(prepared, verified, lease, workers.observer(),
                BUDGET.sourceReadBytes() + BUDGET.indexBytes() + BUDGET.metadataBytes());
        var observing = slots.acknowledged.observe(read.wire(), workflow);
        var observation = workers.call(RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX,
                read.wire(), deadline, observing, workflow);
        var observed = LanceScalarIndexEvidence.observed(read,
                observation.getPayload().unpack(LanceScalarIndexObserveResult.class));
        var retained = observing.observed(observed.wire(), workflow);
        current.run();
        var published = retained.publish(workflow);
        // PUBLISH resolution checks the exact new head, version index, slots and original SELECT+ALTER.
        // Ordinary APPEND history requires INSERT and cannot stand in for this DDL proof.
        published.requireOriginal(workflow);
        current.run();
        var retire = LanceScalarIndexEvidence.retire(observed, lease);
        var retired = workers.call(RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX,
                retire, deadline, published, workflow).getPayload().unpack(LanceScalarIndexRetireResult.class);
        LanceScalarIndexEvidence.requireRetired(observed, retired);
        published.retire(retire, retired, workflow).requireOriginal(workflow);
        current.run();
        var name = selection.name();
        return StatementResult.fromRows(ManagedIndexDeclarations.createResult(proposal.indexId(), IndexState.READY),
                new QualifiedTableName(name.catalog(), name.schema(), name.table()).toString(), StatementCategory.INDEX);
    }

    private final class Slots implements LanceScalarIndexTransfer.Slots {
        private final LanceOfficialBtreeIssuance prepared;
        private LanceOfficialBtreeIssuance.Slot active;
        private LanceOfficialBtreeIssuance acknowledged;

        Slots(LanceOfficialBtreeIssuance prepared) { this.prepared = prepared; }
        @Override public void requireCurrent() { current.run(); }
        @Override public void start(int ordinal, UUID id, Optional<LanceScalarIndexMemberPutRequest> request) {
            if (active != null) throw new IllegalStateException("Prior B-tree slot remains unresolved");
            active = prepared.start(ordinal, id, request, workflow);
        }
        @Override public LanceScalarIndexMemberPutResult submit(LanceScalarIndexMemberPutRequest request)
                throws IOException {
            return workers.call(RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER, request, deadline,
                    active.started(), workflow).getPayload().unpack(LanceScalarIndexMemberPutResult.class);
        }
        @Override public void acknowledge(CatalogObjectMembership.ExactReceipt verified,
                Optional<LanceScalarIndexMemberPutResult> member) {
            var receipt = NativeDatasetReadReceiptCodec.encodeObject(snapshot.reference().datasetUri(), verified);
            acknowledged = active.acknowledge(receipt, member, workflow);
            active = null;
        }
    }
}
