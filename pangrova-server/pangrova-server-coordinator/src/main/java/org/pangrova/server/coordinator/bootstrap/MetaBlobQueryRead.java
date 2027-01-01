package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceBlobReaderClient;
import org.pangrova.metastore.client.LanceDeclarationClient.Observed;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentReadSnapshot;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import java.util.Optional;
import java.util.function.Function;

/** One already admitted SQL owner's native P2 read. An APPEND authority is never a read pin. */
final class MetaBlobQueryRead {
    private MetaBlobQueryRead() {}

    static WorkerNativeDatasetControl.OriginalExtentReader open(CoordinatorMetaCatalogAuthority.Access access,
            CatalogDescriptor descriptor, QualifiedTableName table, ConnectorSession session,
            QueryStateMachine original, Observed expected, int field, int purpose, MetaSourceObjects frames,
            Function<Observed, ExtentReadSnapshot> reopen, MetaBlobGenesis deployment) {
        var observed = expected.blobParent().orElseThrow(MetaBlobQueryRead::denied);
        if (observed.field() != field || expected.version() <= 0) throw denied();
        var claimed=acquire(access,descriptor,table,session,original,expected.uuid(),expected.version(),field,purpose);
        return openHeld(access,descriptor,table,session,original,claimed,expected,purpose,frames,reopen,deployment);
    }

    record Claimed(LanceBlobReaderClient.Pin pin,Runnable local) {}
    static Claimed acquire(CoordinatorMetaCatalogAuthority.Access access,CatalogDescriptor descriptor,QualifiedTableName table,
            ConnectorSession session,QueryStateMachine original,java.util.UUID uuid,long version,int field,int purpose) {
        var owner = session.getQueryAuthority().orElseThrow();
        var runtime = access.runtime();
        var grant = original.journalGrant();
        var queued = original.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        var acceptance = original.journalAcceptanceSha256(queued);
        Runnable local = () -> {
            access.requireLive();
            if (owner.isClosed() || original.connectorAuthority() != owner || !original.hasJournalOwnership()
                    || !owner.queryId().equals(grant.executionId()) || !original.journalGrant().equals(grant)
                    || !original.isOwnedBy(access.principal()) || !access.tenant().equals(original.getTenantId())
                    || !acceptance.equals(original.journalAcceptanceSha256(queued))
                    || !session.getUser().equals(access.principal())
                    || !access.tenant().equals(session.getProperties().get("tenant_id"))
                    || !descriptor.name().equals(table.catalog())
                    || !access.catalog(table.catalog()).filter(c -> c.matches(descriptor)).isPresent()
                    || !access.canSelectTable(table.catalog(), table.schema(), table.table())) throw denied();
        };
        local.run();
        var actor = MetaQueryOwner.from(runtime).requireOwner(grant,owner.queryId(),access.deadline());
        var claim = new LanceBlobReaderClient.Request(actor, acceptance, access.principal(), access.tenant(),
                access.revision(), descriptor.name(), descriptor.incarnationId(), descriptor.revision(),
                table.schema(), table.table(), uuid, version, field, purpose);
        var pin = runtime.sourcePublicationAuthority().originalBlobReaders().acquire(claim,access.deadline(),access.workflow());
        return new Claimed(pin,local);
    }

    static WorkerNativeDatasetControl.OriginalExtentReader openHeld(CoordinatorMetaCatalogAuthority.Access access,
            CatalogDescriptor descriptor, QualifiedTableName table, ConnectorSession session,QueryStateMachine original,
            Claimed claimed,Observed expected,int purpose,MetaSourceObjects frames,Function<Observed,ExtentReadSnapshot> reopen,
            MetaBlobGenesis deployment) {
        var pin=claimed.pin();var local=claimed.local();var runtime=access.runtime();var grant=original.journalGrant();
        if(!pin.request().uuid().equals(expected.uuid()) || pin.request().snapshot()!=expected.version()
                || pin.request().purpose()!=purpose || expected.blobParent().orElseThrow().field()!=pin.request().field()
                || !pin.request().table().equals(table.table()) || !pin.request().schema().equals(table.schema()))throw denied();
        Runnable current = () -> {
            local.run();
            var checked = runtime.sourcePublicationAuthority().lanceDeclarations().originalReader(
                    runtime.sourceActor(access.deadline()),pin,expected.physicalId(),expected.uri(),
                    Optional.empty(),Optional.empty(),access.deadline(),access.workflow());
            if (!checked.creator().equals(expected) || checked.frame().isPresent()) throw denied();
            local.run();
        };
        current.run();
        var held = reopen.apply(expected);
        var receipts = new MetaBlobOriginalReceipts(runtime,pin,frames,expected,held,reopen,current,
                access.deadline(),access.workflow());
        var identity = ExecutionOwnerIdentity.newBuilder().setOwnerId(grant.ownerId())
                .setOwnerIncarnation(grant.ownerIncarnation()).setFencingToken(grant.fencingToken()).build();
        return WorkerNativeDatasetControl.originalMetaExtentReader(descriptor,session,deployment.workers(),
                deployment.client(),deployment.ossReader(),held,identity,runtime.executionAuthorityEpoch(),
                Math.min(access.deadline().toEpochMilli(),grant.expiresAt().toEpochMilli()),receipts,current,purpose,
                (worker,role,actual)->{
                    current.run();var proof=runtime.lancePublication().originalReaderWorker(worker,role,actual.deadline());
                    return runtime.sourcePublicationAuthority().originalBlobReaders().issue(LanceBlobReaderClient.RuntimeGrant.query(pin),proof,actual,access.workflow());
                });
    }
    private static SecurityException denied() { return new SecurityException("Missing original SQL Blob read authority"); }
}
