package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.OrdinaryIcebergAppendClient;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** First no-snapshot to positive SDK APPEND. No second journal and no fallback catalog writer. */
record MetaOrdinaryIcebergCommit(
        Approval approval,
        CatalogDescriptor descriptor,
        PluginConnectorHandleFactory factory,
        IcebergOriginalSdkWriteDeployment deployment,
        Map<String, String> resolvedCatalog,
        Supplier<CoordinatorMetaCatalogAuthority.Access> current,Optional<MetaIcebergNativeMembership> proofReader) {
    @Override
    public String toString() {
        return "MetaOrdinaryIcebergCommit[private original writer]";
    }

    OrdinaryIcebergAppendClient.NativeOriginal originalRedo(org.pangrova.metastore.client.WriteQualityRules.Original original,
            CoordinatorMetaCatalogAuthority.Access access) throws IOException {
        var parent=MetaManagedInsert.ordinaryParent(approval);var input=MetaManagedInsert.ordinaryFirstInput(approval);
        if(!parent.identity().tableUuid().equals(original.scope().tableUuid())
                ||!parent.identity().tableRoot().equals(input.table().location()))throw new SecurityException("Changed original native parent");
        var owner=new OrdinaryIcebergAppendClient.Owner(original,input.snapshot().writePolicy().orElseThrow(),input.snapshot().headSha256(),
                parent.identity().tableRoot(),parent.metadata().uri(),new TransferObject(input.metadata(),input.metadataSha256()));
        access.workflow().limit(input.expiresAt());access.requireLive();
        return access.runtime().icebergAppends().nativeOriginal(owner,access.deadline(),access.workflow());
    }

    CommittedWrite reportedCommit(WriteCommitEntry entry) {
        var original=IcebergOriginalWriteIntent.of(entry.catalogName(),entry.tableName(),entry.writeMode(),entry.commitContext(),entry.fragments());
        try(var service=factory.acquireService(descriptor.provider(),IcebergOriginalSdkWriteFormat.class).orElseThrow()){
            return service.call(format->format.committedWrite(original));
        }
    }

    CommittedWrite commit(WriteCommitEntry entry, MetaWriteJournal.Selected journal) {
        var permit = journal.permit();
        var write = permit.original();
        var scope = write.scope();
        var parent = MetaManagedInsert.ordinaryParent(approval);
        var input = MetaManagedInsert.ordinaryFirstInput(approval);
        var access = current.get();
        var deadline = access.deadline();
        var workflow = access.workflow();
        workflow.limit(input.expiresAt());
        if (!approval.receipt().equals(entry.authorizationReceipt())
                || parent.initial() != input.snapshot().ordinaryFirstWrite()
                || entry.baseSnapshotId()!=input.snapshot().snapshotId() || parent.identity().snapshot()!=entry.baseSnapshotId()
                || !input.uuid().equals(scope.tableUuid())
                || !input.table().location().equals(parent.identity().tableRoot())
                || !entry.queryId().equals(write.owner().anchor().executionId())
                || !entry.tenantId().equals(scope.tenant())
                || !entry.principal().equals(scope.principal())
                || !entry.commitFingerprint().equals(write.commitFingerprint())
                || !entry.catalogName().equals(scope.catalog())
                || !entry.tableName().equals(scope.schema() + "." + scope.table())
                || !entry.writeMode().equals("INSERT")
                || entry.cdcSource() != null
                || entry.copyFile() != null
                || !input.snapshot().ordinaryWrite()
                || write.expectedHeadRevision()!=input.snapshot().headRevision()
                || !parent.initial() && parent.identity().sequence()!=input.snapshot().positiveParent().orElseThrow().sequence()) {
            throw new SecurityException("Original foreground first APPEND was replaced");
        }
        var declaration = descriptor.sourceDeclaration();
        deployment.requireQualified(descriptor, scope.tenant());
        var drafts = deployment.requireDrafts();
        var plan =
                new CatalogWriteObjectReservation.Plan(
                        entry.queryId(),
                        entry.commitFingerprint(),
                        declaration.deployment(),
                        scope.tenant(),
                        scope.schema(),
                        scope.table(),
                        scope.tableUuid(),
                        input.uuid(),
                        entry.baseSnapshotId(),
                        input.metadata().provider(),
                        new CatalogObjectMembership.Scope(
                                input.metadata().scopeSha256(), input.table().location()));
        var owner =
                new OrdinaryIcebergAppendClient.Owner(
                        write,
                        input.snapshot().writePolicy().orElseThrow(),
                        input.snapshot().headSha256(),
                        plan.scope().tableRoot(),
                        parent.metadata().uri(),
                        new TransferObject(input.metadata(), input.metadataSha256()));
        var slotsClient = access.runtime().icebergAppends();
        Runnable live =
                () -> {
                    var observed = MetaManagedInsert.ordinaryFirstInput(approval);
                    if (!input.snapshot().equals(observed.snapshot())
                            || !input.metadata().equals(observed.metadata())
                            || !input.metadataSha256().equals(observed.metadataSha256())
                            || !input.uuid().equals(observed.uuid())
                            || !input.table().equals(observed.table())
                            || !input.columns().equals(observed.columns())) {
                        throw new SecurityException("Changed ordinary Iceberg first-append parent");
                    }
                    workflow.limit(observed.expiresAt());
                    current.get().requireLive();
                    workflow.requireLive();
                };
        var authority =
                new MetaOrdinaryIcebergSlots(plan, slotsClient, owner, deadline, workflow, live);
        var original =
                IcebergOriginalWriteIntent.of(
                        entry.catalogName(),
                        entry.tableName(),
                        entry.writeMode(),
                        entry.commitContext(),
                        entry.fragments());
        try (var service =
                factory.acquireService(descriptor.provider(), IcebergOriginalSdkWriteFormat.class)
                        .orElseThrow()) {
            return service.call(
                    format -> {
                        try {
                            Map<String,CatalogObjectMembership.Receipt> prior=Map.of();
                            if(input.snapshot().positiveParent().isPresent()){
                                var positive=input.snapshot().positiveParent().orElseThrow();
                                prior=proofReader.orElseThrow(()->new SecurityException("No original PIM1 proof provider"))
                                        .archive().original(MetaManagedInsert.positiveEvidence(input,positive),positive.sequence(),live,workflow);
                            }
                            var retained =
                                    MetaOrdinaryIcebergPublication.prepare(
                                                    format,
                                                    declaration,
                                                    authority,
                                                    parent,
                                                    original,
                                                    resolvedCatalog,
                                                    drafts,
                                                    deployment.spoolLimit(),
                                                    live,prior,()->{
                                                        var pending=MetaOrdinaryNativeProducer.admit(this,journal,entry,
                                                            slotsClient,owner,access.runtime().sourcePublicationAuthority(),deadline,workflow,live);
                                                        authority.bindNative(access.runtime().nativeOriginalSlots(pending.write(),pending.originalOperation(),deadline,workflow,live));
                                                    })
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "No data was published; an"
                                                                        + " original no-change"
                                                                        + " journal receipt is"
                                                                        + " required"));
                            var meta = retained.members().get(retained.metadataUri());
                            if (!meta.namespaceId().equals(plan.scope().namespaceId())
                                    || !retained.metadataUri().equals(meta.uri())) {
                                throw new SecurityException(
                                        "Original SDK metadata is outside the selected table");
                            }
                            var revision =
                                    new org.pangrova.common.file.ExactObjectRevision(
                                            plan.provider(),
                                            meta.namespaceId(),
                                            java.net
                                                    .URI
                                                    .create(meta.uri())
                                                    .getRawPath()
                                                    .substring(1),
                                            meta.version(),
                                            meta.bytes());
                            authority.nativeSlots().finish(retained,parent,original,drafts,deployment.spoolLimit());
                            var proof =
                                    slotsClient.prepared(
                                            owner,
                                            retained.metadataUri(),
                                            new TransferObject(revision, meta.sha256()),
                                            retained.snapshot(),
                                            retained.sequence(),
                                            retained.digest(),
                                            deadline,
                                            workflow);
                            live.run();
                            var client = access.runtime().managedIcebergCatalogAuthority();
                            var action =
                                    new ManagedIcebergCatalogIntentCodec.CommitTable(
                                            scope.schema(),
                                            scope.table(),
                                            scope.tableUuid(),
                                            write.expectedHeadRevision(),
                                            parent.metadata().uri(),
                                            2,
                                            retained.metadataUri(),
                                            Optional.of(permit),
                                            Optional.empty(),
                                            Optional.empty(),
                                            Optional.of(proof));
                            var proposal =
                                    client.intent(
                                            scope.tenant(),
                                            scope.principal(),
                                            scope.catalog(),
                                            scope.catalogIncarnation(),
                                            write.catalogRevision(),
                                            action);
                            var operation = ManagedIcebergCatalogAuthorityClient.newOperation();
                            journal.bindOrdinaryPreparation(this, proof);
                            journal.candidate(proposal, operation, deadline, workflow);
                            var result = client.mutate(proposal, operation, deadline, workflow);
                            if (result
                                    instanceof
                                    ManagedIcebergCatalogAuthorityClient.Committed committed) {
                                if (committed.receipt().headRevision() != Math.addExact(write.expectedHeadRevision(),1)
                                        || !retained.metadataUri()
                                                .equals(committed.receipt().metadataLocation()))
                                    throw new SecurityException(
                                            "Committed receipt differs from the first positive SDK"
                                                + " snapshot");
                                journal.confirm();
                            } else if (result
                                            instanceof
                                            ManagedIcebergCatalogAuthorityClient.Unavailable
                                                    unavailable
                                    && unavailable.mayHaveCommitted()) {
                                var receipt =
                                        journal.resolve(proposal, operation, deadline, workflow);
                                if (receipt.outcome()
                                                != org.pangrova.connector.api.metadata
                                                        .ManagedTableCatalogAuthority.Outcome
                                                        .APPLIED
                                        || receipt.headRevision() != Math.addExact(write.expectedHeadRevision(),1)
                                        || !retained.metadataUri()
                                                .equals(receipt.metadataLocation()))
                                    throw new IllegalStateException(
                                            "Original ordinary Iceberg proposal remains"
                                                + " unresolved");
                                journal.confirm();
                            } else {
                                throw new IllegalStateException(
                                        "Original ordinary Iceberg positive snapshot CAS was not"
                                            + " accepted");
                            }
                            journal.requireCommitted();
                            return format.committedWrite(original);
                        } catch (IOException failure) {
                            throw new UncheckedIOException(
                                    "Cannot verify first ordinary Iceberg APPEND", failure);
                        }
                    });
        }
    }
}
