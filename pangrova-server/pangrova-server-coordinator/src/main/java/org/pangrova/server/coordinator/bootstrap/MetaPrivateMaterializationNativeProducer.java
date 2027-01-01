package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import java.util.Map;
import org.pangrova.metastore.client.ManagedFormatIntentCodec;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.TransferObject;
import java.util.Optional;
import org.pangrova.metastore.client.MaterializationDefinitionClient;
import org.pangrova.metastore.client.PrivateMaterializationNativeClient;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Supplier;

/** The original accepted refresh may create one durable Pending SDK journal, not a provider grant. */
record MetaPrivateMaterializationNativeProducer(MetaManagedInsert.RefreshSelected approval,
        MaterializationDefinitionClient.Intent refresh,Supplier<CoordinatorMetaCatalogAuthority.Access> current,
        CatalogDescriptor descriptor,PluginConnectorHandleFactory factory,IcebergOriginalSdkWriteDeployment deployment,
        Map<String,String> resolvedCatalog) {
    MetaPrivateMaterializationNativeProducer {
        Objects.requireNonNull(approval);Objects.requireNonNull(refresh);Objects.requireNonNull(current);
        Objects.requireNonNull(descriptor);Objects.requireNonNull(factory);Objects.requireNonNull(deployment);
        resolvedCatalog=Map.copyOf(resolvedCatalog);
    }

    CommittedWrite commit(MetaWriteJournal.Selected selected,WriteCommitEntry entry) {
        try {
            var planned=plan(admit(selected,entry),entry);
            var retained=prepareOriginal(planned);
            return publish(selected,entry,planned,retained);
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Original private materialization native admission remains unconfirmed",failure);
        }
    }

    /** The exact physical SDK plan comes from the original elected output and committed private admission.
     * It is never constructed from a provider listing, caller-supplied candidate or the ordinary seed role. */
    record Planned(PrivateMaterializationNativeClient.Original admitted,CatalogWriteObjectReservation.Plan plan,
            IcebergOriginalWriteIntent original,IcebergOriginalWriteParent parent) {}

    Planned plan(PrivateMaterializationNativeClient.Original admitted,WriteCommitEntry entry) {
        var write=admitted.write();var id=write.identity();var parent=approval.parent();
        var declaration=descriptor.sourceDeclaration();
        var plan=new CatalogWriteObjectReservation.Plan(entry.queryId(),entry.commitFingerprint(),declaration.deployment(),
                entry.tenantId(),id.schema(),id.table(),id.tableUuid(),id.tableUuid(),entry.baseSnapshotId(),
                parent.metadata().revision().provider(),new CatalogObjectMembership.Scope(id.storageNamespaceSha256(),id.tableRoot()));
        if(!id.tableUuid().equals(parent.identity().tableUuid())||!id.tableRoot().equals(parent.identity().tableRoot())
                ||!parent.initial()||!id.storageNamespaceSha256().equals(parent.metadata().revision().scopeSha256())
                ||!id.catalog().equals(declaration.deployment().catalog())||!id.deploymentIncarnation().equals(declaration.deployment().incarnation())
                ||id.deploymentRevision()!=declaration.deployment().revision()||!write.fingerprint().equals(plan.fingerprint())){
            throw new SecurityException("Private SDK plan differs from its original admitted native output");
        }
        var original=IcebergOriginalWriteIntent.of(entry.catalogName(),entry.tableName(),entry.writeMode(),entry.commitContext(),entry.fragments());
        return new Planned(admitted,plan,original,parent);
    }

    IcebergCatalogPublication.Retained prepare(Planned planned,CatalogWriteObjectReservation.Authority authority)
            throws java.io.IOException {
        if(!planned.plan().equals(authority.plan()))throw new SecurityException("Native slot owner changed private SDK plan");
        deployment.requireQualified(descriptor,planned.plan().tenant());var drafts=deployment.requireDrafts();
        Runnable live=()->{approval.requireCurrent();current.get().requireLive();};
        try(var service=factory.acquireService(descriptor.provider(),IcebergOriginalSdkWriteFormat.class).orElseThrow()){
            return service.call(format->{
                try{return MetaOrdinaryIcebergPublication.preparePrivateMaterialization(format,descriptor.sourceDeclaration(),authority,
                        planned.parent(),planned.original(),resolvedCatalog,drafts,deployment.spoolLimit(),live);}
                catch(java.io.IOException failure){throw new java.io.UncheckedIOException(failure);}
            });
        }catch(java.io.UncheckedIOException failure){throw failure.getCause();}
    }

    /** Common native slot custodian, bound to this exact independently
     * admitted private writer and its original empty SDK parent. */
    IcebergCatalogPublication.Retained prepareOriginal(Planned planned)throws java.io.IOException{
        var access=current.get();approval.requireCurrent();access.requireLive();
        var write=planned.admitted().write();
        var admission=ManagedFormatIntentCodec.privateMaterializationOperation(write,planned.admitted().pending());
        Runnable live=()->{approval.requireCurrent();current.get().requireLive();access.workflow().requireLive();};
        var slots=access.runtime().nativeOriginalSlots(write,admission,access.deadline(),access.workflow(),live);
        var original=prepare(planned,slots.authority(planned.plan(),planned.parent()));
        live.run();
        slots.finish(original,planned.parent(),planned.original(),deployment.requireDrafts(),deployment.spoolLimit());
        live.run();return original;
    }

    /** The only private catalog publisher; its preparation is re-read from actual durable Meta after
     * the independent Native observer verified the original complete SDK membership archive. */
    CommittedWrite publish(MetaWriteJournal.Selected journal,WriteCommitEntry entry,Planned planned,
            IcebergCatalogPublication.Retained retained) throws java.io.IOException {
        if(!retained.plan().equals(planned.plan())||retained.snapshot()<=0||retained.sequence()!=1){
            throw new SecurityException("Changed original positive private SDK publication");
        }
        var exact=retained.members().get(retained.metadataUri());
        if(exact==null||!exact.namespaceId().equals(planned.plan().scope().namespaceId())||!exact.uri().equals(retained.metadataUri())){
            throw new SecurityException("Original private SDK metadata not retained");
        }
        var revision=new org.pangrova.common.file.ExactObjectRevision(planned.plan().provider(),exact.namespaceId(),
                java.net.URI.create(exact.uri()).getRawPath().substring(1),exact.version(),exact.bytes());
        var access=current.get();approval.requireCurrent();access.requireLive();
        var proof=access.runtime().privateMaterializationNative().prepared(planned.admitted(),retained.metadataUri(),
                new TransferObject(revision,exact.sha256()),retained.snapshot(),retained.sequence(),retained.digest(),
                access.deadline(),access.workflow());
        var permit=journal.permit();var write=permit.original();var scope=write.scope();
        if(!proof.original().equals(planned.admitted())||!scope.tableUuid().equals(planned.plan().tableUuid())
                ||!scope.tenant().equals(planned.plan().tenant())||!write.commitFingerprint().equals(entry.commitFingerprint())
                ||write.expectedHeadRevision()!=1)throw new SecurityException("Private native publication differs from original authorized write");
        var action=new ManagedIcebergCatalogIntentCodec.CommitTable(scope.schema(),scope.table(),scope.tableUuid(),1,
                planned.parent().metadata().uri(),2,retained.metadataUri(),Optional.of(permit),Optional.empty(),Optional.empty(),Optional.of(proof.commitment()));
        var client=access.runtime().managedIcebergCatalogAuthority();
        var proposal=client.intent(scope.tenant(),scope.principal(),scope.catalog(),scope.catalogIncarnation(),write.catalogRevision(),action);
        var operation=ManagedIcebergCatalogAuthorityClient.newOperation();
        journal.bindPrivatePreparation(this,entry,proof);
        journal.candidate(proposal,operation,access.deadline(),access.workflow());
        var response=client.mutate(proposal,operation,access.deadline(),access.workflow());
        if(response instanceof ManagedIcebergCatalogAuthorityClient.Committed committed){
            if(committed.receipt().headRevision()!=2||!retained.metadataUri().equals(committed.receipt().metadataLocation())){
                throw new SecurityException("Private actual SDK commit receipt changed");
            }
            journal.confirm();
        }else if(response instanceof ManagedIcebergCatalogAuthorityClient.Unavailable unavailable&&unavailable.mayHaveCommitted()){
            var receipt=journal.resolve(proposal,operation,access.deadline(),access.workflow());
            if(receipt.outcome()!=org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Outcome.APPLIED
                    ||receipt.headRevision()!=2||!retained.metadataUri().equals(receipt.metadataLocation())){
                throw new java.io.IOException("Original private generation proposal remains unresolved");
            }
            journal.confirm();
        }else throw new java.io.IOException("Original private generation CAS not confirmed");
        journal.requireCommitted();
        // A now-successful new generation no longer has an empty base. Do not
        // reacquire or re-run the old writer after its committed receipt.
        try(var service=factory.acquireService(descriptor.provider(),IcebergOriginalSdkWriteFormat.class).orElseThrow()){
            return service.call(format->format.committedPrivateMaterialization(planned.original(),descriptor.sourceDeclaration(),planned.plan()));
        }
    }

    CommittedWrite reportedCommit(WriteCommitEntry entry, org.pangrova.metastore.client.WriteQualityRules.Original original) {
        var parent=approval.parent();var scope=original.scope();var d=descriptor.sourceDeclaration();
        if(!parent.identity().tableUuid().equals(scope.tableUuid())||!entry.catalogName().equals(d.deployment().catalog())
              ||!scope.catalogIncarnation().equals(d.deployment().incarnation())||original.catalogRevision()!=d.deployment().revision()
              ||!entry.queryId().equals(original.owner().anchor().executionId())||!original.owner().equals(refresh.owner())
              ||!refresh.acceptanceSha256().equals(original.acceptanceSha256())||entry.baseSnapshotId()!=-1)throw new SecurityException("Foreign private receipt");
        var plan=new CatalogWriteObjectReservation.Plan(entry.queryId(),entry.commitFingerprint(),d.deployment(),entry.tenantId(),scope.schema(),scope.table(),
              scope.tableUuid(),scope.tableUuid(),entry.baseSnapshotId(),parent.metadata().revision().provider(),
              new CatalogObjectMembership.Scope(parent.metadata().revision().scopeSha256(),parent.identity().tableRoot()));
        var intent=IcebergOriginalWriteIntent.of(entry.catalogName(),entry.tableName(),entry.writeMode(),entry.commitContext(),entry.fragments());
        try(var service=factory.acquireService(descriptor.provider(),IcebergOriginalSdkWriteFormat.class).orElseThrow()){
            return service.call(format->format.committedPrivateMaterialization(intent,d,plan));
        }
    }

    PrivateMaterializationNativeClient.Original originalRedo(org.pangrova.metastore.client.WriteQualityRules.Original original,
            WriteCommitEntry entry, CoordinatorMetaCatalogAuthority.Access access)throws java.io.IOException {
        approval.requireCurrent();access.requireLive();
        if (!original.owner().equals(refresh.owner()) || !original.acceptanceSha256().equals(refresh.acceptanceSha256())
                || original.scope().authorizationRevision()!=refresh.scope().authorizationRevision()
                || !entry.queryId().equals(refresh.owner().anchor().executionId()) || !approval.receipt().equals(entry.authorizationReceipt())
                || !entry.catalogName().equals(refresh.name().catalog()) || entry.baseSnapshotId()!=-1
                || entry.fragments().size()!=1 || entry.copyFile()!=null || entry.cdcSource()!=null
                || !entry.writeMode().equals("INSERT")) {
            throw new SecurityException("Private native write changed the original accepted refresh");
        }
        var raw=entry.fragments();
        var fingerprint=WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(entry.queryId(),entry.tenantId(),
                entry.catalogName(),entry.tableName(),entry.writeMode(),entry.baseSnapshotId(),entry.writeOutputBinding(),
                entry.principal(),entry.authorizationReceipt(),null),raw);
        if (!fingerprint.equals(entry.commitFingerprint()) || !fingerprint.equals(entry.idempotencyKey())) {
            throw new SecurityException("Original private elected write fingerprint changed");
        }
        var fragments=Sha256Digests.sha256();
        fragments.update("PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0".getBytes(StandardCharsets.US_ASCII));
        fragments.update(ByteBuffer.allocate(Integer.BYTES).putInt(raw.size()).array());
        raw.stream().map(Sha256Digests::sha256Hex).sorted().map(HexFormat.of()::parseHex).forEach(fragments::update);
        var query=new PrivateMaterializationNativeClient.Query(refresh,fingerprint,
                ManagedInsertAuthority.authorizationSha256(entry.authorizationReceipt()),HexFormat.of().formatHex(fragments.digest()),
                Sha256Digests.sha256Hex(entry.writeOutputBinding()));
        return access.runtime().privateMaterializationNative().original(query,access.deadline(),access.workflow());
    }

    PrivateMaterializationNativeClient.Original admit(MetaWriteJournal.Selected selected,WriteCommitEntry entry)
            throws java.io.IOException {
        var access=current.get();var runtime=access.runtime();var proof=originalRedo(selected.permit().original(),entry,access);
        selected.requirePrivateMaterializationRedo(this,entry,proof);
        var write=proof.write();var action=proof.pending();
        var writes=runtime.sourcePublicationAuthority();
        var call=writes.originalManagedFormat(write,action,ManagedFormatIntentCodec.privateMaterializationOperation(write,action),access.deadline());
        current.get().requireLive();approval.requireCurrent();access.requireLive();
        var response=writes.mutate(call,access.workflow());
        var known=response instanceof SourcePublicationAuthorityClient.Known k ? k
                : writes.resolve(call,access.deadline(),access.workflow()) instanceof SourcePublicationAuthorityClient.Known k ? k : null;
        if (known==null || known.receipt().getAppliedRevision()<=proof.recordedAt()
                || !known.receipt().getManagedFormat().getHeadSha256().equals(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(proof.parent())))) {
            throw new java.io.IOException("Private original Pending receipt not confirmed");
        }
        current.get().requireLive();access.requireLive();return proof;
    }
}
