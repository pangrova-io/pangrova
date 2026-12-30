package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.generation.execution.validation.GenerationDispatchProtocolValidator;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.NativeIndexRetirement;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.storage.NativeIndexOutputStorageContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.Objects;

/** A single bounded step of real, version-specific BM25 reclamation. A tombstone, clock, HEAD or
 * missing report never grants access to storage. No PG store or fallback filesystem is involved. */
final class MetaNativeIndexRetirement {
    private final CoordinatorNativeIndexRetirementDeployment installation;
    private final SecretResolver secrets;
    MetaNativeIndexRetirement(CoordinatorNativeIndexRetirementDeployment installation,SecretResolver secrets){
        this.installation=Objects.requireNonNull(installation);this.secrets=Objects.requireNonNull(secrets);
    }
    /** Selection contains only previously authenticated DROP coordinates and a live table lease. */
    boolean advance(CoordinatorMetaRuntime runtime,NativeIndexRetirement.Selection known,Runnable held,
            Instant end,MetaCallDeadline budget)throws IOException{
        held.run();var h=runtime.readCoordinatorEnrollment(end);
        var deployment=installation.authorization(runtime.sourceRoute(),h,end);
        var reads=runtime.tableMaintenance();var commands=runtime.indexBuilds();
        var first=reads.nativeIndexRetirement(h,known,end,budget).orElseThrow(MetaNativeIndexRetirement::invalid);
        if(first.sealed())return true;
        if(first.nextRank()==first.total()){
            var last=known.at(first.total()-1);
            held.run();if(!commands.sealNativeRetirement(h,last,deployment,end,budget).accepted())throw invalid();
            return reads.nativeIndexRetirement(h,last,end,budget).orElseThrow(MetaNativeIndexRetirement::invalid).sealed();
        }
        var selected=known.at(first.nextRank());
        var rank=selected.rank()==known.rank()?first:reads.nativeIndexRetirement(h,selected,end,budget).orElseThrow(MetaNativeIndexRetirement::invalid);
        if(rank.sealed()||rank.nextRank()!=selected.rank()||rank.nextOrdinal()<0||rank.nextOrdinal()>=rank.slots().size()
                ||!rank.job().equals(first.job())||!rank.reportsSha256().equals(first.reportsSha256()))throw invalid();
        var raw=runtime.generationJobs().original(known.tenant(),rank.job(),end,budget).orElseThrow(MetaNativeIndexRetirement::invalid);
        if(!raw.tenant().equals(known.tenant())||!raw.principal().equals(known.principal())||!raw.artifact().equals(known.index().toString())
                ||!raw.generation().equals(Integer.toString(known.generation()))||!raw.artifactType().equals("TEXT_INDEX")
                ||!raw.executionKind().equals("BUILD")||!raw.job().equals(rank.job())
                ||!Sha256Digests.sha256Hex(raw.canonical()).equals(known.originalSha256()))throw invalid();
        var original=MetaGenerationJobs.restore(raw);var job=original.job();var geometry=installation.geometry();
        if(!NativeIndexDeploymentInputs.requireOriginalJobId(geometry.root(),known.tenant(),raw.artifact(),raw.generation(),job.stagingUri()).equals(raw.job()))
            throw invalid();
        var report=rank.report();var work=report.getArtifactWork();var attempt=report.getAttempt();
        var page=original.pages().stream().filter(p->p.pageOrdinal()==rank.rank()).findFirst().orElseThrow(MetaNativeIndexRetirement::invalid);
        if(!page.pageId().equals(work.getPageId())||page.stageId()!=attempt.getStageId()||page.partitionId()!=attempt.getPartitionId()
                ||!work.getSourceId().equals(job.sourceId())||!work.getSourceSnapshot().equals(job.sourceSnapshot())
                ||work.getFencingToken()<=0||work.getFencingToken()!=attempt.getFencingToken())throw invalid();
        var stage=original.dispatch().stageGraph().requireStage(page.stageId());
        var bindings=OperatorBindingSet.parseFrom(stage.bindingSetBytes());
        var outputs=bindings.getBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
        if(!bindings.getUnknownFields().asMap().isEmpty()||outputs.size()!=1||stage.pageKind()!=page.kind())throw invalid();
        var target=outputs.get(0).getOutputArtifact();
        GenerationDispatchProtocolValidator.validateTemplateIdentity(job,target);
        if(!geometry.authorityFor(job.stagingUri()).equals(target.getStorageAuthority()))throw invalid();
        int ordinal=rank.nextOrdinal();
        var slot=rank.slots().get(ordinal);
        var revision=NativeIndexOutputStorageContract.requireReceiptForPage(target,page.pageId(),work.getFencingToken(),slot.object());
        String sha=java.util.HexFormat.of().formatHex(slot.object().getChecksum().getDigest().toByteArray());
        if(slot.witnessed()!=0)throw invalid();

        // Retry under a new term may re-authorize the same immutable START; it cannot replace it.
        Runnable live=()->{
            budget.requireLive();held.run();
            if(!runtime.readCoordinatorEnrollment(end).equals(h)||!commands.startNativeRetirement(h,selected,deployment,slot,end,budget).accepted())
                throw invalid();
        };
        live.run();
        var receipt=reads.nativeIndexRetirement(h,selected,end,budget).orElseThrow(MetaNativeIndexRetirement::invalid);
        var started=receipt.slots().get(ordinal);
        if(receipt.nextRank()!=selected.rank()||receipt.nextOrdinal()!=ordinal||started.started()<=known.dropRevision()
                ||started.witnessed()!=0||!started.object().equals(slot.object()))throw invalid();
        var location=ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,geometry.provider(),job.stagingUri(),
                geometry.endpoint(),geometry.region(),installation.resolveCredential(installation.credentialRef(),secrets),geometry.routingOptions());
        location.requireRevisionPath(geometry.provider(),revision);
        try(var owner=ObjectStoreProviders.openExplicit(location.profile())){
            var actual=owner.accessor(location.profile()).reclaimRevisionWithEvidence(location,revision,sha,live);
            held.run();budget.requireLive();
            if(!commands.witnessNativeRetirement(h,selected,deployment,started,actual,end,budget).accepted())throw invalid();
        }
        return false;
    }
    private static SecurityException invalid(){return new SecurityException("Missing original qualified Native index retirement custody");}
}
