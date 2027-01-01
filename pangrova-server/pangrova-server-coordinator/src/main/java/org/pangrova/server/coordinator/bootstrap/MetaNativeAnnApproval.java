package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;

import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.codec.format.GeneratedAnnReportEvidence;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.NativeIndexReader;
import org.pangrova.protocol.catalog.NativeAnnTaskEvidence;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.QueryStateEvent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HexFormat;

/**
 * A separately enrolled Coordinator reopens this exact reader's pair of held rows and the original
 * Native page for the actual issued Worker split.
 */
final class MetaNativeAnnApproval {
    private MetaNativeAnnApproval() {}

    static ByteString select(
            MetaNativeAnnStage.Evidence evidence,
            TaskRequest task,
            QueryStateEvent event,
            String acceptance) {
        var actual = NativeAnnTaskEvidence.inspect(task);
        var stage = evidence.stage();
        var split = task.getSplits(0);
        if (!event.sql().equals(stage.sql())
                || !evidence.issued(split)
                || !HexFormat.of()
                        .formatHex(actual.plan().toByteArray())
                        .equals(evidence.planSha256())) throw denied();
        var row =
                stage.declarations().stream()
                        .filter(
                                x ->
                                        x.id().equals(actual.index())
                                                && x.generation() == actual.generation())
                        .findFirst()
                        .orElseThrow();
        var t = stage.target();
        var access = stage.catalogs().read(t.tenant(), t.principal());
        var active = access.runtime();
        var end = access.deadline();
        var wf = access.workflow();
        if (access.revision() != t.authorizationRevision()) throw denied();
        var scope =
                new IndexAuthorityClient.Scope(
                        t.tenant(),
                        t.principal(),
                        access.revision(),
                        t.catalog(),
                        t.incarnation(),
                        t.catalogRevision(),
                        t.schema(),
                        t.table());
        var owner =
                MetaQueryOwner.from(active)
                        .requireOwner(
                                active.currentReadOwner(event.queryId(), end, wf),
                                event.queryId(),
                                end);
        var r =
                new NativeIndexReader.Request(
                        owner,
                        acceptance,
                        scope,
                        stage.input().uuid(),
                        new IndexAuthorityClient.Generation(row.id(), row.generation()),
                        stage.input().snapshot(),
                        stage.input().signedRosterSha256().orElseThrow(),
                        row.definition().columns().get(0),
                        event.sql());
        try {
            var jobs = active.generationJobs();
            var held = jobs.heldNativeIndex(r, end, wf);
            if (!held.publication()
                    .manifest()
                    .equals(HexFormat.of().formatHex(actual.manifest().toByteArray())))
                throw denied();
            var original = MetaGenerationJobs.restore(held.original());
            requireOriginalDependencies(original.job().dependencySet(), task.getOperatorBindings(0).getArtifacts(0),
                    r.column());
            var source = split.getDataObjectId();
            var matches =
                    original.pages().stream()
                            .filter(
                                    page ->
                                            page.splits().stream()
                                                    .anyMatch(
                                                            input ->
                                                                    input.dataObjectId()
                                                                            .equals(source)))
                            .toList();
            if (matches.size() != 1) throw denied();
            var page = matches.get(0);
            var ranks = GenerationClient.Work.firstStage(held.original());
            int rank = -1;
            for (int i = 0; i < ranks.size(); i++)
                if (ranks.get(i).id().equals(page.pageId())) {
                    if (rank != -1) throw denied();
                    rank = i;
                }
            if (rank < 0) throw denied();
            var completion = jobs.nativeIndexReceipt(held, rank, end, wf);
            var report = TaskReport.parseFrom(completion.report());
            var work = report.getArtifactWork();
            var generated = original.job().dependencySet().nativeGeneratedVectorIdentity(
                    split.getSourceId(), split.getSourceSnapshot());
            if (generated.isPresent() != work.hasGeneratedAnnConsumption()) throw denied();
            generated.ifPresent(heldInput -> GeneratedAnnReportEvidence.require(work, heldInput.publication(), source));
            if (!work.getJobId().equals(held.original().job())
                    || !work.getPageId().equals(page.pageId())
                    || !work.getSourceId().equals(split.getSourceId())
                    || !work.getSourceSnapshot().equals(split.getSourceSnapshot())
                    || !work.getStagingGeneration().equals(held.original().generation())
                    || !actual.outputs()
                            .equals(
                                    NativeAnnTaskEvidence.originalOutputs(
                                            source,
                                            work.getOutputsList().stream()
                                                    .filter(
                                                            o ->
                                                                    o.getSourceObjectId()
                                                                            .equals(source))
                                                    .toList()))) throw denied();
            access.requireLive();
            return NativeAnnTaskEvidence.select(task, held.originalHolding(), rank);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** A physical task and a generated task cannot exchange index identities or model evidence. */
    static void requireOriginalDependencies(GenerationDependencySet original, ArtifactBinding artifact, String column) {
        var expected = original.dependencies().stream().map(d -> ArtifactDependency.newBuilder()
                .setKind(d.kind()).setId(d.id()).setVersion(d.version()).build()).toList();
        var generated = original.nativeGeneratedVectorIdentity(artifact.getSourceId(), artifact.getSourceSnapshot());
        var checksum = artifact.getDependencySetChecksum();
        if (!expected.equals(artifact.getDependenciesList())
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || !ByteString.copyFrom(HexFormat.of().parseHex(original.sha256())).equals(checksum.getDigest())
                || generated.isPresent() && !generated.orElseThrow().publication().targetColumn().equals(column)
                || generated.isEmpty() && original.nativeSourceIdentity(
                        artifact.getSourceId(), artifact.getSourceSnapshot()).isEmpty()) {
            throw denied();
        }
    }

    private static SecurityException denied() {
        return new SecurityException(
                "Native ANN lost its original issued plan, rank or object versions");
    }
}
