package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;

import org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.codec.format.GeneratedAnnReportEvidence;
import org.pangrova.metastore.client.GeneratedOverlayReader;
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
            requireOriginalDependencies(original.job().dependencySet(), actual.retrieval().getArtifacts(0),
                    r.column());
            var source = split.getDataObjectId();
            var page = originalPage(original, held.original(), source);
            int rank = page.rank();
            var completion = jobs.nativeIndexReceipt(held, rank, end, wf);
            var report = TaskReport.parseFrom(completion.report());
            var work = report.getArtifactWork();
            var generated = original.job().dependencySet().nativeGeneratedVectorIdentity(
                    split.getSourceId(), split.getSourceSnapshot());
            if (generated.isPresent() != work.hasGeneratedAnnConsumption()) throw denied();
            generated.ifPresent(heldInput -> GeneratedAnnReportEvidence.require(work, heldInput.publication(), source));
            if (actual.overlay().isPresent()) {
                var overlay = actual.overlay().orElseThrow().getArtifacts(0);
                if (overlay.getSplitObjectsList().stream()
                        .anyMatch(member -> member.getRowCount() != work.getGeneratedAnnConsumption().getConsumedRows())) {
                    throw denied();
                }
                requireOverlay(jobs, r, original, generated.orElseThrow().publication(), overlay, source, end, wf);
            }
            if (!work.getJobId().equals(held.original().executionId())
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

    private record OriginalPage(String pageId, int rank) {}

    private static OriginalPage originalPage(MetaGenerationJobs.Original original,
            GenerationClient.Submission submission, String source) {
        var matches = original.pages().stream().filter(page -> page.splits().stream()
                .anyMatch(input -> source.equals(input.dataObjectId()))).toList();
        if (matches.size() != 1) throw denied();
        var id = matches.get(0).pageId();
        var ordered = GenerationClient.Work.firstStage(submission);
        int rank = -1;
        for (int i = 0; i < ordered.size(); i++) {
            if (ordered.get(i).id().equals(id)) {
                if (rank != -1) throw denied();
                rank = i;
            }
        }
        if (rank < 0) throw denied();
        return new OriginalPage(id, rank);
    }

    /** The extra reader can hydrate only its own bound column and the same physical source. */
    private static void requireOverlay(GenerationClient jobs, NativeIndexReader.Request request,
            MetaGenerationJobs.Original index, GenerationDependencySet.GeneratedVectorPublication expected,
            ArtifactBinding artifact, String source, java.time.Instant end,
            org.pangrova.metastore.client.MetaCallDeadline workflow) throws IOException {
        var scope = request.scope();
        var lookup = new GeneratedOverlayReader.Lookup(request.owner(), request.acceptance(), scope.tenant(),
                scope.principal(), scope.authorizationRevision(), expected.artifactId(), expected.generation(),
                expected.manifestSha256());
        var held = jobs.heldOverlay(lookup, end, workflow);
        var target = new GeneratedOverlayReader.Request(request.owner(), request.acceptance(), scope.tenant(),
                scope.principal(), scope.authorizationRevision(), scope.catalog(), scope.schema(), scope.table(),
                scope.incarnation(), scope.catalogRevision(), request.tableId(), request.snapshot().snapshotId(),
                expected.generatedColumnsSha256(), request.column());
        if (!target.equals(held.request())) throw denied();
        var producer = MetaGenerationJobs.restore(held.original());
        var input = GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(producer.dispatch(), index.dispatch(),
                artifact.getSourceId(), artifact.getSourceSnapshot(), expected).orElseThrow(MetaNativeAnnApproval::denied);
        if (!input.equals(artifact.toBuilder().clearBindingChecksum().clearSplitObjects().build())) throw denied();
        var page = originalPage(producer, held.original(), source);
        var report = TaskReport.parseFrom(jobs.overlayReceipt(held, page.rank(), end, workflow).report()).getArtifactWork();
        if (!report.getJobId().equals(held.original().executionId()) || !report.getPageId().equals(page.pageId())
                || !report.getSourceId().equals(artifact.getSourceId())
                || !report.getSourceSnapshot().equals(artifact.getSourceSnapshot())
                || !report.getStagingGeneration().equals(expected.generation())
                || !NativeAnnTaskEvidence.originalOutputs(source, report.getOutputsList())
                        .equals(NativeAnnTaskEvidence.originalOutputs(source, artifact.getSplitObjectsList()))) throw denied();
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
