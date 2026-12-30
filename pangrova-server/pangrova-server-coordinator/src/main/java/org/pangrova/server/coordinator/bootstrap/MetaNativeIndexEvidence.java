package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

/**
 * Two independent original records: the current signed Index declaration and its Generation Worker
 * reports.
 */
final class MetaNativeIndexEvidence {
    record Verified(
            GenerationManifest manifest,
            List<GenerationOutput> outputs,
            Map<String, GenerationSplit> splits) {
        Verified {
            outputs = List.copyOf(outputs);
            splits = Map.copyOf(splits);
        }
    }

    static Optional<Verified> read(
            CoordinatorMetaRuntime r,
            IndexAuthorityClient.Scope scope,
            IndexAuthorityClient.Directory d,
            IndexAuthorityClient.Row row,
            Instant end,
            MetaCallDeadline wf) {
        var id = new IndexAuthorityClient.Generation(row.id(), row.generation());
        var pointer = r.indexAuthority().readNative(scope, id, end, wf);
        if (pointer.isEmpty()) return Optional.empty();
        var p = pointer.orElseThrow();
        if (!p.tableId().equals(d.tableUuid()) || !p.row().equals(row))
            throw new IllegalStateException("Native index declaration changed");
        var jobs = r.generationJobs();
        var work = jobs.work(scope.tenant(), p.job(), end, wf).orElseThrow();
        if (work.cancelled().isPresent()
                || !work.publication().filter(p.publication()::equals).isPresent())
            throw new IllegalStateException("Native original is no longer published");
        return Optional.of(
                replay(scope, p, work.original(), rank -> jobs.completion(work, rank, end, wf)));
    }

    static Verified replay(
            IndexAuthorityClient.Scope scope,
            IndexAuthorityClient.NativeGeneration p,
            GenerationClient.Submission s,
            IntFunction<Optional<GenerationClient.Completion>> receipts) {
        var row = p.row();
        String source = String.join(".", scope.catalog(), scope.schema(), scope.table());
        if (!p.job().equals(s.job())
                || !s.tenant().equals(scope.tenant())
                || !s.principal().equals(scope.principal())
                || !s.artifact().equals(row.id().toString())
                || !s.generation().equals(Integer.toString(row.generation()))
                || !Sha256Digests.matchesSha256(s.canonical(), p.originalSha256()))
            throw new IllegalStateException("Foreign Native original");
        return replayWindow(s,p.publication(),source,Long.toString(row.definition().snapshot().snapshotId()),receipts);
    }

    /** Only the reader-scoped Meta receipt can enter this replay; it never impersonates the SQL build author. */
    static Verified replayHeld(org.pangrova.metastore.client.NativeIndexReader.Held held,
            IntFunction<Optional<GenerationClient.Completion>> receipts) {
        var r=held.request();var scope=r.scope();
        return replayWindow(held.original(),held.publication(),String.join(".",scope.catalog(),scope.schema(),scope.table()),
                Long.toString(r.snapshot().snapshotId()),receipts);
    }
    private static Verified replayWindow(GenerationClient.Submission s,GenerationClient.Publication publication,
            String source,String expectedSnapshot,IntFunction<Optional<GenerationClient.Completion>> receipts){
        var original = MetaGenerationJobs.restore(s);
        var job = original.job();
        if (!job.sourceId().equals(source)
                || !job.sourceSnapshot()
                        .equals(expectedSnapshot)
                || job.dependencySet().nativeSourceIdentity(source, job.sourceSnapshot()).isEmpty()
                        && job.dependencySet()
                                .nativeGeneratedVectorIdentity(source, job.sourceSnapshot())
                                .isEmpty())
            throw new IllegalStateException(
                    "Native index source incarnation differs from its declaration");
        var accepted = MetaGenerationReceipts.nativeIndex(s, publication, receipts).selected();
        var splits =
                original.pages().stream()
                        .flatMap(page -> page.splits().stream())
                        .collect(
                                Collectors.toUnmodifiableMap(
                                        GenerationSplit::dataObjectId, Function.identity()));
        return new Verified(accepted.manifest(), accepted.outputs(), splits);
    }
}
