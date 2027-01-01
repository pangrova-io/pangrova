package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.metastore.client.GeneratedNativePublication;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.v2.TaskReport;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Replays only exact Native evidence bound to the original page, target and lease. */
final class MetaGenerationReceipts {
    private MetaGenerationReceipts() {}

    record Cohort(MetaGenerationJobs.Published selected, String digest) {}

    static Optional<Cohort> read(GenerationClient client, GenerationClient.Work work, Instant at,
            Instant deadline, MetaCallDeadline workflow) {
        var original = MetaGenerationJobs.restore(work.original());
        return summarize(original, work.initial(), replay(client,work,original,deadline,workflow),at);
    }

    static Cohort nativeIndex(GenerationClient.Submission submission,GenerationClient.Publication proof,
            java.util.function.IntFunction<Optional<GenerationClient.Completion>> receipts) {
        var original=MetaGenerationJobs.restore(submission);
        if(!GenerationArtifactReportEvidence.requiresVersionedIndexOutput(original.job().artifactType())) throw new IllegalArgumentException("Wrong native index purpose");
        var pages=GenerationClient.Work.firstStage(submission);
        var cohort=summarize(original,pages,replay(pages,original,false,receipts),proof.publishedAt()).orElseThrow();
        if(!proof.manifest().equals(cohort.selected().manifest().manifestSha256()) || !proof.reports().equals(cohort.digest()) ||
                !proof.publishedAt().equals(cohort.selected().manifest().publishedAt())) throw new IllegalStateException("Native index original reports do not reproduce its head");
        return cohort;
    }

    static Cohort reader(GenerationClient client, org.pangrova.metastore.client.GeneratedOverlayReader.Held held,
            Instant end, MetaCallDeadline wf) {
        return generated(held.original(),held.publication(),rank->Optional.of(client.overlayReceipt(held,rank,end,wf)));
    }
    static Cohort indexInput(GenerationClient client, GenerationClient.Work index, DdlOwner owner,
            int position, long fence, GeneratedNativePublication input, Instant end, MetaCallDeadline workflow) {
        return generated(input.original(), input.publication(), rank -> Optional.of(
                client.indexInputReceipt(index, owner, position, fence, input, rank, end, workflow)));
    }

    static Cohort dataset(GenerationClient client,org.pangrova.metastore.client.GeneratedDatasetReader.Held held,
            Instant end,MetaCallDeadline wf) {
        return generated(held.publication().original(),held.publication().publication(),rank->Optional.of(client.datasetReceipt(held,rank,end,wf)));
    }
    private static Cohort generated(GenerationClient.Submission submission,GenerationClient.Publication publication,
            java.util.function.IntFunction<Optional<GenerationClient.Completion>> receipts) {
        var original=MetaGenerationJobs.restore(submission);
        var ordered=GenerationClient.Work.firstStage(submission);
        var accepted=replay(ordered,original,false,receipts);
        var cohort=summarize(original,ordered,accepted,publication.publishedAt()).orElseThrow();
        if (!cohort.digest().equals(publication.reports())
                || !cohort.selected().manifest().manifestSha256().equals(publication.manifest())) {
            throw new IllegalStateException("Native reader receipt differs from the sealed generated source");
        }
        return cohort;
    }

    private static Optional<Cohort> summarize(MetaGenerationJobs.Original original,List<GenerationClient.Page> ordered,
            List<MetaTabularManifest.Completed> receipts,Instant at) {
        if (ordered.isEmpty() || ordered.size() != original.pages().size()) {
            throw new IllegalStateException("Publication needs the final authorized output stage");
        }
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-GENERATION-NATIVE-REPORTS-V1\0".getBytes(StandardCharsets.US_ASCII));
        if (receipts.size() != ordered.size()) return Optional.empty();
        Instant latest = at;
        for (var committed : receipts) {
            var report = committed.receipt();
            digest.update(HexFormat.of().parseHex(report.reportSha256()));
            if (latest.isBefore(report.completedAt())) latest = report.completedAt();
        }
        boolean generated = GenerationArtifactReportEvidence.requiresOriginalGeneratedOutput(original.job().artifactType());
        boolean nativeIndex = GenerationArtifactReportEvidence.requiresVersionedIndexOutput(original.job().artifactType());
        var manifest = nativeIndex ? MetaNativeIndexReceipts.prepare(original,receipts,latest) : generated ? MetaGeneratedManifest.prepare(original.job(), original.pages(), receipts, latest)
                : MetaTabularManifest.prepare(original, receipts, latest);
        var reports = receipts.stream().map(MetaTabularManifest.Completed::receipt).toList();
        var outputs = reports.stream().flatMap(r -> r.outputs().stream()).toList();
        var orderedOutputs = nativeIndex ? MetaNativeIndexReceipts.ordered(outputs) : generated ? MetaGeneratedManifest.ordered(outputs)
                : TabularExportManifestCodec.verifyAndOrder(manifest, outputs);
        return Optional.of(new Cohort(new MetaGenerationJobs.Published(manifest, orderedOutputs, reports),
                HexFormat.of().formatHex(digest.digest())));
    }

    static List<GenerationPageCompletion> cancelled(GenerationClient client, GenerationClient.Work work,
            int issued, Instant deadline, MetaCallDeadline workflow) {
        var receipts = replay(client, work, MetaGenerationJobs.restore(work.original()), deadline, workflow);
        if (receipts.size() != issued) {
            throw new IllegalStateException("Cancelled export differs from the issued Native receipt cohort");
        }
        return receipts.stream().map(MetaTabularManifest.Completed::receipt).toList();
    }

    /** A ready reducer has exactly one immutable, already-COMMITTED statistics shard for every frozen predecessor. */
    static Optional<List<GenerationOutput>> textDependencies(GenerationClient client,GenerationClient.Work work,
            MetaGenerationJobs.Original original,GenerationPage page,Instant deadline,MetaCallDeadline workflow) {
        if (!"TEXT_INDEX".equals(original.job().artifactType()) || !"pangrova.bm25.segment".equals(original.job().formatId())
                || !original.job().jobId().startsWith("index-build:tenant-")
                || !(page.kind()==org.pangrova.generation.api.enums.GenerationPageKind.GENERATION_FINALIZE
                    ||page.kind()==org.pangrova.generation.api.enums.GenerationPageKind.DEPENDENCY_REDUCE)
                || page.dependencyPageIds().isEmpty() || page.dependencyPageIds().size()>64 || !page.splits().isEmpty()) {
            throw new IllegalStateException("No original text dependency grant");
        }
        var reader = client.completions(work, deadline, workflow);
        var ranks = new java.util.HashMap<String, Integer>();
        for (int rank = 0; rank < reader.pages().size(); rank++) {
            ranks.put(reader.pages().get(rank).id(), rank);
        }
        var parents = new ArrayList<GenerationClient.Page>();
        for (String id : page.dependencyPageIds()) {
            Integer rank = ranks.get(id);
            if (rank == null || reader.pages().get(rank).stage() >= page.stageId()) {
                throw new IllegalStateException("Not an earlier text stage");
            }
            parents.add(reader.pages().get(rank));
        }
        var completed = replay(parents, original, false, index -> reader.at(ranks.get(parents.get(index).id())));
        if (completed.isEmpty()) return Optional.empty();
        var result = new ArrayList<GenerationOutput>();
        var keys = new java.util.HashSet<String>();
        for (int index = 0; index < parents.size(); index++) {
            var shards = completed.get(index).receipt().outputs().stream()
                    .filter(v -> "BM25_STATS_SHARD".equals(v.objectRole())
                            && v.scope() == org.pangrova.generation.api.enums.GenerationOutputScope.WORK_UNIT)
                    .toList();
            if (shards.size() != 1 || !shards.get(0).sourceObjectId().equals(parents.get(index).id())
                    || shards.get(0).exactRevision().isEmpty() || !keys.add(shards.get(0).opaqueUri())) {
                throw new IllegalStateException("Mismatch in original BM25 predecessor roster");
            }
            result.add(shards.get(0));
        }
        return Optional.of(List.copyOf(result));
    }

    private static List<MetaTabularManifest.Completed> replay(GenerationClient client, GenerationClient.Work work,
            MetaGenerationJobs.Original original, Instant deadline, MetaCallDeadline workflow) {
        var reader = client.completions(work, deadline, workflow);
        return replay(reader.pages(), original, work.cancelled().isPresent() || work.failed().isPresent(), reader::at);
    }

    private static List<MetaTabularManifest.Completed> replay(List<GenerationClient.Page> ordered, MetaGenerationJobs.Original original,
            boolean cancelled,java.util.function.IntFunction<Optional<GenerationClient.Completion>> evidence) {
        var receipts = new ArrayList<MetaTabularManifest.Completed>();
        var pages = original.pages().stream().collect(java.util.stream.Collectors.toMap(
                GenerationPage::pageId, java.util.function.Function.identity()));
        String wire = null;
        for (int rank = 0; rank < ordered.size(); rank++) {
            var value = evidence.apply(rank);
            if (value.isEmpty()) {
                if (!cancelled) return List.of();
                continue;
            }
            var nativeReceipt = value.orElseThrow();
            var page = pages.get(ordered.get(rank).id());
            var report = decode(nativeReceipt.report());
            var lease = lease(page, original, nativeReceipt, report);
            var outputs = outputs(original, page, report, nativeReceipt.report(), Optional.empty());
            var schema = outputs.wireSchema();
            if (wire == null) wire = schema;
            if (!schema.equals(wire)) throw new IllegalStateException("Inconsistent output schema attestations");
            var raw = nativeReceipt.report().toByteArray();
            var sha256 = Sha256Digests.sha256().digest(raw);
            var receipt = new GenerationPageCompletion(lease.tenantId(), lease.jobId(), lease.pageId(),
                    lease.fencingToken(), lease.ownerEpoch(), raw, HexFormat.of().formatHex(sha256), outputs.values(),
                    nativeReceipt.at(), GenerationExecutionOwner.from(lease.executionAnchor()));
            receipts.add(new MetaTabularManifest.Completed(lease, receipt));
        }
        return List.copyOf(receipts);
    }

    private static GenerationLease lease(GenerationPage page, MetaGenerationJobs.Original original,
            GenerationClient.Completion receipt, TaskReport report) {
        var attempt = report.getAttempt();
        if (!receipt.attempt().equals(attempt.toByteString()) || !attempt.hasWorkerExecutionIdentity()) {
            throw new IllegalStateException("Native report changed its issued Worker or attempt");
        }
        var owner = attempt.getExecutionOwner();
        var anchor = new ExecutionAnchor(attempt.getQueryOrJobId(), owner.getOwnerId(), owner.getOwnerIncarnation(),
                owner.getFencingToken(), receipt.acquired(), receipt.until());
        return new GenerationLease(original.job().tenantId(), page.jobId(), page.pageId(), page.stageId(),
                page.partitionId(), page.pageOrdinal(), page.kind(), page.splits(), page.dependencyPageIds(),
                attempt.getAttemptId(), attempt.getFencingToken(), owner.getOwnerId(), attempt.getControlEpoch(),
                receipt.until(), anchor);
    }

    private record Outputs(List<GenerationOutput> values, String wireSchema) {}

    static void requireCompletion(MetaGenerationJobs.Original original, GenerationPage page,
            GenerationPageCompletion receipt) {
        var raw = ByteString.copyFrom(receipt.reportBytes());
        var report = decode(raw);
        var attempt = report.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!receipt.reportSha256().equals(Sha256Digests.sha256Hex(receipt.reportBytes()))
                || receipt.fencingToken() != attempt.getFencingToken() || receipt.ownerEpoch() != attempt.getControlEpoch()
                || !receipt.executionOwner().equals(new GenerationExecutionOwner(owner.getOwnerId(),
                        owner.getOwnerIncarnation(), owner.getFencingToken()))) {
            throw new IllegalArgumentException("Generation completion differs from its original report");
        }
        outputs(original, page, report, raw, Optional.of(receipt.outputs()));
    }

    private static Outputs outputs(MetaGenerationJobs.Original original, GenerationPage page, TaskReport report,
            ByteString raw, Optional<List<GenerationOutput>> proposed) {
        var job = original.job();
        var attempt = report.getAttempt();
        var owner = attempt.getExecutionOwner();
        var expected = new GenerationArtifactReportEvidence.Identity(
                new GenerationJobKey(job.tenantId(), job.jobId()).executionId(), page.pageId(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), attempt.getFencingToken(),
                attempt.getControlEpoch(), new GenerationExecutionOwner(owner.getOwnerId(), owner.getOwnerIncarnation(),
                        owner.getFencingToken()));
        var graph = original.dispatch().stageGraph();
        var stage = graph.requireStage(page.stageId());
        boolean textReduction = "TEXT_INDEX".equals(job.artifactType()) && "pangrova.bm25.segment".equals(job.formatId())
                && original.job().jobId().startsWith("index-build:tenant-")
                && page.kind()==org.pangrova.generation.api.enums.GenerationPageKind.DEPENDENCY_REDUCE
                && !page.dependencyPageIds().isEmpty() && page.dependencyPageIds().size()<=64;
        if (!stage.publicationOutput() && !textReduction) throw new IllegalArgumentException("Page is not a publication output");
        var selected = TabularOutputCohortContract.fromFrozenStage(stage, job.artifactId(), job.stagingGeneration(),
                job.sourceId(), job.sourceSnapshot());
        byte[] bytes = raw.toByteArray();
        String hash = Sha256Digests.sha256Hex(bytes);
        if (selected.isPresent()) {
            var cohort = selected.orElseThrow();
            cohort.requireJob(job);
            var projected = report.getArtifactWork().getOutputsList().stream().map(cohort::projectReportOutput).toList();
            proposed.ifPresent(values -> requireOrder(projected, values));
            var stored = cohort.admitReportEvidence(bytes, hash, expected, projected);
            var verified = cohort.requireReportEvidence(bytes, hash, expected, stored);
            verified.requirePageCoordinates(page.stageId(), page.partitionId(), 0);
            cohort.requireOutputs(page.pageId(), stored);
            cohort.requireWriteBudget(stored, original.dispatch().maxSpillBytes());
            var wire = verified.wireSchema().orElseThrow();
            cohort.requireWireSchemaSource(wire, graph.isRepresentativeOutputPage(page.stageId(), page.partitionId()));
            return new Outputs(stored, wire.sha256());
        }
        GenerationArtifactReportEvidence.VerifiedReport verified;
        if (GenerationArtifactReportEvidence.requiresOriginalGeneratedOutput(job.artifactType())) {
            verified = GenerationArtifactReportEvidence.verifyStoredGeneratedOutput(bytes, hash, expected,
                    job.artifactId(), job.artifactType(), stage.bindingSetBytes());
        } else if (GenerationArtifactReportEvidence.requiresVersionedIndexOutput(job.artifactType())) {
            verified = GenerationArtifactReportEvidence.verifyStoredIndexOutput(bytes, hash, expected,
                    job.artifactId(), job.artifactType(), stage.bindingSetBytes());
        } else {
            verified = GenerationArtifactReportEvidence.verify(bytes, hash, expected);
        }
        verified.requirePageCoordinates(page.stageId(), page.partitionId(), 0);
        if (org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())) {
            // Only an explicitly frozen ordered Training Dataset cohort can widen the work-unit role.
            // The unversioned Feature View writer never received a provider-version grant.
            var role = org.pangrova.generation.codec.format.BuiltInGenerationOutputFormats
                    .require(job.formatId(), job.artifactType()).rolesFor(page.kind()).get("TABULAR_DATA");
            if (role == null || verified.outputs().size() != 1) {
                throw new IllegalArgumentException("Feature export requires its singleton work-unit role contract");
            }
            var object = verified.outputs().get(0);
            if (!object.objectRole().equals("TABULAR_DATA") || object.scope() != role.scope()
                    || object.ordinal() != role.ordinal() || !page.pageId().equals(object.sourceObjectId())
                    || !object.opaqueUri().startsWith(job.stagingUri() + "/")
                    || !object.s3VersionId().isEmpty() || object.exactRevision().isPresent()) {
                throw new IllegalArgumentException("Feature output differs from its frozen unversioned work-unit role contract");
            }
        }
        proposed.ifPresent(verified::requireOutputProjection);
        return new Outputs(verified.outputs(), verified.tabularOutputSchemaSha256());
    }

    private static void requireOrder(List<GenerationOutput> projected, List<GenerationOutput> proposed) {
        if (!proposed.equals(projected)) throw new IllegalArgumentException("Changed ordered output projection");
    }

    private static TaskReport decode(ByteString bytes) {
        try {
            return TaskReport.parseFrom(bytes);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Invalid Generation Worker receipt", invalid);
        }
    }
}
