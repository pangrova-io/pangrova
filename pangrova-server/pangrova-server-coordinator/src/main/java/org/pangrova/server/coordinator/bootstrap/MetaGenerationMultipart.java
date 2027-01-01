package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.execution.GenerationMultipart;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** Exact original multipart reservation, issuance, provider receipt and independently verified revision. */
record MetaGenerationMultipart(Supplier<CoordinatorMetaRuntime> runtime) implements GenerationMultipartJournal {
    private static final Duration BUDGET = Duration.ofSeconds(10);

    private record Cut(GenerationClient client, GenerationClient.Work work, DdlOwner owner, GenerationLease lease,
            int rank, Instant deadline, MetaCallDeadline workflow, GenerationClient.Multipart selection,
            TabularOutputCohortContract contract, Optional<State> old, String staging, long spill) {
        State current() {
            return old.orElseThrow(() -> new IllegalStateException("Missing original multipart draft"));
        }

        State commit(State next, Optional<String> etag) {
            var transition = switch (next.phase()) {
                case INITIATING, PART_ISSUED, COMPLETING, ABORTING -> GenerationClient.MultipartWrite.ENTER_PROVIDER;
                case RESERVED, UPLOADING, COMPLETED, ABORTED -> GenerationClient.MultipartWrite.RECORD;
            };
            client.multipart(work, owner, lease.ownerEpoch(), rank, lease.fencingToken(), selection, encode(next),
                    etag, transition, deadline, workflow);
            return next;
        }

        State phase(MultipartPhase phase) {
            var value = current();
            return commit(new State(value.draft(), value.targetUri(), phase, value.uploadId(), value.acknowledgedParts(),
                    value.completion(), value.verification()), Optional.empty());
        }

        void requireUpload(String expected) {
            if (!current().uploadId().filter(expected::equals).isPresent()) {
                throw new IllegalArgumentException("Unknown original multipart upload");
            }
        }
    }

    private Cut read(GenerationLease lease, int ordinal, int after) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var execution = lease.executionAnchor();
        var now = active.currentReadOwner(execution.executionId(), deadline, workflow);
        if (!GenerationExecutionOwner.from(execution).equals(GenerationExecutionOwner.from(now))) {
            throw new IllegalStateException("Fenced multipart execution owner");
        }
        var owner = MetaQueryOwner.from(active).requireOwner(now, execution.executionId(), deadline);
        var client = active.generationJobs();
        var work = client.work(lease.tenantId(), lease.jobId(), deadline, workflow).orElseThrow();
        if (work.grant().isEmpty() || work.cancelled().isPresent()) {
            throw new IllegalStateException("Generation no longer has a dispatch grant");
        }
        int rank = MetaGenerationJobs.position(work, lease.pageId());
        var input = MetaGenerationJobs.restore(work.original());
        var job = input.job();
        var stage = input.dispatch().stageGraph().requireStage(lease.stageId());
        var contract = TabularOutputCohortContract.fromFrozenStage(stage, job.artifactId(), job.stagingGeneration(),
                job.sourceId(), job.sourceSnapshot()).orElseThrow();
        contract.requireJob(job);
        var selection = client.parts(work, rank, lease.ownerEpoch(), lease.fencingToken(), ordinal, after, deadline, workflow);
        var old = selection.state().isEmpty() ? Optional.<State>empty() : Optional.of(decode(selection, contract));
        if (old.isPresent()) {
            var value = old.orElseThrow();
            contract.requireMultipartDraft(value.draft().sizeBytes(), selection.reservedBytes(),
                    input.dispatch().maxSpillBytes());
            if (value.draft().ordinal() != ordinal || !target(job.stagingUri(), lease, value.draft()).equals(value.targetUri())) {
                throw new IllegalStateException("Multipart receipt belongs to another page");
            }
        }
        return new Cut(client, work, owner, lease, rank, deadline, workflow, selection, contract, old,
                job.stagingUri(), input.dispatch().maxSpillBytes());
    }

    private static String target(String staging, GenerationLease lease, Draft draft) {
        String root = staging.endsWith("/") ? staging : staging + "/";
        var attempt = Sha256Digests.sha256Hex(lease.pageId() + ":" + lease.fencingToken());
        var target = root + "attempt-" + attempt + "/chunk-" + draft.ordinal() + "/TABULAR_DATA-" + draft.sha256() + ".bin";
        if (target.length() > 2048) throw new IllegalArgumentException("Multipart target exceeds URI limit");
        return target;
    }

    @Override
    public State reserve(GenerationLease lease, Draft draft, Optional<String> preparedTarget, Instant now) {
        var cut = read(lease, draft.ordinal(), 0);
        String target = target(cut.staging(), lease, draft);
        if (!preparedTarget.orElse(target).equals(target)) throw new IllegalArgumentException("Prepared target changed");
        if (cut.old().isPresent()) {
            if (!cut.current().draft().equals(draft)) throw new IllegalArgumentException("Changed original draft");
            return cut.current();
        }
        cut.contract().requireMultipartDraft(draft.sizeBytes(), Math.addExact(cut.selection().reservedBytes(),
                draft.sizeBytes()), cut.spill());
        return cut.commit(new State(draft, target, MultipartPhase.RESERVED, Optional.empty(),
                0, Optional.empty(), Optional.empty()), Optional.empty());
    }

    @Override
    public State load(GenerationLease lease, int ordinal, Instant now) {
        return read(lease, ordinal, 0).current();
    }

    @Override
    public State beginInitiation(GenerationLease lease, int ordinal, Instant now) {
        return read(lease, ordinal, 0).phase(MultipartPhase.INITIATING);
    }

    @Override
    public State recordUpload(GenerationLease lease, int ordinal, String upload, Instant now) {
        var cut = read(lease, ordinal, 0);
        var value = cut.current();
        if (value.uploadId().isPresent()) {
            cut.requireUpload(upload);
            return value;
        }
        return cut.commit(new State(value.draft(), value.targetUri(), MultipartPhase.UPLOADING,
                Optional.of(upload), 0, Optional.empty(), Optional.empty()), Optional.empty());
    }

    @Override
    public State beginPart(GenerationLease lease, int ordinal, int number, Instant now) {
        var cut = read(lease, ordinal, 0);
        if (number != cut.current().acknowledgedParts() + 1) throw new IllegalArgumentException("Unordered part");
        return cut.phase(MultipartPhase.PART_ISSUED);
    }

    @Override
    public State recordPart(GenerationLease lease, int ordinal, String upload, Part original, Instant now) {
        var cut = read(lease, ordinal, original.number() - 1);
        var value = cut.current();
        cut.requireUpload(upload);
        if (value.draft().partSize(original.number()) != original.sizeBytes()) {
            throw new IllegalArgumentException("Part length differs from the original draft");
        }
        if (original.number() <= value.acknowledgedParts()) {
            if (!cut.selection().etags().get(0).equals(original.etag())) throw new IllegalArgumentException("Changed part");
            return value;
        }
        return cut.commit(new State(value.draft(), value.targetUri(), MultipartPhase.UPLOADING,
                value.uploadId(), original.number(), Optional.empty(), Optional.empty()), Optional.of(original.etag()));
    }

    @Override
    public List<Part> partsAfter(GenerationLease lease, int ordinal, int after, Instant now) {
        var cut = read(lease, ordinal, after);
        var tags = cut.selection().etags();
        var value = cut.current();
        if (after < 0 || tags.size() != Math.min(GenerationMultipart.MAX_PAGE, value.acknowledgedParts() - after)) {
            throw new IllegalStateException("Missing original multipart acknowledgements");
        }
        return java.util.stream.IntStream.range(0, tags.size()).mapToObj(i -> {
            int n = after + 1 + i;
            return new Part(n, value.draft().partSize(n), tags.get(i));
        }).toList();
    }

    @Override
    public State beginCompletion(GenerationLease lease, int ordinal, Instant now) {
        return read(lease, ordinal, 0).phase(MultipartPhase.COMPLETING);
    }

    @Override
    public State recordCompletion(GenerationLease lease, int ordinal, String upload, Completion value, Instant now) {
        var cut = read(lease, ordinal, 0);
        cut.requireUpload(upload);
        var row = cut.current();
        if (row.completion().isPresent()) {
            if (!row.completion().orElseThrow().equals(value)) throw new IllegalArgumentException("Changed completion");
            return row;
        }
        return cut.commit(new State(row.draft(), row.targetUri(), MultipartPhase.COMPLETED, row.uploadId(),
                row.acknowledgedParts(), Optional.of(value), Optional.empty()), Optional.empty());
    }

    @Override
    public State beginAbort(GenerationLease lease, int ordinal, Instant now) {
        return read(lease, ordinal, 0).phase(MultipartPhase.ABORTING);
    }

    @Override
    public State recordAbort(GenerationLease lease, int ordinal, String upload, Instant now) {
        var cut = read(lease, ordinal, 0);
        cut.requireUpload(upload);
        return cut.current().phase() == MultipartPhase.ABORTED ? cut.current() : cut.phase(MultipartPhase.ABORTED);
    }

    @Override
    public State recordVerified(GenerationLease lease, int ordinal, Verification value, Instant now) {
        var cut = read(lease, ordinal, 0);
        var row = cut.current();
        var actual = cut.contract().multipartRevision(row.targetUri(), row.completion().orElseThrow().versionId(),
                row.draft().sizeBytes());
        if (!actual.equals(value.revision())) throw new IllegalArgumentException("Wrong versioned readback");
        if (row.verification().isPresent()) {
            if (!row.verification().orElseThrow().equals(value)) throw new IllegalArgumentException("Changed readback");
            return row;
        }
        return cut.commit(new State(row.draft(), row.targetUri(), row.phase(), row.uploadId(), row.acknowledgedParts(),
                row.completion(), Optional.of(value)), Optional.empty());
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        var raw = value.getBytes(StandardCharsets.UTF_8);
        if (raw.length == 0 || raw.length > 8192) throw new IllegalArgumentException("Invalid multipart receipt");
        out.writeShort(raw.length);
        out.write(raw);
    }

    private static String text(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        if (size == 0 || size > 8192) throw new IllegalArgumentException("Invalid multipart text length");
        byte[] data = new byte[size];
        in.readFully(data);
        return new String(data, StandardCharsets.UTF_8);
    }

    private static byte[] encode(State row) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.writeShort(row.draft().ordinal());
            out.writeLong(row.draft().sizeBytes());
            out.write(HexFormat.of().parseHex(row.draft().sha256()));
            text(out, row.targetUri());
            out.writeByte(phase(row.phase()));
            if (row.uploadId().isPresent()) text(out, row.uploadId().orElseThrow());
            out.writeShort(row.acknowledgedParts());
            if (row.completion().isPresent()) {
                var receipt = row.completion().orElseThrow();
                text(out, receipt.versionId());
                text(out, receipt.etag());
            }
            out.writeBoolean(row.verification().isPresent());
            return bytes.toByteArray();
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }

    private static int phase(MultipartPhase phase) {
        return switch (phase) {
            case RESERVED -> 1;
            case INITIATING -> 2;
            case UPLOADING -> 3;
            case PART_ISSUED -> 4;
            case COMPLETING -> 5;
            case COMPLETED -> 6;
            case ABORTING -> 7;
            case ABORTED -> 8;
        };
    }

    static void requireVerified(GenerationClient client, GenerationClient.Work work, int rank,
            MetaGenerationJobs.Original original, org.pangrova.generation.api.page.GenerationPage page,
            org.pangrova.generation.api.page.GenerationPageCompletion receipt,
            Instant deadline, MetaCallDeadline workflow) {
        var job = original.job();
        var stage = original.dispatch().stageGraph().requireStage(page.stageId());
        var cohort = TabularOutputCohortContract.fromFrozenStage(stage, job.artifactId(), job.stagingGeneration(),
                job.sourceId(), job.sourceSnapshot());
        if (cohort.isEmpty()) return;
        var contract = cohort.orElseThrow();
        for (var output : receipt.outputs()) {
            if (!contract.requiresMultipart(output.sizeBytes())) continue;
            var selected = client.parts(work, rank, receipt.ownerEpoch(), receipt.fencingToken(), output.ordinal(),
                    0, deadline, workflow);
            if (selected.state().isEmpty()) {
                throw new IllegalStateException("Missing original multipart receipt");
            }
            var state = decode(selected, contract);
            contract.requireMultipartDraft(output.sizeBytes(), selected.reservedBytes(), original.dispatch().maxSpillBytes());
            var verification = state.verification().orElseThrow();
            if (state.draft().ordinal() != output.ordinal() || !state.targetUri().equals(output.opaqueUri())
                    || !verification.observedSha256().equals(output.checksumSha256())
                    || !verification.revision().equals(output.exactRevision().orElseThrow())) {
                throw new IllegalStateException("Generation output differs from its verified multipart revision");
            }
        }
    }

    private static State decode(GenerationClient.Multipart original, TabularOutputCohortContract contract) {
        try (var in = new DataInputStream(original.state().newInput())) {
            int ordinal = in.readUnsignedShort();
            long size = in.readLong();
            var draft = new Draft(ordinal, HexFormat.of().formatHex(in.readNBytes(32)), size);
            String target = text(in);
            int code = in.readUnsignedByte();
            var phase = java.util.Arrays.stream(MultipartPhase.values()).filter(p -> phase(p) == code)
                    .findFirst().orElseThrow();
            var upload = code <= 2 ? Optional.<String>empty() : Optional.of(text(in));
            int count = in.readUnsignedShort();
            var completed = phase == MultipartPhase.COMPLETED ? Optional.of(new Completion(text(in), text(in)))
                    : Optional.<Completion>empty();
            var verified = in.readBoolean() ? Optional.of(new Verification(contract.multipartRevision(
                    target, completed.orElseThrow().versionId(), size), draft.sha256())) : Optional.<Verification>empty();
            var row = new State(draft, target, phase, upload, count, completed, verified);
            if (!original.state().equals(com.google.protobuf.ByteString.copyFrom(encode(row)))) {
                throw new IllegalArgumentException("Noncanonical generation multipart receipt");
            }
            return row;
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }
}
