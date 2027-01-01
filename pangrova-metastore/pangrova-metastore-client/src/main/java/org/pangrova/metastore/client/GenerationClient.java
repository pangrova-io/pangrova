package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.SourceExactClosureAck;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec.SelectedReadReceipts;
import org.pangrova.protocol.meta.v1.GenerationCursor;
import org.pangrova.protocol.meta.v1.GenerationIdentity;
import org.pangrova.protocol.meta.v1.GenerationObservation;
import org.pangrova.protocol.meta.v1.GenerationSchedule;
import org.pangrova.protocol.meta.v1.ReadGenerationRequest;
import org.pangrova.protocol.meta.v1.ReadGenerationResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Comparator;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Immutable Generation input. Embedded export transactions use exactly the same encoding. */
@Internal
public final class GenerationClient {
    private static final int LIMIT = 448 * 1024;
    private static final int MAX_PAGES = 4096;
    private static final int MAX_ACCESS = 256;
    private static final int MAX_FRAME = 512 * 1024;
    private static final byte[] DOMAIN = ascii("PANGROVA-META-GENERATION-V17\0");
    private static final byte[] STATEMENT = ascii("PANGROVA-META-GENERATION-SUBMISSION-V17\0");
    private static final MethodDescriptor<ReadGenerationRequest, ReadGenerationResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadGenerationMethod(),
                    ReadGenerationResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    GenerationClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw invalid("Invalid generation source route");
        }
    }

    public static String statement(Submission submission) {
        return HexFormat.of().formatHex(hash(STATEMENT, submission.canonical()));
    }

    public void submit(DdlOwner owner, String acceptance, long revision, Submission submission,
            Instant deadline, MetaCallDeadline workflow) {
        if (!SourceAuthorityChecks.digestMatches(owner.coordinatorCertificate(), certificate)
                || revision <= 0 || !submission.executionKind().equals("BUILD")
                || submission.artifactType().equals("TABULAR_EXPORT")
                || submission.idempotency().startsWith(GeneratedAppendAdmission.PREFIX)) {
            throw invalid("Generation requires its original accepted build statement");
        }
        var body = encode(out -> {
            out.writeByte(1);
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(digestBytes(acceptance));
            out.writeLong(revision);
            out.write(submission.canonical());
        });
        mutate(body, deadline, workflow);
    }

    public void submitGenerated(GeneratedAppendAdmission admission, Submission submission,
            Instant deadline, MetaCallDeadline workflow) {
        mutate(admission.request(submission, certificate), deadline, workflow);
    }

    /** A real provider hold must be reserved and confirmed before the first source split enumeration. */
    public void prepareGeneratedHold(GeneratedAppendAdmission authority, String generation, boolean confirmed,
            Instant deadline, MetaCallDeadline workflow) {
        mutate(authority.prepare(generation, confirmed, certificate), deadline, workflow);
    }

    public void advanceGeneratedHold(GeneratedAppendAdmission authority, Work work, Instant deadline,
            MetaCallDeadline workflow) {
        var pin = work.generatedHold().orElseThrow();
        if (!certificate.equals(ByteString.copyFrom(authority.actor().certificateSha256()))
                || pin.phase() == GeneratedSourceHold.Phase.RELEASED || !pin.query().equals(authority.original().query())
                || !pin.proposal().equals(authority.original().proposal()) || !pin.target().equals(authority.target())
                || !pin.table().equals(authority.original().source().uuid()) || pin.snapshot() != authority.original().source().snapshot()
                || !pin.metadata().equals(authority.original().source().metadataSha256())
                || !work.original().tenant().equals(authority.original().tenant())) throw invalid("Foreign generated source hold");
        byte[] body = encode(out -> {
            out.writeByte(9);
            out.write(authority.actor().certificateSha256());
            out.writeLong(authority.actor().enrollmentRevision());
            CoordinatorMembershipIntentCodec.fence(out, authority.holder());
            out.writeLong(authority.term());
            out.writeLong(authority.original().revision());
            text(out, work.original().tenant(), 1024);
            text(out, work.original().job(), 1024);
            out.write(org.pangrova.common.crypto.Sha256Digests.sha256().digest(work.original().canonical()));
            out.write(pin.canonical());
            out.writeLong(pin.revision());
        });
        mutate(body, deadline, workflow);
    }

    /** Only a successful authorized source read can positively report a not-yet-published projection. */
    public boolean overlayPublished(GeneratedOverlayReader.Request r,org.pangrova.protocol.v2.GeneratedColumnSet columns,
            Instant end,MetaCallDeadline wf) {
        var definitions=columns.toByteArray();
        if (definitions.length==0 || definitions.length>448*1024
                || !org.pangrova.common.crypto.Sha256Digests.sha256Hex(definitions).equals(r.definitionsSha256())) {
            throw invalid("Foreign generated projection declaration");
        }
        var select=ByteString.copyFrom(encode(out->{out.writeByte(4);out.write(r.body());out.writeInt(definitions.length);out.write(definitions);}));
        var page=read(ReadGenerationRequest.newBuilder().setGeneratedReader(select),end,wf);
        if (page.hasOriginal() || page.hasCompletion() || page.hasNextPage() || page.hasNext() || page.getCandidatesCount()!=0
                || page.getGeneratedPublication().size()!=1) throw invalid("Expected authoritative generated overlay availability");
        return switch(page.getGeneratedPublication().byteAt(0)) {
            case 0 -> false; case 1 -> true; default -> throw invalid("Invalid generated overlay availability");
        };
    }

    public boolean nativeIndexPublished(NativeIndexReader.Request request,Instant end,MetaCallDeadline workflow) {
        var probe=ByteString.copyFrom(encode(out->{out.write(request.body());out.writeByte(2);}));
        var page=read(indexSelector(request,probe),end,workflow);
        if(page.hasOriginal()||page.hasCompletion()||page.hasGrant()||indexHolding(request,page).size()!=1||page.hasNext()||page.hasNextPage()||page.getCandidatesCount()!=0)
            throw invalid("Foreign Native index discovery");
        return switch(indexHolding(request,page).byteAt(0)){case 0->false;case 1->true;default->throw invalid("Unrecognized Native index state");};
    }
    /** An original foreground SQL reader, not the builder or a generated-column overlay. */
    public NativeIndexReader.Held retainNativeIndex(NativeIndexReader.Request request,Instant end,MetaCallDeadline workflow) throws IOException {
        if (!certificate.equals(ByteString.copyFrom(digestBytes(request.owner().coordinatorCertificate())))) throw invalid("Foreign index reader certificate");
        long at=mutate(encode(out->{out.writeByte(request.textReader()?13:12);out.write(request.body());}),end,workflow);
        return heldNativeIndex(request,at,end,workflow);
    }
    /** A physical dispatch may only reopen already committed holds. It is never a new issuer. */
    public NativeIndexReader.Held heldNativeIndex(NativeIndexReader.Request request,Instant end,MetaCallDeadline workflow) throws IOException {
        return heldNativeIndex(request,0,end,workflow);
    }
    private NativeIndexReader.Held heldNativeIndex(NativeIndexReader.Request request,long at,Instant end,MetaCallDeadline workflow) throws IOException {
        if (!certificate.equals(ByteString.copyFrom(digestBytes(request.owner().coordinatorCertificate())))) throw invalid("Foreign index reader certificate");
        var page=read(indexSelector(request,request.selection(-1)),end,workflow);
        if (indexHolding(request,page).isEmpty()||!page.hasOriginal()||page.hasCompletion()||page.hasGrant()||page.hasNext()||page.hasNextPage()
                || page.getCandidatesCount()!=0||page.getApplied().getIndex()<at) throw invalid("Original index retention is unavailable");
        return NativeIndexReader.decode(request,Submission.decode(page.getOriginal().toByteArray()),indexHolding(request,page),page.getApplied().getIndex());
    }

    /** Exactly one originally registered and completed rank, under the same frozen SELECT and pair of pins. */
    public Completion nativeIndexReceipt(NativeIndexReader.Held held,int rank,Instant end,MetaCallDeadline workflow) {
        if (rank<0||rank>=Work.firstStage(held.original()).size()) throw invalid("Foreign Native index rank");
        var page=read(indexSelector(held.request(),held.request().selection(rank)),end,workflow);
        if(page.hasOriginal()||!page.hasCompletion()||!held.originalHolding().equals(indexHolding(held.request(),page))
                ||page.hasNext()||page.hasNextPage()||page.getCandidatesCount()!=0) throw invalid("Foreign Native index rank evidence");
        return completion(page).orElseThrow();
    }

    private static ReadGenerationRequest.Builder indexSelector(NativeIndexReader.Request r,ByteString bytes){
        var b=ReadGenerationRequest.newBuilder();return r.textReader()?b.setNativeTextReader(bytes):b.setNativeIndexReader(bytes);
    }
    private static ByteString indexHolding(NativeIndexReader.Request r,GenerationObservation page){
        return r.textReader()?page.getNativeTextReader():page.getNativeIndexReader();
    }
    /** Atomic source and output retention under this SELECT's actual accepted owner. */
    public GeneratedOverlayReader.Held retainOverlay(GeneratedOverlayReader.Request r, Instant end,
            MetaCallDeadline wf) throws IOException {
        if (!certificate.equals(ByteString.copyFrom(digestBytes(r.owner().coordinatorCertificate())))) {
            throw invalid("Foreign generated reader certificate");
        }
        long at = mutate(encode(out -> {out.writeByte(11);out.write(r.body());}), end, wf);
        var page = read(ReadGenerationRequest.newBuilder().setGeneratedReader(r.selection(-1)),end,wf);
        if (!page.hasGeneratedPublication() || !page.hasOriginal() || page.hasCompletion()
                || page.hasNext() || page.hasNextPage() || page.getCandidatesCount()!=0 || page.getApplied().getIndex()<at) {
            throw invalid("Generated reader did not acquire its original");
        }
        return GeneratedOverlayReader.decode(r,Submission.decode(page.getOriginal().toByteArray()),
                page.getGeneratedPublication(),page.getApplied().getIndex());
    }

    public GeneratedOverlayReader.Held heldOverlay(GeneratedOverlayReader.Lookup lookup, Instant end, MetaCallDeadline wf) throws IOException {
        var page=read(ReadGenerationRequest.newBuilder().setGeneratedReader(lookup.selection()),end,wf);
        if (!page.hasOriginal() || !page.hasGeneratedPublication() || page.hasCompletion() || page.hasGrant()
                || page.hasNext() || page.hasNextPage() || page.getCandidatesCount()!=0) throw invalid("Expected a held generated overlay");
        var r=lookup.request(page.getGeneratedPublication());
        var observed=GeneratedOverlayReader.decode(r,Submission.decode(page.getOriginal().toByteArray()),page.getGeneratedPublication(),page.getApplied().getIndex());
        if (!observed.original().artifact().equals(lookup.artifact()) || !observed.original().generation().equals(lookup.generation())
                || !observed.publication().manifest().equals(lookup.manifest())) throw invalid("Foreign held overlay");
        return observed;
    }

    public Completion overlayReceipt(GeneratedOverlayReader.Held held, int rank, Instant end, MetaCallDeadline wf) {
        if (rank<0 || rank>=Work.firstStage(held.original()).size()) throw invalid("Foreign generated reader rank");
        var page=read(ReadGenerationRequest.newBuilder().setGeneratedReader(held.request().selection(rank)),end,wf);
        if (page.hasOriginal() || page.hasGeneratedPublication() || !page.hasCompletion() || page.hasNextPage()
                || page.hasNext() || page.getCandidatesCount()!=0) throw invalid("Expected one held Native receipt");
        return completion(page).orElseThrow();
    }

    /** The producer comes from the signed index job and the current, unissued page lease. */
    public record IndexInput(UUID table, GeneratedNativePublication publication) {}

    public IndexInput heldIndexInput(Work index, DdlOwner owner, int position, long fence, Instant end,
            MetaCallDeadline workflow) throws IOException {
        var selector = indexInputSelector(index, owner, position, fence, -1);
        var page = read(ReadGenerationRequest.newBuilder().setGeneratedReader(selector), end, workflow);
        if (!page.hasOriginal() || !page.hasGeneratedPublication() || page.hasCompletion()
                || page.hasGrant() || page.hasNext() || page.hasNextPage() || page.getCandidatesCount() != 0
                || page.getApplied().getIndex() < fence || page.getGeneratedPublication().size() > 64 * 1024) {
            throw invalid("Expected the generated input of the current index page");
        }
        var job = Submission.decode(page.getOriginal().toByteArray());
        try (var in = new DataInputStream(page.getGeneratedPublication().newInput())) {
            if (!Arrays.equals(in.readNBytes(selector.size()), selector.toByteArray())) {
                throw invalid("Foreign generated index lease");
            }
            var table = new UUID(in.readLong(), in.readLong());
            var column = field(in);
            var result = GeneratedNativePublication.read(in, job, page.getApplied().getIndex(),
                    index.original().tenant(), table, column);
            if (result.sourcePublicationRevision() >= fence) throw invalid("Late generated index input");
            return new IndexInput(table, result);
        }
    }

    public Completion indexInputReceipt(Work index, DdlOwner owner, int position, long fence,
            GeneratedNativePublication input, int rank, Instant end, MetaCallDeadline workflow) {
        if (rank < 0 || rank >= Work.firstStage(input.original()).size()
                || !input.original().tenant().equals(index.original().tenant())
                || input.sourcePublicationRevision() >= fence) throw invalid("Foreign generated index input receipt");
        var selector = indexInputSelector(index, owner, position, fence, rank);
        var page = read(ReadGenerationRequest.newBuilder().setGeneratedReader(selector), end, workflow);
        if (page.hasOriginal() || page.hasGeneratedPublication() || page.hasGrant() || !page.hasCompletion()
                || page.hasNext() || page.hasNextPage() || page.getCandidatesCount() != 0
                || page.getApplied().getIndex() < fence) throw invalid("Expected a generated index input receipt");
        return completion(page).orElseThrow();
    }

    private ByteString indexInputSelector(Work work, DdlOwner owner, int position, long fence, int rank) {
        var job = work.original();
        if (!"VECTOR_INDEX".equals(job.artifactType()) || !"BUILD".equals(job.executionKind())
                || !SourceAuthorityChecks.digestMatches(owner.coordinatorCertificate(), certificate)
                || position < 0 || position >= work.initial().size() || fence <= 0 || rank < -1 || rank >= 4096
                || !work.canPrepareTask()) {
            throw invalid("Expected a live vector index page lease");
        }
        return ByteString.copyFrom(inputLease(work, owner, position, fence, rank));
    }

    private byte[] inputLease(Work work, DdlOwner owner, int position, long fence, int rank) {
        var job = work.original();
        return encode(out -> {
            out.writeByte(5);
            SourceCatalogIntentCodec.writeOwner(out, owner);
            field(out, job.tenant());
            field(out, job.job());
            out.write(hash(new byte[0], job.canonical()));
            out.write(work.grant().orElseThrow(() -> invalid("Missing original input read policy")).digest().toByteArray());
            out.writeShort(position);
            out.writeLong(fence);
            out.writeBoolean(rank >= 0);
            if (rank >= 0) out.writeShort(rank);
        });
    }

    /** Prove an SDK-selected subset under the original page lease, without a directory or member listing. */
    public void verifyDatasetInput(Work work, DdlOwner owner, int position, long fence,
            TrainingDatasetClient.Hold hold, SelectedReadReceipts selected, Instant end, MetaCallDeadline workflow) {
        byte[] prefix = datasetInputPrefix(0xfe, work, owner, position, fence, hold);
        if (selected.objects().size() > 4096 || selected.objects().size() > selected.completeDataObjects()
                || selected.objects().isEmpty() != (selected.completeDataObjects() == 0)) {
            throw invalid("Expected a live ordinary Lance export page");
        }
        var selector = encode(out -> {
            out.write(prefix);
            out.write(memberDigest(selected.manifest()));
            out.writeLong(selected.completeDataObjects());
            out.write(digestBytes(selected.completeMembershipSha256()));
            out.writeShort(selected.objects().size());
            for (var member : selected.objects()) out.write(memberDigest(member));
        });
        var page = read(ReadGenerationRequest.newBuilder().setDatasetReader(ByteString.copyFrom(selector)), end, workflow);
        if (page.hasOriginal() || page.hasNext() || page.hasNextPage() || page.hasCompletion()
                || page.getCandidatesCount() != 0 || page.getApplied().getIndex() < fence
                || !page.getDatasetPublication().equals(ByteString.copyFrom(hash(new byte[0], selector)))) {
            throw invalid("Unconfirmed original Dataset export receipts");
        }
    }

    private byte[] datasetInputPrefix(int tag, Work work, DdlOwner owner, int position, long fence,
            TrainingDatasetClient.Hold hold) {
        var job = work.original();
        if (!"EXPORT".equals(job.executionKind()) || !"TABULAR_EXPORT".equals(job.artifactType())
                || !job.artifact().startsWith("training-dataset/")
                || !SourceAuthorityChecks.digestMatches(owner.coordinatorCertificate(), certificate)
                || !job.executionId().equals(owner.anchor().executionId())
                || position < 0 || position >= work.initial().size() || fence <= 0
                || !work.canPrepareTask()
                || hold.phase() != TrainingDatasetClient.Phase.PINNED
                || hold.lance().filter(TrainingDatasetClient.LanceHold::coLocated).isEmpty()) {
            throw invalid("Expected a live ordinary Lance export page");
        }
        return encode(out -> {
            out.writeByte(tag);
            SourceCatalogIntentCodec.frame(out, inputLease(work, owner, position, fence, -1));
            field(out, hold.source());
            hold.identity().writeTo(out);
        });
    }

    /** Only the named held input on this still-unissued page can be reopened. No ambient catalog listing. */
    public List<ExactReceipt> datasetInputOriginals(Work work, DdlOwner owner, int position, long fence,
            TrainingDatasetClient.Hold hold, CatalogObjectMembership.Scope scope,
            Instant end, MetaCallDeadline workflow) {
        byte[] prefix = datasetInputPrefix(0xfd, work, owner, position, fence, hold);
        var ordered = new ArrayList<ExactReceipt>();
        long complete = -1;
        String membership = null;
        do {
            int after = ordered.isEmpty() ? 0 : ordered.size() - 1;
            byte[] selector = encode(out -> {
                out.write(prefix);
                out.writeInt(after);
            });
            var page = read(ReadGenerationRequest.newBuilder().setDatasetReader(ByteString.copyFrom(selector)),
                    end, workflow);
            if (page.hasOriginal() || page.hasNext() || page.hasNextPage() || page.hasCompletion()
                    || page.getCandidatesCount() != 0 || page.getApplied().getIndex() < fence) {
                throw invalid("Unexpected Dataset original page");
            }
            try (var in = new DataInputStream(page.getDatasetPublication().newInput())) {
                if (in.readUnsignedByte() != 0xfd || !Arrays.equals(in.readNBytes(32), hash(new byte[0], selector))) {
                    throw invalid("Changed Dataset original selection");
                }
                long total = in.readLong();
                String digest = inputDigest(in);
                var manifest = inputObject(in, scope);
                if (total < 0 || total > SourceExactClosureAck.MAX_DATA_OBJECTS || in.readInt() != after) {
                    throw invalid("Invalid Dataset original cursor");
                }
                if (ordered.isEmpty()) {
                    ordered.add(manifest);
                    complete = total;
                    membership = digest;
                } else if (complete != total || !membership.equals(digest) || !ordered.get(0).equals(manifest)) {
                    throw invalid("Dataset originals changed across pages");
                }
                int count = in.readUnsignedShort();
                if (count != Math.min(16, complete - after)) throw invalid("Incomplete Dataset original page");
                for (int i = 0; i < count; i++) {
                    var data = inputObject(in, scope);
                    if (data.uri().equals(manifest.uri())) throw invalid("Manifest reused as DATA");
                    ordered.add(data);
                }
                if (in.read() != -1) throw invalid("Trailing Dataset original bytes");
            } catch (IOException e) {
                throw new IllegalArgumentException("Malformed Dataset originals", e);
            }
        } while (ordered.size() - 1 < complete);
        var actual = CatalogObjectMembership.retained(scope,
                ordered.stream().skip(1).map(entry -> entry.toMembershipReceipt(scope)).iterator());
        if (actual.objectCount(scope) != complete || !actual.digest(scope).equals(membership)) {
            throw invalid("Dataset original membership differs from its hold");
        }
        return List.copyOf(ordered);
    }

    private static ExactReceipt inputObject(DataInputStream in, CatalogObjectMembership.Scope scope) throws IOException {
        if (in.readUnsignedByte() != 1) throw invalid("Only S3 Dataset originals are supported");
        String namespace = inputDigest(in);
        String key = inputText(in);
        var revision = new ExactObjectRevision(StorageType.S3, namespace, key, inputText(in), in.readLong());
        var root = java.net.URI.create(scope.tableRoot());
        var receipt = new ExactReceipt("s3://" + root.getRawAuthority() + "/" + key, revision, inputDigest(in));
        receipt.toMembershipReceipt(scope);
        return receipt;
    }

    private static String inputDigest(DataInputStream in) throws IOException {
        byte[] bytes = in.readNBytes(32);
        SourceAuthorityChecks.requireNonzeroDigest(bytes, "Dataset original");
        return HexFormat.of().formatHex(bytes);
    }

    private static String inputText(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        if (size == 0 || size > 8192 || size > in.available()) throw invalid("Malformed Dataset object text");
        return UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(in.readNBytes(size))).toString();
    }

    private static byte[] memberDigest(ExactReceipt receipt) {
        var revision = receipt.revision();
        if (revision.provider() != StorageType.S3) {
            throw invalid("Expected S3 receipts for an ordinary Lance export");
        }
        return hash(new byte[0], encode(out -> {
            out.writeByte(1);
            out.write(digestBytes(revision.scopeSha256()));
            text(out, revision.objectKey(), 8192);
            text(out, revision.versionId(), 8192);
            out.writeLong(revision.sizeBytes());
            out.write(digestBytes(receipt.sha256()));
        }));
    }

    /** Dataset pinning happened atomically in TrainingDatasetClient; this operation cannot acquire an alternate holder. */
    public GeneratedDatasetReader.Held heldDataset(GeneratedDatasetReader.Request r, Instant end,MetaCallDeadline wf) throws IOException {
        if(!certificate.equals(ByteString.copyFrom(r.actor().certificateSha256())))throw invalid("Foreign Dataset actor");
        var page=read(ReadGenerationRequest.newBuilder().setDatasetReader(r.select(-1)),end,wf);
        if(!page.hasOriginal() || !page.hasDatasetPublication() || page.hasGeneratedPublication() || page.hasGrant()
                || page.hasCompletion() || page.hasNext() || page.hasNextPage() || page.getCandidatesCount()!=0)throw invalid("Expected original held Dataset publication");
        return GeneratedDatasetReader.decode(r,Submission.decode(page.getOriginal().toByteArray()),page.getDatasetPublication(),page.getApplied().getIndex());
    }
    public Completion datasetReceipt(GeneratedDatasetReader.Held held,int rank,Instant end,MetaCallDeadline wf) {
        if(rank<0 || rank>=Work.firstStage(held.publication().original()).size()
                || !certificate.equals(ByteString.copyFrom(held.request().actor().certificateSha256())))throw invalid("Foreign Dataset receipt");
        var page=read(ReadGenerationRequest.newBuilder().setDatasetReader(held.request().select(rank)),end,wf);
        if(page.hasOriginal() || page.hasDatasetPublication() || page.hasGeneratedPublication() || page.hasGrant() || !page.hasCompletion()
                || page.hasNext() || page.hasNextPage() || page.getCandidatesCount()!=0 || page.getApplied().getIndex()<held.request().version().revision())throw invalid("Expected exact Dataset Native receipt");
        return completion(page).orElseThrow();
    }

    public record Publication(String manifest, String reports, Instant publishedAt, long revision) {
        public Publication {
            digestBytes(manifest);
            digestBytes(reports);
            Objects.requireNonNull(publishedAt);
            if (revision <= 0) throw invalid("Invalid generation publication revision");
        }
    }

    public record Completion(Instant acquired, Instant issued, Instant until, Instant at,
            ByteString attempt, ByteString report) {
        public Completion {
            if (attempt.isEmpty() || attempt.size() > 4096 || report.isEmpty() || report.size() > 48 * 1024
                    || issued.isBefore(acquired) || at.isBefore(issued) || !at.isBefore(until)) {
                throw invalid("Invalid generation receipt or grant boundary");
            }
        }
    }

    public Optional<Completion> completion(Work work, int rank, Instant deadline, MetaCallDeadline workflow) {
        return completions(work, deadline, workflow).at(rank);
    }

    /** One immutable selection per replay. Each receipt still requires its own authorized read. */
    public CompletionReader completions(Work work, Instant deadline, MetaCallDeadline workflow) {
        return new CompletionReader(work, deadline, workflow);
    }

    public final class CompletionReader {
        private final List<Page> pages;
        private final org.pangrova.protocol.meta.v1.GenerationCompletionSelector selection;
        private final Instant deadline;
        private final MetaCallDeadline workflow;

        private CompletionReader(Work work, Instant deadline, MetaCallDeadline workflow) {
            var original = work.original();
            this.pages = work.initial();
            this.selection = org.pangrova.protocol.meta.v1.GenerationCompletionSelector.newBuilder()
                    .setIdentity(identity(original.tenant(), original.job()))
                    .setOriginalSha256(ByteString.copyFrom(hash(new byte[0], original.canonical())))
                    .build();
            this.deadline = deadline;
            this.workflow = workflow;
        }

        public List<Page> pages() {
            return pages;
        }

        public Optional<Completion> at(int rank) {
            if (rank < 0 || rank >= pages.size()) throw invalid("Invalid receipt position");
            var request = ReadGenerationRequest.newBuilder().setCompletion(selection.toBuilder().setPosition(rank));
            var page = read(request, deadline, workflow);
            if (page.hasNext() || page.getCandidatesCount() != 0 || page.hasNextPage() || page.hasOriginal()) {
                throw invalid("Expected one generation receipt");
            }
            return completion(page);
        }
    }

    private static Optional<Completion> completion(GenerationObservation page) {
        if (!page.hasCompletion()) return Optional.empty();
        var receipt = page.getCompletion();
        if (!receipt.hasAcquiredAt() || !receipt.hasIssuedAt() || !receipt.hasExpiresAt() || !receipt.hasCompletedAt()) {
            throw invalid("Generation receipt lacks lease timestamps");
        }
        return Optional.of(new Completion(MetaWireCodec.decodeInstant(receipt.getAcquiredAt()),
                MetaWireCodec.decodeInstant(receipt.getIssuedAt()), MetaWireCodec.decodeInstant(receipt.getExpiresAt()),
                MetaWireCodec.decodeInstant(receipt.getCompletedAt()), receipt.getIssuedAttempt(), receipt.getNativeReport()));
    }

    /** The Worker and lease are compared together, before transport is allowed to send. */
    public void issue(Work work, DdlOwner owner, long epoch, int rank, long fence, String worker, String host, int port,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal, Instant deadline, MetaCallDeadline workflow) {
        var identity = seal.getAttempt();
        org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.validate(seal, identity.getTaskId());
        byte[] attempt = identity.toByteArray();
        if (!identity.hasWorkerExecutionIdentity() || identity.getControlEpoch() != epoch
                || identity.getFencingToken() != fence || !identity.getQueryOrJobId().equals(owner.anchor().executionId())
                || seal.getDeadlineEpochMs() <= Instant.now().toEpochMilli()) {
            throw invalid("Different generation issue authority");
        }
        if (port <= 0 || port > 65535 || attempt.length == 0 || attempt.length > 2048) {
            throw invalid("Invalid Worker assignment");
        }
        applyPage(work, owner, epoch, rank, fence, owner.anchor().expiresAt(), PageAction.ISSUE, out -> {
            field(out, worker);
            field(out, host);
            out.writeShort(port);
            out.writeShort(attempt.length);
            out.write(attempt);
            seal.getCanonicalRequestChecksum().getDigest().writeTo(out);
            out.write(hash(new byte[0], seal.toByteArray()));
            out.writeLong(seal.getDeadlineEpochMs());
        }, deadline, workflow);
    }

    public void complete(Work work, DdlOwner owner, long epoch, int rank, long fence, byte[] report,
            Instant deadline, MetaCallDeadline workflow) {
        if (report.length == 0 || report.length > 48 * 1024) throw invalid("Invalid Native report size");
        applyPage(work, owner, epoch, rank, fence, owner.anchor().expiresAt(), PageAction.COMPLETE, out -> {
            out.writeShort(report.length);
            out.write(report);
        }, deadline, workflow);
    }

    public void publish(Work work, DdlOwner owner, long epoch, int rank, long fence, String manifest, String reports,
            Instant deadline, MetaCallDeadline workflow) {
        applyPage(work, owner, epoch, rank, fence, owner.anchor().expiresAt(), PageAction.PUBLISH, out -> {
            out.write(digestBytes(manifest));
            out.write(digestBytes(reports));
        }, deadline, workflow);
    }

    public record Multipart(ByteString state, long reservedBytes, List<String> etags) {
        public Multipart {
            etags = List.copyOf(etags);
            if (state.size() > 48 * 1024 || reservedBytes < 0 || etags.size() > 8 || etags.stream().anyMatch(String::isBlank)
                    || state.isEmpty() && !etags.isEmpty()) throw invalid("Invalid multipart receipts");
        }
    }

    public Multipart parts(Work work, int position, long epoch, long fence, int ordinal, int after,
            Instant deadline, MetaCallDeadline workflow) {
        var original = work.original();
        var page = org.pangrova.protocol.meta.v1.GenerationCompletionSelector.newBuilder()
                .setIdentity(identity(original.tenant(), original.job()))
                .setOriginalSha256(ByteString.copyFrom(hash(new byte[0], original.canonical())))
                .setPosition(position);
        var selector = org.pangrova.protocol.meta.v1.GenerationMultipartSelector.newBuilder().setPage(page)
                .setFence(fence).setEpoch(epoch).setOrdinal(ordinal).setAfterPart(after);
        var selected = read(ReadGenerationRequest.newBuilder().setMultipart(selector), deadline, workflow);
        if (!selected.hasMultipart() || selected.hasOriginal() || selected.getCandidatesCount() > 0
                || selected.hasNext() || selected.hasNextPage()) throw invalid("Missing multipart view");
        var parts = selected.getMultipart();
        return new Multipart(parts.getState(), parts.getReservedBytes(), parts.getEtagsList());
    }

    public enum MultipartWrite { ENTER_PROVIDER, RECORD }

    public void multipart(Work work, DdlOwner owner, long epoch, int rank, long fence, Multipart original,
            byte[] next, Optional<String> etag, MultipartWrite transition, Instant deadline, MetaCallDeadline workflow) {
        applyPage(work, owner, epoch, rank, fence, owner.anchor().expiresAt(),
                switch (transition) {
                    case ENTER_PROVIDER -> PageAction.ENTER_MULTIPART;
                    case RECORD -> PageAction.RECORD_MULTIPART;
                }, out -> {
            out.write(original.state().isEmpty() ? new byte[32] : hash(new byte[0], original.state().toByteArray()));
            out.writeLong(original.reservedBytes());
            out.write(next);
            out.writeBoolean(etag.isPresent());
            if (etag.isPresent()) text(out, etag.orElseThrow(), 8192);
        }, deadline, workflow);
    }

    public enum Change {
        DEFER(1), RETURN_UNISSUED(2), CANCEL(3), FAIL_UNISSUED(4);

        private final int code;
        Change(int code) { this.code = code; }
    }

    /** A return is an atomic absence check on the precise pre-send identity. */
    public void change(Work work, DdlOwner owner, Change action, int position, long fence, long epoch,
            String reason, Instant after, Instant deadline, MetaCallDeadline workflow) {
        if (!SourceAuthorityChecks.digestMatches(owner.coordinatorCertificate(), certificate)
                || reason == null || reason.isBlank() || work.publication().isPresent() || work.cancelled().isPresent() || work.failed().isPresent()) {
            throw invalid("Invalid Generation control transition");
        }
        var id = UUID.randomUUID();
        var original = work.original();
        byte[] body = encode(out -> {
            out.writeByte(6);
            SourceCatalogIntentCodec.writeOwner(out, owner);
            field(out, original.tenant());
            field(out, original.job());
            out.write(hash(new byte[0], original.canonical()));
            out.writeLong(id.getMostSignificantBits());
            out.writeLong(id.getLeastSignificantBits());
            out.write(hash(new byte[0], reason.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            out.writeByte(action.code);
            if (action == Change.RETURN_UNISSUED || action == Change.FAIL_UNISSUED) {
                if (position < 0 || position >= work.initial().size() || fence <= 0 || epoch <= 0) {
                    throw invalid("Invalid unissued page grant");
                }
                out.writeShort(position);
                out.writeLong(fence);
                out.writeLong(epoch);
            }
            if (action == Change.RETURN_UNISSUED || action == Change.DEFER) {
                out.writeLong(after.getEpochSecond());
                out.writeInt(after.getNano());
            }
        });
        mutate(body, deadline, workflow);
    }

    public record Grant(ByteString digest, java.util.Set<String> roles) {
        public Grant {
            SourceAuthorityChecks.requireNonzeroDigest(digest.toByteArray(), "Generation authority");
            roles = java.util.Set.copyOf(roles);
            if (roles.isEmpty() || roles.stream().anyMatch(String::isBlank)) throw invalid("Missing dispatch roles");
        }
    }

    /** A committed native report cohort. It is deliberately not a publication. */
    public record ReportedProgress(int completed, int expected, long revision, Instant lastCompletedAt) {
        public ReportedProgress {
            if (completed < 1 || expected < completed || revision < 1 || lastCompletedAt == null) {
                throw invalid("Invalid reported generation cohort");
            }
        }
    }

    /** A fenced coordinator-side pre-send failure. This is not a Worker terminal receipt. */
    public record FailedPage(int rank,long fence,ByteString reason,Instant at,int reported) {
        public FailedPage {
            SourceAuthorityChecks.requireNonzeroDigest(reason.toByteArray(),"Page failure reason");
            if(rank<0 || fence<=0 || reported<0 || at==null) throw invalid("Invalid failed generation page");
        }
    }

    public record Work(Submission original, Optional<Integer> nextPage, Optional<Publication> publication,
            Optional<Grant> grant, Optional<Instant> cancelled, Optional<GeneratedSourceHold> generatedHold,
            Optional<ReportedProgress> reported, Optional<FailedPage> failed) {
        public Work(Submission original,Optional<Integer> nextPage,Optional<Publication> publication,
                Optional<Grant> grant,Optional<Instant> cancelled,Optional<GeneratedSourceHold> generatedHold,
                Optional<ReportedProgress> reported) {
            this(original,nextPage,publication,grant,cancelled,generatedHold,reported,Optional.empty());
        }
        public Work(Submission original, Optional<Integer> nextPage, Optional<Publication> publication,
                Optional<Grant> grant, Optional<Instant> cancelled, Optional<GeneratedSourceHold> generatedHold) {
            this(original, nextPage, publication, grant, cancelled, generatedHold, Optional.empty());
        }
        public Work {
            failed.ifPresent(f->{
                if (publication.isPresent() || cancelled.isPresent() || nextPage.isPresent() || reported.isPresent()
                        || !original.executionKind().equals("EXPORT") || !original.artifactType().equals("TABULAR_EXPORT")
                        || !original.artifact().startsWith("training-dataset/") || original.pages().size()!=firstStage(original).size()
                        || f.rank()>=firstStage(original).size() || f.reported()>=firstStage(original).size()) {
                    throw invalid("Failed page does not match the original Dataset export");
                }
            });
            reported.ifPresent(r -> {
                if (publication.isPresent() || cancelled.isPresent() || grant.isEmpty()
                        || !original.executionKind().equals("EXPORT") || !original.artifactType().equals("TABULAR_EXPORT")
                        || r.expected() != original.pages().size() || r.expected() != firstStage(original).size()
                        || r.completed() == r.expected() && nextPage.isPresent()) {
                    throw invalid("Report cohort does not match the exact export");
                }
            });
            if (original.idempotency().startsWith(GeneratedAppendAdmission.PREFIX) != generatedHold.isPresent()
                    || generatedHold.filter(p -> p.phase() != GeneratedSourceHold.Phase.PINNED).isPresent()
                    && (nextPage.isPresent() || grant.isPresent())) throw invalid("Unconfirmed generated source hold");
            if (cancelled.isPresent() && (publication.isPresent() || nextPage.isPresent())) {
                throw invalid("Cancelled generation with a live page or publication");
            }
            nextPage.ifPresent(rank -> {
                if (rank < 0 || rank >= firstStage(original).size()) throw invalid("Invalid generation position");
            });
        }

        /** Current ACLs can survive a terminal job. A lease and a commit-time check are still required. */
        public boolean canPrepareTask() {
            return grant.isPresent() && publication.isEmpty() && cancelled.isEmpty() && failed.isEmpty()
                    && reported.filter(progress -> progress.completed() == progress.expected()).isEmpty();
        }

        public List<Page> initial() {
            return firstStage(original);
        }

        public static List<Page> firstStage(Submission original) {
            if ("TEXT_INDEX".equals(original.artifactType()) && "BUILD".equals(original.executionKind())
                    && original.job().startsWith("index-build:tenant-") && original.idempotency().startsWith(original.job()+":snapshot:")) {
                // The signed source-row binding and exact parent barriers are verified in Meta on every page transition.
                return original.pages().stream().sorted(Comparator.comparingInt(Page::ordinal)).toList();
            }
            int first = original.pages().stream().mapToInt(Page::stage).min().orElse(-1);
            return original.pages().stream().filter(page -> page.stage() == first)
                    .sorted(Comparator.comparingInt(Page::ordinal)).toList();
        }
    }

    /** A zero fence exclusively claims the next page. A positive fence can only extend its own unexpired lease. */
    public long lease(Work work, DdlOwner owner, long epoch, int rank, long fence, Instant expires,
            Instant deadline, MetaCallDeadline workflow) {
        return applyPage(work, owner, epoch, rank, fence, expires, PageAction.LEASE, out -> {}, deadline, workflow);
    }

    private enum PageAction {
        LEASE(2), ISSUE(3), COMPLETE(4), PUBLISH(5), ENTER_MULTIPART(7), RECORD_MULTIPART(7);

        private final int code;
        PageAction(int code) { this.code = code; }
    }

    private long applyPage(Work work, DdlOwner owner, long epoch, int rank, long fence, Instant expires, PageAction action,
            SourceCatalogIntentCodec.Writer bodyWriter, Instant deadline, MetaCallDeadline workflow) {
        var pages = work.initial();
        if (action == PageAction.ISSUE && !work.canPrepareTask()) {
            throw invalid("Generation job cannot issue another task");
        }
        if (action != PageAction.LEASE && fence == 0 || !SourceAuthorityChecks.digestMatches(owner.coordinatorCertificate(), certificate)
                || epoch <= 0 || rank < 0 || rank >= pages.size() || fence < 0
                || fence == 0 && work.nextPage().orElse(-1) != rank
                || expires.isAfter(owner.anchor().expiresAt())) {
            throw invalid("Generation lease differs from its selected work or owner");
        }
        var original = work.original();
        var nonce = UUID.randomUUID();
        var body = encode(out -> {
            out.writeByte(action.code);
            field(out, original.tenant());
            field(out, original.job());
            out.write(hash(new byte[0], original.canonical()));
            out.writeLong(nonce.getMostSignificantBits());
            out.writeLong(nonce.getLeastSignificantBits());
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(work.grant().orElseThrow(() -> invalid("No current generation policy")).digest().toByteArray());
            out.writeLong(epoch);
            field(out, pages.get(rank).id());
            out.writeShort(rank);
            out.writeLong(fence);
            out.writeLong(expires.getEpochSecond());
            out.writeInt(expires.getNano());
            bodyWriter.write(out);
        });
        long revision = switch (action) {
            case ISSUE, ENTER_MULTIPART -> enterProvider(body, fence, deadline, workflow);
            case LEASE, COMPLETE, PUBLISH, RECORD_MULTIPART -> mutate(body, deadline, workflow);
        };
        if (!expires.isAfter(Instant.now())) throw new IllegalStateException("Generation lease already expired");
        return fence == 0 ? revision : fence;
    }

    private org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest request(
            byte[] body, ByteString operation, Instant deadline) {
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_GENERATION_VALUE, operation, body, deadline);
        return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setGeneration(command.envelope()).build();
    }

    private long enterProvider(byte[] body, long fence, Instant deadline, MetaCallDeadline workflow) {
        var operation = ByteString.copyFrom(hash(DOMAIN, body));
        var request = request(body, operation, deadline);
        // A receipt proves registration only. Only this call's original ENTERED permits external I/O.
        var entry = new SourceMutationCall<Boolean>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!receipt.getGenerationSha256().equals(operation)) throw invalid("Foreign generation issue");
            return true;
        }, reason -> false, false);
        SourceEffectPermit.enter(entry,
                org.pangrova.protocol.meta.v1.SourceAuthorityEntered.Kind.NATIVE_PROVIDER, deadline, workflow);
        return fence;
    }

    private long mutate(byte[] body, Instant deadline, MetaCallDeadline workflow) {
        var operation = ByteString.copyFrom(hash(DOMAIN, body));
        var request = request(body, operation, deadline);
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!receipt.getGenerationSha256().equals(operation)) {
            throw invalid("Generation receipt does not bind the submitted work");
        }
        return receipt.getAppliedRevision();
    }

    public record Position(String tenant, String job, long created) {
        public Position {
            if (tenant.isBlank() || job.isBlank() || created <= 0) {
                throw invalid("Invalid generation cursor");
            }
        }

        private GenerationCursor cursor() {
            return GenerationCursor.newBuilder().setIdentity(identity(tenant, job)).setCreatedMicros(created).build();
        }

        private static Position decode(GenerationCursor cursor) {
            var id = cursor.getIdentity();
            return new Position(id.getTenant(), id.getJob(), cursor.getCreatedMicros());
        }

        private byte[] key() {
            return encode(out -> {
                out.writeLong(created);
                field(out, tenant);
                field(out, job);
            });
        }
    }

    public record Candidate(Position position, ByteString digest, long memory) {
        public Candidate {
            SourceAuthorityChecks.requireNonzeroDigest(digest.toByteArray(), "Generation digest");
            if (memory <= 0) {
                throw invalid("Invalid generation scheduler grant");
            }
        }

        public void requireMatches(Submission original) {
            if (!position.tenant().equals(original.tenant()) || !position.job().equals(original.job())
                    || position.created() != original.created() || memory != original.memory()
                    || !digest.equals(ByteString.copyFrom(hash(new byte[0], original.canonical())))) {
                throw invalid("Generation candidate and original disagree");
            }
        }
    }

    public record Schedule(List<Candidate> jobs, Optional<Position> next) {
        public Schedule {
            jobs = List.copyOf(jobs);
        }
    }

    public Schedule schedule(boolean ready, int limit, long availableMemory, Optional<Position> after,
            Instant deadline, MetaCallDeadline workflow) {
        if (limit < 1 || limit > 128 || availableMemory <= 0) {
            throw invalid("Invalid generation scheduler request");
        }
        var queue = GenerationSchedule.newBuilder().setReadyToPublish(ready).setLimit(limit)
                .setAvailableMemory(availableMemory);
        after.ifPresent(value -> queue.setAfter(value.cursor()));
        var page = read(ReadGenerationRequest.newBuilder().setSchedule(queue), deadline, workflow);
        if (page.hasOriginal() || page.hasNextPage() || page.getCandidatesCount() > limit) {
            throw invalid("Invalid generation schedule");
        }
        var jobs = new ArrayList<Candidate>();
        byte[] first = after.map(Position::key).orElseGet(() -> new byte[0]);
        byte[] last = first;
        for (var item : page.getCandidatesList()) {
            var candidate = new Candidate(Position.decode(item.getPosition()), item.getSha256(), item.getRequiredMemory());
            byte[] key = candidate.position().key();
            if (candidate.memory() > availableMemory || Arrays.compareUnsigned(last, key) >= 0) {
                throw invalid("Invalid generation queue order or grant");
            }
            jobs.add(candidate);
            last = key;
        }
        var next = page.hasNext() ? Optional.of(Position.decode(page.getNext())) : Optional.<Position>empty();
        if (next.isPresent() && (Arrays.compareUnsigned(first, next.get().key()) >= 0
                || Arrays.compareUnsigned(last, next.get().key()) > 0)) {
            throw invalid("Invalid generation schedule continuation");
        }
        return new Schedule(jobs, next);
    }

    private static GenerationIdentity identity(String tenant, String job) {
        return GenerationIdentity.newBuilder().setTenant(tenant).setJob(job).build();
    }

    /** Resolve the original immutable submission and scope a signed dispatch to this exact page. */
    public record Selection(ByteString prefix, String submissionSha256) {}

    public Selection selection(org.pangrova.protocol.v2.TaskRequest task, Instant deadline, MetaCallDeadline workflow) {
        var identity = task.getAttempt();
        if (!identity.getQueryOrJobId().startsWith("artifact:")) {
            throw new IllegalArgumentException("Expected an original generation execution");
        }
        var original = execution(identity.getQueryOrJobId().substring("artifact:".length()), deadline, workflow)
                .orElseThrow(() -> invalid("Missing original generation job"));
        return select(task, original);
    }

    static Selection select(org.pangrova.protocol.v2.TaskRequest task, Submission original) {
        var output = org.pangrova.protocol.catalog.GenerationTaskContract.output(task);
        var identity = task.getAttempt();
        if (!identity.getQueryOrJobId().equals(original.executionId())
                || !original.tenant().equals(task.getSecurity().getTenantId())
                || !original.principal().equals(task.getSecurity().getPrincipal())
                || !original.generation().equals(output.getGeneration())
                || !original.artifact().equals(output.getArtifactId())
                || !original.artifactType().equals(output.getArtifactType())) {
            throw new IllegalArgumentException("Foreign generation artifact or subject");
        }
        var pages = Work.firstStage(original);
        for (int i = 0; i < pages.size(); i++) {
            var page = pages.get(i);
            if (!page.id().equals(output.getWorkUnitId()) || identity.getStageId() != page.stage()
                    || identity.getPartitionId() != page.partition()) continue;
            int rank = i;
            return new Selection(ByteString.copyFrom(encode(out -> {
                org.pangrova.protocol.catalog.GenerationTaskContract.MARKER.writeTo(out);
                field(out, original.job());
                out.writeShort(rank);
                field(out, page.id());
            })), HexFormat.of().formatHex(hash(new byte[0], original.canonical())));
        }
        throw new IllegalArgumentException("Unknown generation page");
    }

    public Optional<Submission> execution(String digest, Instant deadline, MetaCallDeadline workflow) {
        var page = read(ReadGenerationRequest.newBuilder().setExecutionSha256(ByteString.copyFrom(digestBytes(digest))),
                deadline, workflow);
        if (page.hasNext() || page.hasNextPage() || page.getCandidatesCount() > 0) {
            throw invalid("Unexpected scheduler payload");
        }
        if (!page.hasOriginal()) {
            return Optional.empty();
        }
        var submission = Submission.decode(page.getOriginal().toByteArray());
        if (!submission.executionId().equals("artifact:" + digest)) {
            throw invalid("Foreign generation execution");
        }
        return Optional.of(submission);
    }

    public Optional<Submission> original(String tenant, String job, Instant deadline, MetaCallDeadline workflow) {
        return work(tenant, job, deadline, workflow).map(Work::original);
    }

    public Optional<Work> work(String tenant, String job, Instant deadline, MetaCallDeadline workflow) {
        var page = read(ReadGenerationRequest.newBuilder().setIdentity(identity(tenant, job)), deadline, workflow);
        return work(page,tenant, Optional.of(job),Optional.empty());
    }

    /** Discover only the immutable generation admitted by this one committed statement for this column. */
    public Optional<Work> generatedTarget(GeneratedWorkReader.Work original, String target, Instant deadline,
            MetaCallDeadline workflow) {
        var selector=org.pangrova.protocol.meta.v1.GenerationAppendTarget.newBuilder().setTenant(original.tenant())
                .setQuery(original.query()).setProposalSha256(ByteString.copyFrom(digestBytes(original.proposal()))).setTargetColumn(target);
        var page=read(ReadGenerationRequest.newBuilder().setAppendTarget(selector),deadline,workflow);
        return work(page,original.tenant(), Optional.empty(), Optional.of(GeneratedAppendAdmission.slot(original.query(),original.proposal(),target)));
    }

    private Optional<Work> work(GenerationObservation page,String tenant,Optional<String> job,Optional<String> slot) {
        if (page.hasNext() || page.getCandidatesCount() > 0 || !page.hasOriginal() && page.hasNextPage()) {
            throw invalid("Unexpected scheduler payload");
        }
        if (!page.hasOriginal()) {
            return Optional.empty();
        }
        var original = Submission.decode(page.getOriginal().toByteArray());
        if (!tenant.equals(original.tenant()) || job.filter(v->!v.equals(original.job())).isPresent()
                || slot.filter(v->!v.equals(original.idempotency())).isPresent()) {
            throw invalid("Wrong generation identity");
        }
        Optional<Publication> published = Optional.empty();
        if (page.hasPublication()) {
            var proof = page.getPublication();
            if (!proof.hasPublishedAt() || page.hasNextPage()) throw invalid("Invalid generation publication");
            published = Optional.of(new Publication(HexFormat.of().formatHex(proof.getManifestSha256().toByteArray()),
                    HexFormat.of().formatHex(proof.getReportsSha256().toByteArray()),
                    MetaWireCodec.decodeInstant(proof.getPublishedAt()), proof.getRevision()));
        }
        Optional<ReportedProgress> reported = Optional.empty();
        if (page.hasReportedProgress()) {
            var progress = page.getReportedProgress();
            if (job.isEmpty() || !progress.hasLastCompletedAt() || progress.getRevision() > page.getApplied().getIndex()) {
                throw invalid("Unbound reported progress");
            }
            reported = Optional.of(new ReportedProgress(progress.getCompletedPages(), progress.getExpectedPages(),
                    progress.getRevision(), MetaWireCodec.decodeInstant(progress.getLastCompletedAt())));
        }
        Optional<FailedPage> failed=Optional.empty();
        if (page.hasFailedPage()) {
            var f=page.getFailedPage();
            if(job.isEmpty() || !f.hasFailedAt()) throw invalid("Unbound Dataset export failure");
            failed=Optional.of(new FailedPage(f.getRank(),f.getLeaseFence(),f.getReasonSha256(),MetaWireCodec.decodeInstant(f.getFailedAt()),f.getReportedCount()));
        }
        return Optional.of(new Work(original, page.hasNextPage() ? Optional.of(page.getNextPage()) : Optional.empty(),
                published, page.hasGrant() ? Optional.of(new Grant(page.getGrant().getAuthoritySha256(),
                        java.util.Set.copyOf(page.getGrant().getCurrentDirectRolesList()))) : Optional.empty(),
                page.hasCancelledAt() ? Optional.of(MetaWireCodec.decodeInstant(page.getCancelledAt())) : Optional.empty(),
                page.hasGeneratedSourceHold() ? Optional.of(GeneratedSourceHold.decode(page.getGeneratedSourceHold(), original,
                        page.getApplied().getIndex())) : Optional.empty(), reported, failed));
    }

    private GenerationObservation read(ReadGenerationRequest.Builder builder, Instant deadline,
            MetaCallDeadline workflow) {
        var request = builder.setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            throw new IllegalStateException("Generation unavailable " + reason);
        }
        var page = response.getObservation();
        if ((page.hasGeneratedSourceHold() || page.hasCancelledAt() || page.hasGrant()) && (!(request.hasIdentity() || request.hasAppendTarget()) || !page.hasOriginal())
                || page.hasFailedPage() && (!request.hasIdentity() || !page.hasOriginal() || page.hasPublication()
                        || page.hasCancelledAt() || page.hasReportedProgress() || page.hasNextPage())
                || page.hasReportedProgress() && (!request.hasIdentity() || !page.hasOriginal() || !page.hasGrant()
                        || page.hasPublication() || page.hasCancelledAt())
                || page.hasMultipart() && !request.hasMultipart()
                || page.hasGeneratedPublication() && !request.hasGeneratedReader()
                || !page.getNativeIndexReader().isEmpty() && !request.hasNativeIndexReader()
                || !page.getNativeTextReader().isEmpty() && !request.hasNativeTextReader()
                || page.hasDatasetPublication() && !request.hasDatasetReader()
                || page.hasCompletion() && !request.hasCompletion() && !request.hasGeneratedReader()
                        && !request.hasNativeIndexReader() && !request.hasNativeTextReader() && !request.hasDatasetReader()
                || page.hasPublication() && (!(request.hasIdentity() || request.hasAppendTarget()) || !page.hasOriginal())
                || !request.equals(page.getSelection()) || !page.hasApplied() || !page.hasObservedAt()
                || !page.hasObservationExpiresAt()) {
            throw invalid("Invalid generation selection");
        }
        var observed = ReadObservationChecks.requireReadCut(route, page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, "Expired generation observation"));
        return page;
    }


    public record Access(String catalog, String schema, String table, String privilege) {}

    public record Page(String id, int stage, int partition, int ordinal, int attempts, ByteString document) {}

    private record Coordinate(int stage, int partition) {}

    public record Submission(String tenant, String principal, String job, String artifact, String generation,
            String artifactType, String executionKind, String idempotency, String dependency,
            long created, long memory, List<Access> permissions, ByteString document, ByteString dispatch,
            List<Page> pages) {
        public Submission {
            permissions = List.copyOf(permissions);
            pages = List.copyOf(pages);
            boolean export = executionKind.equals("EXPORT");
            if (export != artifactType.equals("TABULAR_EXPORT")
                    || export && (pages.isEmpty() || permissions.stream().noneMatch(a -> a.privilege().equals("SELECT"))
                            || permissions.stream().noneMatch(a -> a.privilege().equals("ALTER")))) {
                throw invalid("Generation export requires protected input, target and terminal work");
            }
            if (tenant.equals("*") || principal.equals("*") || created <= 0 || memory <= 0
                    || (!executionKind.equals("BUILD") && !executionKind.equals("EXPORT"))
                    || pages.size() > MAX_PAGES || permissions.isEmpty() || permissions.size() > MAX_ACCESS
                    || dependency.equals("0".repeat(64))) {
                throw invalid("Invalid generation submission");
            }
            var coordinates = new HashSet<Coordinate>();
            var ordinals = new HashSet<Integer>();
            var ids = new HashSet<String>();
            for (var page : pages) {
                if (page.stage() < 0 || page.partition() < 0 || page.ordinal() < 0 || page.attempts() < 1
                        || !ids.add(page.id()) || !ordinals.add(page.ordinal())
                        || !coordinates.add(new Coordinate(page.stage(), page.partition()))) {
                    throw invalid("Invalid generation page");
                }
            }
        }

        /** Task reports identify the tenant-scoped execution, not the original caller's job name. */
        public String executionId() {
            byte[] identity = encode(out -> {
                for (var value : List.of(tenant, job)) {
                    var bytes = value.getBytes(UTF_8);
                    out.writeInt(bytes.length);
                    out.write(bytes);
                }
            });
            return "artifact:" + HexFormat.of().formatHex(hash(new byte[0], identity));
        }

        public byte[] canonical() {
            byte[] data = encode(out -> {
                out.writeByte(1);
                for (String field : List.of(tenant, principal, job, artifact, generation,
                        artifactType, executionKind, idempotency)) {
                    field(out, field);
                }
                out.write(digestBytes(dependency));
                out.writeLong(created);
                out.writeLong(memory);
                out.writeShort(permissions.size());
                for (var access : permissions) {
                    for (var value : List.of(access.catalog(), access.schema(), access.table(), access.privilege())) {
                        if (value.equals("*")) {
                            throw invalid("Generation permission must be exact");
                        }
                        field(out, value);
                    }
                }
                writeDocument(out, document);
                writeDocument(out, dispatch);
                out.writeShort(pages.size());
                for (var page : pages) {
                    field(out, page.id());
                    out.writeInt(page.stage());
                    out.writeInt(page.partition());
                    out.writeInt(page.ordinal());
                    out.writeInt(page.attempts());
                    writeDocument(out, page.document());
                }
            });
            if (data.length > LIMIT) {
                throw invalid("Generation submission exceeds its bound");
            }
            return data;
        }

        public static Submission decode(byte[] bytes) {
            if (bytes.length > LIMIT) {
                throw invalid("Generation submission exceeds its bound");
            }
            try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
                if (in.readUnsignedByte() != 1) {
                    throw invalid("Unknown generation submission format");
                }
                var result = new Submission(field(in), field(in), field(in), field(in),
                        field(in), field(in), field(in), field(in), HexFormat.of().formatHex(in.readNBytes(32)),
                        in.readLong(), in.readLong(), accesses(in), readDocument(in), readDocument(in), pages(in));
                if (!Arrays.equals(bytes, result.canonical())) {
                    throw invalid("Non-canonical generation submission");
                }
                return result;
            } catch (IOException failure) {
                throw io.grpc.Status.DATA_LOSS.withDescription("Truncated generation submission")
                        .withCause(failure).asRuntimeException();
            }
        }

        private static List<Access> accesses(DataInputStream in) throws IOException {
            int count = in.readUnsignedShort();
            if (count > MAX_ACCESS) {
                throw invalid("Too many generation permissions");
            }
            var items = new ArrayList<Access>(count);
            for (int n = 0; n < count; n++) {
                items.add(new Access(field(in), field(in), field(in), field(in)));
            }
            return items;
        }

        private static List<Page> pages(DataInputStream in) throws IOException {
            int count = in.readUnsignedShort();
            if (count > MAX_PAGES) {
                throw invalid("Too many generation pages");
            }
            var items = new ArrayList<Page>(count);
            for (int n = 0; n < count; n++) {
                items.add(new Page(field(in), in.readInt(), in.readInt(), in.readInt(), in.readInt(), readDocument(in)));
            }
            return items;
        }
    }

    private static String field(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        if (size > 1024 || size > in.available()) {
            throw invalid("Malformed generation identity");
        }
        return new String(in.readNBytes(size), UTF_8);
    }

    private static void field(DataOutputStream out, String value) throws IOException {
        if (value.isBlank() || value.chars().anyMatch(Character::isISOControl)) {
            throw invalid("Blank or invalid generation identity");
        }
        text(out, value, 1024);
    }

    private static void writeDocument(DataOutputStream out, ByteString value) throws IOException {
        if (value.isEmpty() || value.size() > LIMIT - out.size() - Integer.BYTES) {
            throw invalid("Invalid generation document length");
        }
        out.writeInt(value.size());
        value.writeTo(out);
    }

    private static ByteString readDocument(DataInputStream in) throws IOException {
        int size = in.readInt();
        if (size <= 0 || size > in.available()) {
            throw invalid("Invalid generation document length");
        }
        return ByteString.copyFrom(in.readNBytes(size));
    }
}
