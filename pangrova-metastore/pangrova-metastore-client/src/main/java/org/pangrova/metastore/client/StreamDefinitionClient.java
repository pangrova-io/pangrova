package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadStreamDefinitionsRequest;
import org.pangrova.protocol.meta.v1.ReadStreamDefinitionsResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.meta.v1.StreamCommitPage;
import org.pangrova.protocol.meta.v1.StreamCommitSelection;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One SQL statement controls one stream incarnation in the selected source generation. */
@Internal
public final class StreamDefinitionClient extends SourceObjectTransfer<StreamDefinitionClient.Intent,
        SourceObjectTransfer.Action> {
    private static final int MAX_BYTES = 1024 * 1024;
    private static final int MAX_ROWS = 64;
    private static final int MAX_RECEIPTS = 6;
    private static final int MAX_IDENTIFIER = 255;
    private static final int MAX_TEXT = 1024;
    private static final int MAX_REQUEST = 16 * 1024;
    private static final int MAX_RESPONSE = 512 * 1024;
    private static final int ID_BYTES = 16;
    private static final String INVALID = "Invalid stream definition";
    private static final MethodDescriptor<ReadStreamDefinitionsRequest, ReadStreamDefinitionsResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadStreamDefinitionsMethod(),
                    ReadStreamDefinitionsResponse.parser(), MAX_RESPONSE);

    StreamDefinitionClient(Channel channel, MetaRoute route, String leaf) {
        super(channel, route, leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_SEMANTIC_DEFINITION_PROVIDER,
                SourceAuthorityEntered.Kind.STREAM);
    }

    public record Scope(String tenant, String principal, long authorizationRevision) {
        public Scope {
            if (tenant.isBlank() || principal.isBlank() || authorizationRevision <= 0) throw invalid(INVALID);
        }
    }

    public record Table(String catalog, String schema, String table) {
        public Table {
            for (String part : List.of(catalog, schema, table)) {
                if (part.isBlank() || part.equals("*") || part.contains(".")) throw invalid(INVALID);
            }
        }
    }

    public record Definition(String name, UUID checkpoint, long epoch, boolean suspended, Table table,
                             ExactObjectRevision original, String digest, Instant created, Instant updated,
                             Optional<org.pangrova.protocol.meta.v1.StreamEnrollment> enrollment,
                             Optional<org.pangrova.protocol.meta.v1.StreamCommitProgress> progress) {}

    public RealtimeEventPublicationClient eventPublications() {
        return new RealtimeEventPublicationClient(channel, route);
    }

    public RealtimeEventPostingClient eventPostings() {
        return new RealtimeEventPostingClient(channel, route);
    }

    public RealtimeEventSlotClient eventSlots() {
        return new RealtimeEventSlotClient(channel, route);
    }

    public StreamCheckpointClient checkpoints() {
        return new StreamCheckpointClient(channel, route);
    }

    public sealed interface Operation permits Draft, Control {}

    public record Draft(ExactObjectRevision.Target target, String digest, ProviderActor actor) implements Operation {
        public Draft {
            Objects.requireNonNull(actor);
            digestBytes(digest);
            if (target.sizeBytes() <= 0 || target.sizeBytes() > MAX_BYTES) throw invalid(INVALID);
        }
    }

    public enum Control implements Operation, Action {
        SUSPEND(6), RESUME(7), DROP(8);
        private final int tag;

        Control(int tag) { this.tag = tag; }
        @Override public int tag() { return tag; }
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope,
                         Table table, String name, UUID checkpoint, long epoch, Operation operation)
            implements Original {
        public Intent {
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(scope);
            Objects.requireNonNull(table);
            Objects.requireNonNull(operation);
            if (name.isBlank() || name.equals("*") || checkpoint.equals(new UUID(0, 0)) || epoch < 0
                    || (operation instanceof Control && epoch == 0)
                    || (operation instanceof Draft d && d.actor().certificate()
                            .equals(owner.coordinatorCertificate()))) {
                throw invalid(INVALID);
            }
        }

        @Override public ProviderActor provider() {
            if (operation instanceof Draft d) return d.actor();
            throw invalid("Stream control has no object transfer");
        }

        /** Bind all transfer phases to the original reserved target. */
        public String statementSha256() {
            Action action = operation instanceof Control control ? control : new Reserve();
            return HexFormat.of().formatHex(hash(ascii("PANGROVA-META-STREAM-DDL-V17\0"), body(this, action)));
        }
    }

    private static byte[] uuid(UUID value) {
        return ByteBuffer.allocate(ID_BYTES).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    private static byte[] body(Intent intent, Action action) {
        if (intent.operation() instanceof Control c ? action != c : !(action instanceof Phase)) {
            throw invalid("Mismatched stream operation");
        }
        return SourceCatalogIntentCodec.encode(out -> {
            out.writeByte(action.tag());
            SourceCatalogIntentCodec.writeOwner(out, intent.owner());
            out.write(digestBytes(intent.acceptanceSha256()));
            var scope = intent.scope();
            out.writeLong(scope.authorizationRevision());
            text(out, scope.tenant(), MAX_TEXT);
            text(out, scope.principal(), MAX_TEXT);
            text(out, scope.tenant(), MAX_TEXT);
            text(out, intent.table().catalog(), MAX_TEXT);
            text(out, intent.table().schema(), MAX_TEXT);
            text(out, intent.table().table(), MAX_TEXT);
            text(out, intent.name(), MAX_IDENTIFIER);
            out.write(uuid(intent.checkpoint()));
            out.writeLong(intent.epoch());
            if (intent.operation() instanceof Draft draft) {
                var target = new ObjectTarget(draft.target(), draft.digest());
                out.write(ImmutableRootRefCodec.encodeTarget(target, MAX_BYTES));
                out.write(digestBytes(draft.actor().certificate()));
                out.writeLong(draft.actor().enrollmentRevision());
                if (action instanceof Transferred proof) {
                    var original = new ObjectRef(proof.original(), draft.digest());
                    target.requireMatches(original, MAX_BYTES);
                    out.write(digestBytes(proof.startSha256()));
                    ImmutableRootRefCodec.writeObject(out, original);
                }
            }
        });
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Action action, Instant deadline) {
        var id = ByteString.copyFrom(hash(ascii("PANGROVA-META-STREAM-OP-V17\0"),
                SourceCatalogIntentCodec.encode(out -> {
                    text(out, intent.owner().anchor().executionId(), 128);
                    out.writeByte(action.tag());
                })));
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_STREAM_VALUE,
                id, body(intent, action), deadline);
        return SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setStream(command.envelope()).build();
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Action action,
                                          SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var row = receipt.getStream();
        var proof = ByteString.EMPTY;
        if (action instanceof Start) proof = request.getIntentSha256();
        if (action instanceof Transferred issued) proof = ByteString.copyFrom(digestBytes(issued.startSha256()));
        if (!receipt.hasStream() || row.getAction() != action.tag() || row.getEpoch() != intent.epoch()
                || !row.getCheckpoint().equals(ByteString.copyFrom(uuid(intent.checkpoint())))
                || !proof.equals(row.getStartSha256())) throw invalid(INVALID);
        return receipt;
    }

    /** Read one exact name or the complete bounded tenant selection visible to this principal. */
    List<Definition> read(Scope scope, Optional<String> name, Instant deadline, MetaCallDeadline workflow)
            throws IOException {
        return select(scope, name, Optional.empty(), Optional.empty(), deadline, workflow).rows();
    }

    private record Page(List<Definition> rows, Optional<StreamCommitPage> committed) {}

    /** Read one descending page from the exact applied checkpoint, using an exclusive ordinal to continue. */
    public StreamCommitPage readCommits(Scope scope, Definition definition, Optional<String> ending, long before,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        if (definition.progress().isEmpty() || before < 0 || before == 1 || before > 0 && ending.isPresent()) {
            throw invalid(INVALID);
        }
        var selection = StreamCommitSelection.newBuilder()
                .setCheckpoint(ByteString.copyFrom(uuid(definition.checkpoint())))
                .setEpoch(definition.epoch())
                .setProgressRevision(definition.progress().orElseThrow().getAppliedRevision());
        ending.ifPresent(selection::setThroughQuery);
        if (before > 0) selection.setBefore(before);
        var page = select(scope, Optional.of(definition.name()), Optional.of(selection.build()),
                Optional.empty(), deadline, workflow);
        if (!page.rows().equals(List.of(definition)) || page.committed().isEmpty()) {
            throw new IOException("Stream authority changed during history read");
        }
        var commits = page.committed().orElseThrow();
        if (commits.getTotal() <= 0 || commits.getRowsCount() > MAX_RECEIPTS
                || commits.getRowsCount() == 0 && ending.isEmpty()) throw invalid(INVALID);
        return commits;
    }

    public record EventOriginal(Definition definition, StreamCommitPage page) {}

    /** Resolve an execution owned by the actor in the current stream. Never enumerate stream names. */
    public Optional<EventOriginal> readEvent(Scope scope, String executionId, Instant deadline,
            MetaCallDeadline workflow) throws IOException {
        var page = select(scope, Optional.empty(), Optional.empty(), Optional.of(executionId), deadline, workflow);
        if (page.rows().isEmpty()) return Optional.empty();
        var definition = page.rows().get(0);
        var commits = page.committed().orElseThrow();
        if (definition.progress().isEmpty() || commits.getTotal() <= 0 || !commits.hasBase()
                || commits.getRowsCount() != 1 || !commits.getRows(0).hasEvent()
                || !executionId.equals(commits.getRows(0).getQueryId())) throw invalid(INVALID);
        var event = commits.getRows(0).getEvent();
        if (event.getTerminalsCount() != event.getCommittedStages() || event.getTerminalsCount() > 512
                || event.getSourceDigest().size() != 32) throw invalid(INVALID);
        ByteString previous = null;
        long rows = 0;
        for (var original : event.getTerminalsList()) {
            var template = original.getTemplateSha256();
            if (template.size() != 32 || original.getStageSha256().size() != 32
                    || original.getNativeRequestSha256().size() != 32 || original.getShardId().size() != 16
                    || original.getVersion() <= 0 || original.getWriterEpoch() <= 0
                    || original.getRows() <= 0 || original.getRows() > 10_000
                    || original.getInserted() < 0 || original.getInserted() > original.getRows()
                    || previous != null && ByteString.unsignedLexicographicalComparator().compare(
                            previous, template) >= 0) throw invalid(INVALID);
            rows += original.getRows();
            previous = template;
        }
        if (rows != event.getCommittedRows()) throw invalid(INVALID);
        return Optional.of(new EventOriginal(definition, commits));
    }

    private Page select(Scope scope, Optional<String> name, Optional<StreamCommitSelection> history,
            Optional<String> executionId, Instant deadline, MetaCallDeadline workflow) throws IOException {
        var builder = ReadStreamDefinitionsRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setTenant(scope.tenant())
                .setPrincipal(scope.principal()).setAuthorizationRevision(scope.authorizationRevision());
        name.ifPresent(builder::setName);
        history.ifPresent(builder::setCommitted);
        executionId.ifPresent(builder::setEventExecutionId);
        boolean exact = name.isPresent() || executionId.isPresent();
        boolean commits = history.isPresent() || executionId.isPresent();
        var request = builder.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_REQUEST, workflow);
        if (response.hasUnavailable()) {
            throw new IOException("Stream read unavailable: "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var page = response.getPage();
        if (!response.hasPage() || !page.getSelection().equals(request)
                || page.getRowsCount() > (exact ? 1 : MAX_ROWS)) throw invalid(INVALID);
        var observed = ReadObservationChecks.requireReadCut(route, page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, INVALID));
        var definitions = decode(name, page, observed, exact);
        workflow.requireLive();
        if (page.getRowsList().stream().anyMatch(row -> row.hasCommitted() != commits)) {
            throw invalid(INVALID);
        }
        return new Page(definitions, commits && !definitions.isEmpty()
                ? Optional.of(page.getRows(0).getCommitted()) : Optional.empty());
    }

    private static List<Definition> decode(Optional<String> name,
            org.pangrova.protocol.meta.v1.StreamDefinitionPage page, Instant observed, boolean exact)
            throws IOException {
        var rows = new ArrayList<Definition>();
        byte[] last = {};
        for (var row : page.getRowsList()) {
            byte[] key = row.getName().getBytes(StandardCharsets.UTF_8);
            if (row.getCheckpoint().size() != ID_BYTES || row.getName().isBlank() || row.getEpoch() < 0
                    || (name.isPresent() && !name.get().equals(row.getName()))
                    || Arrays.compareUnsigned(last, key) >= 0 || !row.hasCreatedAt() || !row.hasUpdatedAt()) {
                throw invalid(INVALID);
            }
            last = key;
            var id = row.getCheckpoint().asReadOnlyByteBuffer();
            var checkpoint = new UUID(id.getLong(), id.getLong());
            var original = ImmutableRootRefCodec.decodeObject(row.getOriginal().toByteArray(), MAX_BYTES);
            var created = MetaWireCodec.decodeInstant(row.getCreatedAt());
            var updated = MetaWireCodec.decodeInstant(row.getUpdatedAt());
            if (checkpoint.equals(new UUID(0, 0)) || created.isAfter(updated) || updated.isAfter(observed)) {
                throw invalid(INVALID);
            }
            var table = new Table(row.getCatalog(), row.getSchema(), row.getTable());
            rows.add(new Definition(row.getName(), checkpoint, row.getEpoch(), row.getSuspended(), table,
                    original.revision(), original.contentSha256(), created, updated,
                    StreamCheckpointClient.enrollment(exact,
                            row.hasEnrollment() ? row.getEnrollment() : null),
                    StreamCheckpointClient.progress(row, page.getApplied().getIndex())));
        }
        return List.copyOf(rows);
    }
}
