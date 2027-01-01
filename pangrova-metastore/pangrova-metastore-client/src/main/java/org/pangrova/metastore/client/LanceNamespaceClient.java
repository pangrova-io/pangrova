package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.LanceNamespaceObservation;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Namespace changes are bound to the original DDL admission and observed identity. */
@Internal
public final class LanceNamespaceClient {
    private static final int MAX_FRAME = 32 * 1024;
    private static final int MAX_COLUMNS = 48 * 1024;
    private static final int MAX_NAME = 512;
    private static final String ERROR = "Invalid Lance namespace";
    private static final byte[] STATEMENT = ascii("PANGROVA-META-LANCE-NAMESPACE-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-LANCE-NAMESPACE-OP-V17\0");
    private final Channel channel;
    private final ReadRoute route;

    LanceNamespaceClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    public record Binding(ByteString uuid, ByteString declaration, long version, ByteString headSha256) {
        public Binding {
            if (uuid.size() != 16 || uuid.equals(ByteString.copyFrom(new byte[16])) || version < 0
                    || (version == 0) != headSha256.isEmpty()) {
                throw invalid(ERROR);
            }
            SourceAuthorityChecks.copyDigest(declaration.toByteArray(), "Lance declaration");
            if (version > 0) SourceAuthorityChecks.copyDigest(headSha256.toByteArray(), "Lance publication");
        }
    }

    public record Observed(Name name, Purpose purpose, long generation, boolean live, Optional<Binding> table) {
        public Observed {
            boolean tableChange = purpose == Purpose.DROP_EMPTY_TABLE || purpose == Purpose.DROP_TABLE
                    || purpose == Purpose.RENAME_TABLE;
            if (purpose == Purpose.UNRECOGNIZED || purpose == Purpose.UNSPECIFIED || purpose == Purpose.DESCRIBE_TABLE
                    || tableChange == name.table().isEmpty()
                    || generation < 0 || live && generation == 0
                    || table.isPresent() && (!live || !tableChange)
                    || purpose == Purpose.DROP_EMPTY_TABLE && table.filter(row -> row.version() > 0).isPresent()) {
                throw invalid(ERROR);
            }
        }
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Observed original,
            Optional<TableRenameTarget> destination) {
        public Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Observed original) {
            this(owner, acceptanceSha256, original, Optional.empty());
        }

        public Intent {
            if (original.purpose() == Purpose.CREATE_TABLE
                    || (original.purpose() == Purpose.CREATE_SCHEMA) == original.live()
                    || (original.purpose() == Purpose.RENAME_TABLE) != destination.isPresent()
                    || !original.name().table().isEmpty() && original.table().isEmpty()) {
                throw invalid(ERROR);
            }
            destination.ifPresent(target -> target.requireChange(original.name().schema(), original.name().table()));
        }

        private byte[] body() {
            var name = original.name();
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, name.tenant(), MAX_NAME);
                text(out, name.principal(), 3 * MAX_NAME);
                out.writeLong(name.authorizationRevision());
                text(out, name.tenant(), MAX_NAME);
                text(out, name.catalog(), MAX_NAME);
                text(out, name.catalogIncarnation(), MAX_NAME);
                text(out, name.schema(), MAX_NAME);
                out.writeLong(name.catalogRevision());
                out.writeLong(original.generation());
                if (original.table().isEmpty()) {
                    out.writeByte(original.purpose().getNumber());
                } else {
                    var binding = original.table().orElseThrow();
                    // A later first publication must still defeat the original empty-only command.
                    var action = destination.isPresent() ? Purpose.RENAME_TABLE
                            : binding.version() == 0 ? Purpose.DROP_EMPTY_TABLE : Purpose.DROP_TABLE;
                    out.writeByte(action.getNumber());
                    text(out, name.table(), MAX_NAME);
                    out.write(binding.uuid().toByteArray());
                    out.write(binding.declaration().toByteArray());
                    if (action != Purpose.DROP_EMPTY_TABLE) out.writeLong(binding.version());
                    if (binding.version() > 0) binding.headSha256().writeTo(out);
                    if (destination.isPresent()) destination.orElseThrow().writeTo(out, MAX_NAME);
                }
            });
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(OPERATION, encode(out ->
                    text(out, owner.anchor().executionId(), 128))));
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_LANCE_NAMESPACE_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setLanceNamespace(command.envelope()).build();
        }
    }

    public Observed inspect(SourceCoordinatorActor actor, Name name, Purpose purpose, Instant deadline,
            MetaCallDeadline workflow) {
        if (purpose == Purpose.DESCRIBE_TABLE) throw invalid(ERROR);
        var row = lookup(actor, name, purpose, deadline, workflow);
        if (row.hasDescription()) throw invalid(ERROR);
        var table = row.getTable();
        return new Observed(name, purpose, row.getGeneration(), row.getLive(),
                row.hasTable() ? Optional.of(new Binding(table.getUuid(), table.getDeclarationSha256(),
                        table.getVersion(), table.getHeadSha256())) : Optional.empty());
    }

    /** This projection carries no physical declaration, object read proof or DDL precondition. */
    public ByteString describe(SourceCoordinatorActor actor, Name name, Instant deadline, MetaCallDeadline workflow) {
        if (name.table().isBlank()) throw invalid(ERROR);
        return requireDescription(lookup(actor, name, Purpose.DESCRIBE_TABLE, deadline, workflow));
    }

    static ByteString requireDescription(LanceNamespaceObservation row) {
        var columns = row.getDescription().getColumnsJson();
        if (row.getOriginal().getPurpose() != Purpose.DESCRIBE_TABLE
                || !row.getLive() || row.getGeneration() <= 0 || row.hasTable()
                || !row.hasDescription() || columns.isEmpty() || columns.size() > MAX_COLUMNS
                || !row.getDescription().getColumnsSha256().equals(
                        ByteString.copyFrom(Sha256Digests.sha256().digest(columns.toByteArray())))) {
            throw invalid(ERROR);
        }
        return columns;
    }

    private LanceNamespaceObservation lookup(SourceCoordinatorActor actor, Name name, Purpose purpose,
            Instant deadline, MetaCallDeadline workflow) {
        var selection = new LanceDeclarationClient(channel, route).request(actor, name, deadline).build();
        var call = ReadLanceNamespaceRequest.newBuilder().setSelection(selection).setPurpose(purpose).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceNamespaceMethod(),
                ReadLanceNamespaceResponse.parser(), purpose == Purpose.DESCRIBE_TABLE ? MAX_FRAME + MAX_COLUMNS : MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, call, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Lance namespace refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!response.hasObservation() || !row.getOriginal().equals(call)) throw invalid(ERROR);
        var observed = ReadObservationChecks.requireReadCut(route, row.getOriginal().getSelection().getRoute(),
                row.getApplied(), row.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(), deadline, ERROR));
        return row;
    }

    public long apply(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        var request = intent.request(route, deadline);
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!request.getOperationId().equals(receipt.getLanceNamespaceSha256())) throw invalid(ERROR);
        return receipt.getAppliedRevision();
    }
}
