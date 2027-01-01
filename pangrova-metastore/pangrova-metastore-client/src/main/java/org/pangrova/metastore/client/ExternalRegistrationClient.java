package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExternalRegistrationQuery;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One original DDL owns the complete immutable inventory. No partial inventory can be read. */
@Internal
public final class ExternalRegistrationClient {
    private static final int MAX_DATASET_URI_BYTES = 8192;
    private static final int MAX_MANIFEST_PATH_BYTES = 4096;
    private static final int MAX_BYTES = 8 * 1024 * 1024;
    private static final int PAGE = 32768;
    private static final ByteString END = ByteString.copyFrom(new byte[32]);
    private final FileRegistryAuthorityClient authority;
    private final ReadRoute route;

    ExternalRegistrationClient(FileRegistryAuthorityClient authority, ReadRoute route) {
        this.authority = authority;
        this.route = route;
    }

    /** The current session's own ACL cut, catalog revision and exact table. */
    public record Scope(String principal, long authorizationRevision, String tenant, String catalog,
            String incarnation, long revision, String schema, String table) {
        public Scope {
            if (revision <= 0 || authorizationRevision <= 0) throw invalid("Missing external authority revision");
            for (String part : new String[]{principal, tenant, catalog, incarnation, schema, table}) {
                if (part.isBlank() || part.equals("*") || !part.strip().equals(part)) {
                    throw invalid("Invalid external registration scope");
                }
            }
        }

        private byte[] target() {
            return encode(out -> {
                for (String part : new String[]{tenant, catalog, schema, table, incarnation}) text(out, part, 1024);
                out.writeLong(revision);
            });
        }
    }

    /** The selected manifest and exact immutable metadata as originally observed by the Coordinator. */
    public record Registration(UUID id, ExternalSnapshot snapshot, ByteString evidence) {
        public Registration {
            snapshot.registrationProvider();
            if (new UUID(0, 0).equals(id) || evidence.isEmpty() || evidence.size() > MAX_BYTES) {
                throw invalid("Invalid external registration or evidence length");
            }
            Objects.requireNonNull(id);
            evidence = MetaWireCodec.snapshot(evidence);
        }
    }

    private static byte[] domain(ExternalSnapshot snapshot, String kind) {
        String provider = snapshot.registrationProvider().toUpperCase(java.util.Locale.ROOT);
        return ascii("PANGROVA-EXTERNAL-" + provider + "-" + kind + "-V17\0");
    }

    /** SELECT authorizes an existing publication. REGISTER and UNREGISTER also require their DDL grant. */
    public enum Purpose { SELECT, REGISTER, UNREGISTER }

    /** Constructed once, before statement issuance. Status lookup always uses the original encoded page. */
    public static final class Intent {
        private final DdlOwner owner;
        private final Scope scope;
        private final Registration value;
        private final ByteString[] links;
        private final byte[] statement;
        private final boolean register;

        /** Bind every page to the accepted statement and the original catalog scope. */
        public Intent(DdlOwner owner, String acceptance, Scope scope, Registration value, boolean register) {
            this.scope = Objects.requireNonNull(scope);
            this.owner = Objects.requireNonNull(owner);
            this.value = Objects.requireNonNull(value);
            this.register = register;
            if (!scope.tenant().equals(value.snapshot().tenant())) throw invalid("Changed external tenant");
            this.links = links(value);
            this.statement = encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptance));
                out.writeLong(scope.authorizationRevision());
                text(out, scope.principal(), 1024);
                out.write(original(scope, value, links[0]));
                out.writeBoolean(register);
            });
        }

        public DdlOwner owner() { return owner; }
        public Scope scope() { return scope; }
        public String statementSha256() {
            return HexFormat.of().formatHex(statementDigest());
        }

        private byte[] statementDigest() {
            return hash(domain(value.snapshot(), "DDL"), statement);
        }

        private byte[] page(int index) {
            return ExternalRegistrationClient.page(value, index, links[index + 1]);
        }

        SourcePublicationIntentCodec.EncodedIntent command(int index, Instant deadline) {
            byte[] operation = hash(domain(value.snapshot(), "OP"), encode(out -> {
                out.write(statementDigest());
                if (register) out.writeShort(index);
            }));
            byte[] body = encode(out -> {
                out.write(statement);
                if (register) out.write(page(index));
            });
            return SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_EXTERNAL_VALUE,
                    ByteString.copyFrom(operation), body, deadline);
        }
    }

    static byte[] taskDigest(Scope scope, Registration value) {
        if (!value.snapshot().registrationProvider().equals("lance")) {
            throw invalid("A Lance task requires its own registration");
        }
        return org.pangrova.common.crypto.Sha256Digests.sha256().digest(original(scope, value, links(value)[0]));
    }

    private static ByteString[] links(Registration value) {
        int count = (value.evidence().size() + PAGE - 1) / PAGE;
        var links = new ByteString[count + 1];
        links[count] = END;
        var link = domain(value.snapshot(), "PAGE");
        for (int i = count - 1; i >= 0; i--) {
            links[i] = ByteString.copyFrom(hash(link, page(value, i, links[i + 1])));
        }
        return links;
    }

    private static byte[] page(Registration value, int index, ByteString next) {
        var bytes = value.evidence();
        return encodePage(value.id(), index, bytes.substring(index * PAGE,
                Math.min((index + 1) * PAGE, bytes.size())), next);
    }

    private static ByteString id(UUID id) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array());
    }

    private static byte[] original(Scope scope, Registration value, ByteString first) {
        return encode(out -> {
            out.write(scope.target());
            id(value.id()).writeTo(out);
            var snapshot = value.snapshot();
            text(out, snapshot.tenant(), 1024);
            text(out, snapshot.datasetUri(), MAX_DATASET_URI_BYTES);
            out.writeLong(snapshot.version());
            text(out, snapshot.manifestPath(), MAX_MANIFEST_PATH_BYTES);
            snapshot.manifestSha256().writeTo(out);
            snapshot.schemaSha256().writeTo(out);
            out.writeInt(value.evidence().size());
            first.writeTo(out);
        });
    }

    private static byte[] encodePage(UUID id, int index, ByteString bytes, ByteString next) {
        return encode(out -> {
            id(id).writeTo(out);
            out.writeShort(index);
            frame(out, bytes.toByteArray());
            next.writeTo(out);
        });
    }

    /** Stop on the first unknown outcome, including a lost acknowledgement without a committed original. */
    public MutationOutcome<Long> publish(Intent intent, Instant deadline, MetaCallDeadline workflow,
            Runnable requireCurrent) {
        long revision = 0;
        int count = intent.register ? intent.links.length - 1 : 1;
        for (int i = 0; i < count; i++) {
            requireCurrent.run();
            var encoded = intent.command(i, deadline);
            var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(),
                    deadline).setExternal(encoded.envelope()).build();
            var result = authority.mutate(request, workflow, receipt -> {
                if (!receipt.getExternalRegistrationSha256().equals(
                        ByteString.copyFrom(hash(domain(intent.value.snapshot(), "COMMIT"),
                                encoded.canonicalOriginalBody().toByteArray())))) {
                    throw invalid("Registration receipt differs from its original");
                }
                return new Applied<>(receipt.getAppliedRevision(), true);
            });
            if (result instanceof Refused<Long> refused) return refused;
            long applied = ((Applied<Long>) result).value();
            if (applied <= revision) throw invalid("Out-of-order registration receipt");
            revision = applied;
        }
        requireCurrent.run();
        return new Applied<>(revision, true);
    }

    /** Read only a complete authenticated chain from one immutable registration under the same ACL cut. */
    public ReadResult<Registration> read(Scope scope, Purpose purpose, Instant deadline,
            MetaCallDeadline workflow, Runnable requireCurrent) {
        return read(scope, purpose, deadline, workflow, requireCurrent, (row, revision) -> row);
    }

    /** The revision is the actual publication cut of the immutable, completely assembled inventory. */
    public record Publication(Registration registration, long revision) {}

    /** Obtain an exact read only after the authoritative whole-table GRANT has been checked. */
    public ReadResult<Publication> select(Scope scope, Instant deadline, MetaCallDeadline workflow,
            Runnable requireCurrent) {
        return read(scope, Purpose.SELECT, deadline, workflow, requireCurrent, Publication::new);
    }

    private <T> ReadResult<T> read(Scope scope, Purpose purpose, Instant deadline,
            MetaCallDeadline workflow, Runnable requireCurrent,
            java.util.function.BiFunction<Registration, Long, T> map) {
        var query = ExternalRegistrationQuery.newBuilder().setPrincipal(scope.principal()).setTenant(scope.tenant())
                .setExpectedAuthorizationRevision(scope.authorizationRevision()).setCatalog(scope.catalog())
                .setIncarnation(scope.incarnation()).setCatalogRevision(scope.revision())
                .setSchema(scope.schema()).setTable(scope.table()).setPurpose(switch (purpose) {
                    case SELECT -> ExternalRegistrationQuery.Purpose.PURPOSE_SELECT;
                    case REGISTER -> ExternalRegistrationQuery.Purpose.PURPOSE_REGISTER;
                    case UNREGISTER -> ExternalRegistrationQuery.Purpose.PURPOSE_UNREGISTER;
                });
        Assembly assembly = new Assembly(scope);
        for (int index = 0; index < MAX_BYTES / PAGE; index++) {
            requireCurrent.run();
            if (index > 0) query.setRegistrationId(id(assembly.id));
            var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                    .setExternalRegistration(query.setPage(index)).build();
            var response = authority.read(request, deadline, workflow);
            if (response.hasUnavailable()) {
                return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
            }
            if (index == 0 && response.hasMissing()) {
                authority.requireCut(response.getMissing().getCut(), deadline);
                requireCurrent.run();
                return new Missing<>();
            }
            if (!response.hasExternalRegistration()) throw invalid("Unconfirmed external registration");
            var selected = response.getExternalRegistration();
            authority.requireCut(selected.getCut(), deadline);
            assembly.append(selected, index);
            if (assembly.complete()) {
                requireCurrent.run();
                return new Found<>(map.apply(assembly.result(), assembly.revision));
            }
        }
        throw invalid("Unbounded external registration");
    }

    static final class Assembly {
        private final Scope scope;
        private ByteString original;
        private long revision;
        private UUID id;
        private ExternalSnapshot snapshot;
        private byte[] link;
        private ByteString first;
        private ByteString expected;
        private ByteBuffer bytes;

        Assembly(Scope scope) { this.scope = scope; }

        void append(org.pangrova.protocol.meta.v1.ExternalRegistrationObservation item, int index) {
            if (index == 0 && original == null) {
                original = item.getCanonicalOriginal();
                revision = item.getCommittedRevision();
                parse();
            }
            if (!item.getCanonicalOriginal().equals(original) || revision <= 0
                    || revision != item.getCommittedRevision() || revision > item.getCut().getApplied().getIndex()
                    || item.getNextPageSha256().size() != END.size() || item.getPage().isEmpty()
                    || index * PAGE != bytes.position() || item.getPage().size() != Math.min(bytes.remaining(), PAGE)
                    || !expected.equals(ByteString.copyFrom(hash(link,
                            encodePage(id, index, item.getPage(), item.getNextPageSha256()))))) {
                throw invalid("Different external registration, cut or page");
            }
            bytes.put(item.getPage().asReadOnlyByteBuffer());
            expected = item.getNextPageSha256();
            if (complete() != expected.equals(END)) throw invalid("Wrong terminal external registration page");
        }

        boolean complete() { return !bytes.hasRemaining(); }

        Registration result() {
            if (!complete()) throw invalid("Partial external registration");
            Registration result = new Registration(id, snapshot, ByteString.copyFrom(bytes.array()));
            if (!original.equals(ByteString.copyFrom(original(scope, result, first)))) {
                throw invalid("External registration changed during assembly");
            }
            return result;
        }

        private void parse() {
            byte[] target = scope.target();
            if (original.size() > 32 * 1024 || !original.startsWith(ByteString.copyFrom(target))) {
                throw invalid("External registration differs from selected scope");
            }
            ByteBuffer input = original.asReadOnlyByteBuffer().slice();
            input.position(target.length);
            try {
                id = new UUID(input.getLong(), input.getLong());
                snapshot = new ExternalSnapshot(field(input), field(input), input.getLong(), field(input),
                        ByteString.copyFrom(input, END.size()), ByteString.copyFrom(input, END.size()));
                link = domain(snapshot, "PAGE");
                int size = input.getInt();
                first = ByteString.copyFrom(input, END.size());
                if (!scope.tenant().equals(snapshot.tenant()) || size <= 0 || size > MAX_BYTES
                        || input.hasRemaining() || first.equals(END)) throw invalid("Invalid registration bounds");
                expected = first;
                bytes = ByteBuffer.allocate(size);
            } catch (java.nio.BufferUnderflowException malformed) {
                throw invalid("Truncated external registration");
            }
        }

        private static String field(ByteBuffer input) {
            int count = Short.toUnsignedInt(input.getShort());
            if (count == 0 || count > input.remaining()) throw invalid("Bad external registration field");
            ByteString value = ByteString.copyFrom(input, count);
            if (!value.isValidUtf8()) throw invalid("Non-UTF-8 external registration");
            return value.toStringUtf8();
        }
    }
}
