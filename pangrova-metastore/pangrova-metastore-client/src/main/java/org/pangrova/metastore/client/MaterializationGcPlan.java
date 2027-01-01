package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** One retired private metadata version. The entire authority plan is echoed unchanged. */
record MaterializationGcPlan(String tenant, String catalog, String deployment, long revision, String execution,
        String root, int role, String uri, ObjectRef original, ByteString generation, ByteString bytes,
        Optional<Issuance> prior) {
    private static final byte[] OPERATION = ascii("PANGROVA-META-MATERIALIZATION-GC-OP-V17\0");
    private static final byte[] RECEIPT = ascii("PANGROVA-META-MATERIALIZATION-GC-V17\0");
    private static final byte[] ABSENCE = ascii("PANGROVA-META-MATERIALIZATION-GC-EVIDENCE-V17\0");
    private static final int ENTER = 1;
    private static final int ACK = 2;

    record Issuance(ByteString operation, long revision, ByteString receipt) {
        Issuance {
            CoordinatorMembershipIntentCodec.nonzeroDigest(operation);
            CoordinatorMembershipIntentCodec.nonzeroDigest(receipt);
            if (revision <= 0) throw invalid();
        }
    }

    static MaterializationGcPlan read(ByteString row, Instant observed) {
        try (var in = new DataInputStream(row.newInput())) {
            int status = in.readUnsignedByte();
            int length = in.readUnsignedShort();
            if ((status != 1 && status != 2) || length > 16384) throw invalid();
            var bytes = fixed(in, length);
            var prior = status == 2
                    ? Optional.of(new Issuance(fixed(in, 32), in.readLong(), fixed(in, 32)))
                    : Optional.<Issuance>empty();
            if (in.read() != -1) throw invalid();
            return decode(bytes, prior, observed);
        } catch (IOException | java.time.DateTimeException error) {
            throw invalid();
        }
    }

    private static MaterializationGcPlan decode(ByteString bytes, Optional<Issuance> prior, Instant observed)
            throws IOException {
        try (var in = new DataInputStream(bytes.newInput())) {
            if (!fixed(in, 4).equals(ByteString.copyFromUtf8("MGC1"))) throw invalid();
            String tenant = text(in);
            String catalog = text(in);
            String deployment = text(in);
            long revision = in.readLong();
            new MaterializationAuthorityClient.Name(catalog, text(in), text(in));
            identity(in); // original materialization incarnation
            var generation = identity(in);
            identity(in); // physical table
            String execution = text(in);
            String root = text(in);
            long deferralRevision = in.readLong();
            long seconds = in.readLong();
            int nanos = in.readInt();
            if (revision <= 0 || deferralRevision <= 0 || nanos < 0 || nanos >= 1_000_000_000
                    || Instant.ofEpochSecond(seconds, nanos)
                            .isAfter(observed.minus(Duration.ofDays(1)))
                    || prior.filter(issued -> issued.revision() <= deferralRevision).isPresent()
                    || in.readUnsignedShort() != 1) throw invalid();
            int role = in.readUnsignedByte();
            String uri = text(in);
            var original = ImmutableRootRefCodec.readObject(in);
            var version = original.revision();
            if (role != 1 && role != 2 || in.read() != -1 || version.provider() != StorageType.S3
                    || !uri.startsWith(root + "/metadata/") || version.sizeBytes() <= 0
                    || !version.matchesLocation(uri, version.sizeBytes())) throw invalid();
            var plan = new MaterializationGcPlan(tenant, catalog, deployment, revision, execution, root,
                    role, uri, original, generation, bytes, prior);
            if (prior.isPresent() && !plan.entryOperation().equals(prior.orElseThrow().operation())) throw invalid();
            return plan;
        }
    }

    private static ByteString fixed(DataInputStream in, int size) throws IOException {
        var value = ByteString.copyFrom(in.readNBytes(size));
        if (value.size() != size || size == 0) throw invalid();
        return value;
    }

    private static ByteString identity(DataInputStream in) throws IOException {
        var value = fixed(in, 16);
        if (value.equals(ByteString.copyFrom(new byte[16]))) throw invalid();
        return value;
    }

    private static String text(DataInputStream in) throws IOException {
        var bytes = fixed(in, in.readUnsignedShort());
        if (!bytes.isValidUtf8()) throw invalid();
        var text = bytes.toString(StandardCharsets.UTF_8);
        if (text.isBlank() || text.indexOf(0) >= 0) throw invalid();
        return text;
    }

    private byte[] digest() {
        return Sha256Digests.sha256().digest(bytes.toByteArray());
    }

    private ByteString entryOperation() {
        return ByteString.copyFrom(hash(OPERATION, encode(out -> {
            out.writeByte(ENTER);
            generation.writeTo(out);
            out.write(digest());
        })));
    }

    private ByteString confirmation(CoordinatorProcessFence holder, long epoch) {
        return ByteString.copyFrom(hash(OPERATION, encode(out -> {
            out.writeByte(ACK);
            generation.writeTo(out);
            out.write(digest());
            CoordinatorMembershipIntentCodec.fence(out, holder);
            out.writeLong(epoch);
        })));
    }

    /** Both confirmed deletion and subsequent exact-version absence settle the same original. */
    private byte[] absence() {
        return hash(ABSENCE, encode(out -> {
            out.write(digest());
            out.writeByte(role);
            out.writeByte(1);
        }));
    }

    record Command(SourceAuthorityMutationRequest request, ByteString receipt) { }

    static void requireEnrollment(CoordinatorProcessFence holder, CurrentCoordinatorEnrollment enrollment) {
        if (!holder.equals(enrollment.getMemberFence()) || !holder.getIdentity().equals(enrollment.getIdentity())
                || enrollment.getEnrollmentRevision() <= 0) throw invalid();
        CoordinatorMembershipIntentCodec.nonzeroDigest(enrollment.getCertificateSha256());
    }

    Command command(ReadRoute route, CoordinatorProcessFence holder, long epoch,
            CurrentCoordinatorEnrollment enrollment, long authorization, Optional<Issuance> issued, Instant expiry) {
        requireEnrollment(holder, enrollment);
        if (epoch <= 0 || authorization <= 0 || prior.isPresent() && !prior.equals(issued)) throw invalid();
        int action = issued.isPresent() ? ACK : ENTER;
        var operation = issued.isPresent() ? confirmation(holder, epoch) : entryOperation();
        var body = encode(out -> {
            out.writeByte(action);
            CoordinatorMembershipIntentCodec.fence(out, holder);
            out.writeLong(epoch);
            enrollment.getCertificateSha256().writeTo(out);
            out.writeLong(enrollment.getEnrollmentRevision());
            out.writeLong(authorization);
            frame(out, bytes.toByteArray());
            if (issued.isPresent()) {
                var enter = issued.orElseThrow();
                if (!enter.operation().equals(entryOperation())) throw invalid();
                enter.operation().writeTo(out);
                out.writeLong(enter.revision());
                enter.receipt().writeTo(out);
                out.write(absence());
            }
        });
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_GC_VALUE, operation, body, expiry);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), expiry)
                .setMaterializationGc(command.envelope()).build();
        return new Command(request, ByteString.copyFrom(hash(RECEIPT, body)));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid original materialization metadata retirement");
    }
}
