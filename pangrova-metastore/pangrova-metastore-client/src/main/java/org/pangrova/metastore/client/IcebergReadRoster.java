package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMemberKind;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadSnapshot;
import org.pangrova.protocol.meta.v1.IcebergInputObservation;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** Canonical signed SDK member versions. They are neither a native proof nor a Worker grant. */
final class IcebergReadRoster {
    private static final int MAX_MEMBERS = 1024;
    private static final String METADATA_DIRECTORY = "/metadata/";
    private static final byte[] DOMAIN = SourceCatalogIntentCodec.ascii("PANGROVA-SIGNED-ICEBERG-MEMBERS-V1\0");

    private IcebergReadRoster() {}

    static void validate(TransferObject metadata, List<ReadMember> members) {
        if (members.isEmpty()) return;
        var revision = metadata.revision();
        String key = revision.objectKey();
        String root = tablePrefix(metadata);
        if (members.size() > MAX_MEMBERS) throw invalid();
        int lists = 0;
        int manifests = 0;
        byte[] previous = null;
        for (ReadMember member : members) {
            var exact = member.object().revision();
            byte[] current = exact.objectKey().getBytes(StandardCharsets.UTF_8);
            if (exact.provider() != revision.provider() || !exact.scopeSha256().equals(revision.scopeSha256())
                    || key.equals(exact.objectKey()) || !exact.objectKey().startsWith(root)
                    || previous != null && Arrays.compareUnsigned(previous, current) >= 0) {
                throw invalid();
            }
            previous = current;
            if (member.kind() == ReadMemberKind.MANIFEST_LIST) lists++;
            if (member.kind() == ReadMemberKind.MANIFEST) manifests++;
        }
        if (lists != 1 || manifests == 0) throw invalid();
    }

    private static String tablePrefix(TransferObject metadata) {
        var revision = metadata.revision();
        String key = revision.objectKey();
        int directory = key.lastIndexOf(METADATA_DIRECTORY);
        if ((revision.provider() != StorageType.S3 && revision.provider() != StorageType.OSS)
                || directory <= 0) throw invalid();
        return key.substring(0, directory + 1);
    }

    static void write(DataOutputStream output, List<ReadMember> members) throws IOException {
        output.writeShort(members.size());
        for (ReadMember member : members) {
            output.writeByte(member.kind().tag);
            member.object().encodeTo(output);
        }
    }

    static List<ReadMember> read(DataInputStream input) throws IOException {
        int count = input.readUnsignedShort();
        if (count > MAX_MEMBERS) throw invalid();
        var result = new ArrayList<ReadMember>(count);
        for (int i = 0; i < count; i++) {
            result.add(new ReadMember(ReadMemberKind.fromTag(input.readUnsignedByte()), TransferObject.read(input)));
        }
        return result;
    }

    static ByteString digest(UUID uuid, ReadSnapshot snapshot) {
        if (snapshot.members().isEmpty()) throw invalid();
        byte[] body = SourceCatalogIntentCodec.encode(out -> {
            out.writeLong(uuid.getMostSignificantBits());
            out.writeLong(uuid.getLeastSignificantBits());
            out.writeLong(snapshot.headRevision());
            out.writeLong(snapshot.snapshotId());
            snapshot.metadata().encodeTo(out);
            write(out, snapshot.members());
        });
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(DOMAIN, body));
    }

    static List<ReadMember> decode(IcebergInputObservation value, UUID uuid, TransferObject metadata)
            throws IOException {
        int count = value.getMembersCount();
        if (count == 0 && !value.hasSignedRosterSha256()) return List.of();
        if (!value.hasSignedMetadataSha256() || !value.hasSignedRosterSha256()
                || count == 0 || count > MAX_MEMBERS) {
            throw invalid();
        }
        String root = value.getTableLocation();
        String prefix = root.endsWith("/") ? root : root + "/";
        int last = value.getMetadataLocation().lastIndexOf(METADATA_DIRECTORY);
        if (last != prefix.length() - 1 || !value.getMetadataLocation().startsWith(prefix)) throw invalid();
        var members = new ArrayList<ReadMember>(count);
        for (var member : value.getMembersList()) {
            var role = ReadMemberKind.fromTag(member.getRoleValue());
            var ref = TransferObject.decode(member.getCanonicalRef().toByteArray(), Long.MAX_VALUE);
            members.add(new ReadMember(role, ref));
        }
        var header = value.getSnapshot();
        var snapshot = new ReadSnapshot(header.getHeadRevision(), value.getMetadataLocation(),
                header.getSnapshotId(), metadata, members);
        if (!digest(uuid, snapshot).equals(value.getSignedRosterSha256())) throw invalid();
        return snapshot.members();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid signed Iceberg object roster");
    }
}
