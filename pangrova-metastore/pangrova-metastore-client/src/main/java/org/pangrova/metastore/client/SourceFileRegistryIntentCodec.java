package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Original FILE/Stage, storage profile and external snapshot declaration intents. It carries no provider
 * credentials, file bytes, observed server time or accepted transport actor.
 */
@Internal
public final class SourceFileRegistryIntentCodec {
    private static final int MAX_NAME_CHARS = 255;
    private static final int MAX_NAME_BYTES = 1020;
    private static final int MAX_OWNER_CHARS = 255;
    private static final int MAX_LOCATION_BYTES = 2048;
    private static final int MAX_COMMENT_BYTES = 8192;
    private static final int MAX_PROFILE_TEXT = 1024;
    private static final int MAX_PROFILE_ENDPOINT = 2048;
    private static final int MAX_PROFILE_REGION = 255;
    private static final int MAX_OPTIONS = 64;
    private static final int MAX_OPTION_KEY = 256;
    private static final int MAX_OPTION_VALUE = 2048;
    private static final int MAX_DATASET_URI_BYTES = 8192;
    private static final int MAX_MANIFEST_PATH_BYTES = 4096;
    private static final int MAX_PRODUCER_BYTES = 1024;
    private static final int SHA256_BYTES = 32;
    private static final int MAX_BODY = 512 * 1024;

    private SourceFileRegistryIntentCodec() {}

    public enum SpaceType {
        VOLUME(1), STAGE(2);

        private final int tag;

        SpaceType(int tag) { this.tag = tag; }

        public int tag() { return tag; }
    }

    public sealed interface FileSpaceMutation permits SetStorageProfile, SetLocation,
            SetDirectoryEnabled, SetComment, SetOwner {
        int tag();
    }

    public record SetStorageProfile(String storageProfile) implements FileSpaceMutation {
        public SetStorageProfile { named(storageProfile, MAX_NAME_CHARS); }
        @Override public int tag() { return 1; }
    }

    public record SetLocation(String location) implements FileSpaceMutation {
        public SetLocation { text(location, MAX_LOCATION_BYTES, false); }
        @Override public int tag() { return 2; }
    }

    public record SetDirectoryEnabled(boolean enabled) implements FileSpaceMutation {
        @Override public int tag() { return 3; }
    }

    public record SetComment(String comment) implements FileSpaceMutation {
        public SetComment { text(comment == null ? "" : comment, MAX_COMMENT_BYTES, true); }
        @Override public int tag() { return 4; }
    }

    public record SetOwner(String owner) implements FileSpaceMutation {
        public SetOwner { named(owner, MAX_OWNER_CHARS); }
        @Override public int tag() { return 5; }
    }

    public sealed interface FileSpaceAction permits Create, Alter, Rename, Drop {
        int tag();
    }

    public record Create(SpaceType spaceType, String catalog, String schema, String name,
            boolean external, String storageProfile, String location, boolean directoryEnabled,
            String comment, String owner, boolean ifNotExists) implements FileSpaceAction {
        public Create {
            Objects.requireNonNull(spaceType);
            named(catalog, MAX_NAME_CHARS);
            named(schema, MAX_NAME_CHARS);
            named(name, MAX_NAME_CHARS);
            if (storageProfile == null) storageProfile = "";
            if (location == null) location = "";
            if (comment == null) comment = "";
            text(storageProfile, MAX_NAME_BYTES, true);
            text(location, MAX_LOCATION_BYTES, true);
            text(comment, MAX_COMMENT_BYTES, true);
            named(owner, MAX_OWNER_CHARS);
            if (external && (location.isEmpty() || storageProfile.isBlank())
                    || !external && !location.isEmpty()) throw invalid();
        }
        @Override public int tag() { return 1; }
    }

    public record Alter(SpaceType spaceType, String catalog, String schema, String name,
            FileSpaceMutation mutation) implements FileSpaceAction {
        public Alter {
            Objects.requireNonNull(spaceType);
            Objects.requireNonNull(mutation);
            named(catalog, MAX_NAME_CHARS);
            named(schema, MAX_NAME_CHARS);
            named(name, MAX_NAME_CHARS);
        }
        @Override public int tag() { return 2; }
    }

    public record Rename(SpaceType spaceType, String catalog, String schema, String name,
            String newName) implements FileSpaceAction {
        public Rename {
            Objects.requireNonNull(spaceType);
            named(catalog, MAX_NAME_CHARS);
            named(schema, MAX_NAME_CHARS);
            named(name, MAX_NAME_CHARS);
            named(newName, MAX_NAME_CHARS);
        }
        @Override public int tag() { return 3; }
    }

    public record Drop(SpaceType spaceType, String catalog, String schema, String name,
            boolean ifExists) implements FileSpaceAction {
        public Drop {
            Objects.requireNonNull(spaceType);
            named(catalog, MAX_NAME_CHARS);
            named(schema, MAX_NAME_CHARS);
            named(name, MAX_NAME_CHARS);
        }
        @Override public int tag() { return 4; }
    }

    /** Immutable storage-profile definition; options are ordered by canonical UTF-8 key bytes. */
    public record StorageProfile(String name, StorageType type, String bucket, String prefix,
            String endpoint, String region, Map<String, String> options) {
        public StorageProfile {
            named(name, MAX_NAME_CHARS);
            Objects.requireNonNull(type);
            bucket = bucket == null ? "" : bucket;
            prefix = prefix == null ? "" : prefix;
            endpoint = endpoint == null ? "" : endpoint;
            region = region == null ? "" : region;
            text(bucket, MAX_PROFILE_TEXT, true);
            text(prefix, MAX_PROFILE_TEXT, true);
            text(endpoint, MAX_PROFILE_ENDPOINT, true);
            text(region, MAX_PROFILE_REGION, true);
            options = options == null ? Map.of() : Map.copyOf(options);
            if (options.size() > MAX_OPTIONS) throw invalid();
            for (var entry : options.entrySet()) {
                text(entry.getKey(), MAX_OPTION_KEY, false);
                text(entry.getValue(), MAX_OPTION_VALUE, true);
            }
        }
    }

    public sealed interface StorageProfileAction permits CreateIfAbsent, Unregister {
        int tag();
    }

    public record CreateIfAbsent(StorageProfile profile) implements StorageProfileAction {
        public CreateIfAbsent { Objects.requireNonNull(profile); }
        @Override public int tag() { return 1; }
    }

    public record Unregister(String name) implements StorageProfileAction {
        public Unregister { named(name, MAX_NAME_CHARS); }
        @Override public int tag() { return 2; }
    }

    /** Encode one original FILE/Stage action with the caller's stable operation identity. */
    public static EncodedIntent fileSpace(SourceCoordinatorActor actor, FileSpaceAction action,
            ByteString operation, Instant deadline) {
        Objects.requireNonNull(actor);
        Objects.requireNonNull(action);
        byte[] body = encode(out -> {
            actor.write(out);
            out.writeByte(action.tag());
            writeFileSpace(action, out);
        });
        return SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_FILE_SPACE_VALUE, operation, body, deadline);
    }

    /** Encode one original storage-profile action with the caller's stable operation identity. */
    public static EncodedIntent storageProfile(SourceCoordinatorActor actor, StorageProfileAction action,
            ByteString operation, Instant deadline) {
        Objects.requireNonNull(actor);
        Objects.requireNonNull(action);
        byte[] body = encode(out -> {
            actor.write(out);
            out.writeByte(action.tag());
            if (action instanceof CreateIfAbsent create) {
                writeProfile(create.profile(), out);
            } else {
                writeText(out, ((Unregister) action).name(), MAX_NAME_BYTES, false);
            }
        });
        return SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_STORAGE_PROFILE_VALUE, operation, body, deadline);
    }

    /** Immutable producer content, independent of the authority registration clock. */
    public record ExternalSnapshot(String tenant, String datasetUri, long version, String manifestPath,
            ByteString manifestSha256, ByteString schemaSha256) {
        private static final int MAX_OBJECT_KEY_BYTES = 1024;
        private static final int MAX_HOST_CHARS = 253;
        private static final int LANCE_INVERTED_WIDTH = 20;
        private static final ByteString ZERO = ByteString.copyFrom(new byte[SHA256_BYTES]);

        public ExternalSnapshot {
            text(tenant, MAX_PRODUCER_BYTES, false);
            text(datasetUri, MAX_DATASET_URI_BYTES, false);
            text(manifestPath, MAX_MANIFEST_PATH_BYTES, false);
            if (version <= 0 || !tenant.strip().equals(tenant) || !datasetUri.strip().equals(datasetUri)
                    || !manifestPath.strip().equals(manifestPath)
                    || manifestSha256.size() != SHA256_BYTES || schemaSha256.size() != SHA256_BYTES) throw invalid();
        }

        /** Resolve only an exact SDK registration. A producer declaration by itself grants no access. */
        public String registrationProvider() {
            if ((!datasetUri.startsWith("s3://") && !datasetUri.startsWith("oss://")) || datasetUri.endsWith("/")
                    || manifestSha256.equals(ZERO) || schemaSha256.equals(ZERO)) throw invalid();
            String reverse = Long.toUnsignedString(~version);
            String inverse = "0".repeat(LANCE_INVERTED_WIDTH - reverse.length()) + reverse;
            if (manifestPath.equals("_versions/" + version + ".manifest")
                    || manifestPath.equals("_versions/" + inverse + ".manifest")) {
                return "lance";
            }
            requireNativeMetadataObject();
            if (manifestPath.equals("snapshot/snapshot-" + version)) return "paimon";
            String prefix = "metadata/";
            String suffix = ".metadata.json";
            if (manifestPath.startsWith(prefix) && manifestPath.endsWith(suffix)
                    && manifestPath.length() > prefix.length() + suffix.length()
                    && manifestPath.indexOf('/', prefix.length()) < 0) return "iceberg";
            throw invalid();
        }

        private void requireNativeMetadataObject() {
            String scheme = datasetUri.startsWith("s3://") ? "s3" : "oss";
            var root = StorageObjectScope.canonical(scheme, datasetUri);
            if (root.getPath().length() <= 1 || root.getHost().length() > MAX_HOST_CHARS
                    || Arrays.asList(root.getPath().split("/")).contains("..")) {
                throw invalid();
            }
            StorageObjectScope.object(scheme, datasetUri, datasetUri + "/" + manifestPath);
            text(root.getPath().substring(1) + "/" + manifestPath, MAX_OBJECT_KEY_BYTES, false);
        }
    }

    /** Encode the authenticated producer and declared content, never a client-supplied receipt timestamp. */
    public static EncodedIntent declareSnapshot(SourceCoordinatorActor actor, String principal,
            ExternalSnapshot snapshot, ByteString operation, Instant deadline) {
        text(principal, MAX_PRODUCER_BYTES, false);
        byte[] body = encode(out -> {
            actor.write(out);
            writeText(out, principal, MAX_PRODUCER_BYTES, false);
            writeText(out, snapshot.tenant(), MAX_PRODUCER_BYTES, false);
            writeText(out, snapshot.datasetUri(), MAX_DATASET_URI_BYTES, false);
            out.writeLong(snapshot.version());
            writeText(out, snapshot.manifestPath(), MAX_MANIFEST_PATH_BYTES, false);
            snapshot.manifestSha256().writeTo(out);
            snapshot.schemaSha256().writeTo(out);
        });
        return SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_DECLARE_SNAPSHOT_VALUE, operation, body, deadline);
    }

    /** Stable UUID bytes for one new original request; tests may supply an exact replay value. */
    public static ByteString newOperationId() {
        UUID uuid = UUID.randomUUID();
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array());
    }

    private static void writeFileSpace(FileSpaceAction action, DataOutputStream out) throws IOException {
        if (action instanceof Create create) {
            out.writeByte(create.spaceType().tag());
            writeText(out, create.catalog(), MAX_NAME_BYTES, false);
            writeText(out, create.schema(), MAX_NAME_BYTES, false);
            writeText(out, create.name(), MAX_NAME_BYTES, false);
            out.writeByte(create.external() ? 1 : 0);
            writeText(out, create.storageProfile(), MAX_NAME_BYTES, true);
            writeText(out, create.location(), MAX_LOCATION_BYTES, true);
            out.writeByte(create.directoryEnabled() ? 1 : 0);
            writeText(out, create.comment(), MAX_COMMENT_BYTES, true);
            writeText(out, create.owner(), MAX_NAME_BYTES, false);
            out.writeByte(create.ifNotExists() ? 1 : 0);
        } else if (action instanceof Alter alter) {
            out.writeByte(alter.spaceType().tag());
            writeText(out, alter.catalog(), MAX_NAME_BYTES, false);
            writeText(out, alter.schema(), MAX_NAME_BYTES, false);
            writeText(out, alter.name(), MAX_NAME_BYTES, false);
            FileSpaceMutation mutation = alter.mutation();
            out.writeByte(mutation.tag());
            if (mutation instanceof SetStorageProfile profile) {
                writeText(out, profile.storageProfile(), MAX_NAME_BYTES, false);
            } else if (mutation instanceof SetLocation location) {
                writeText(out, location.location(), MAX_LOCATION_BYTES, false);
            } else if (mutation instanceof SetDirectoryEnabled enabled) {
                out.writeByte(enabled.enabled() ? 1 : 0);
            } else if (mutation instanceof SetComment comment) {
                writeText(out, comment.comment(), MAX_COMMENT_BYTES, true);
            } else {
                writeText(out, ((SetOwner) mutation).owner(), MAX_NAME_BYTES, false);
            }
        } else if (action instanceof Rename rename) {
            out.writeByte(rename.spaceType().tag());
            writeText(out, rename.catalog(), MAX_NAME_BYTES, false);
            writeText(out, rename.schema(), MAX_NAME_BYTES, false);
            writeText(out, rename.name(), MAX_NAME_BYTES, false);
            writeText(out, rename.newName(), MAX_NAME_BYTES, false);
        } else {
            Drop drop = (Drop) action;
            out.writeByte(drop.spaceType().tag());
            writeText(out, drop.catalog(), MAX_NAME_BYTES, false);
            writeText(out, drop.schema(), MAX_NAME_BYTES, false);
            writeText(out, drop.name(), MAX_NAME_BYTES, false);
            out.writeByte(drop.ifExists() ? 1 : 0);
        }
    }

    private static void writeProfile(StorageProfile profile, DataOutputStream out) throws IOException {
        writeText(out, profile.name(), MAX_NAME_BYTES, false);
        out.writeByte(storageTypeTag(profile.type()));
        writeText(out, profile.bucket(), MAX_PROFILE_TEXT, true);
        writeText(out, profile.prefix(), MAX_PROFILE_TEXT, true);
        writeText(out, profile.endpoint(), MAX_PROFILE_ENDPOINT, true);
        writeText(out, profile.region(), MAX_PROFILE_REGION, true);
        List<Map.Entry<String, String>> entries = new ArrayList<>(profile.options().entrySet());
        entries.sort((left, right) -> Arrays.compareUnsigned(
                left.getKey().getBytes(StandardCharsets.UTF_8),
                right.getKey().getBytes(StandardCharsets.UTF_8)));
        out.writeShort(entries.size());
        for (var entry : entries) {
            writeText(out, entry.getKey(), MAX_OPTION_KEY, false);
            writeText(out, entry.getValue(), MAX_OPTION_VALUE, true);
        }
    }

    static int storageTypeTag(StorageType type) {
        return switch (type) {
            case LOCAL -> 1;
            case S3 -> 2;
            case OSS -> 3;
            case GCS -> 4;
            case ADLS -> 5;
        };
    }

    static StorageType storageType(int tag) {
        return switch (tag) {
            case 1 -> StorageType.LOCAL;
            case 2 -> StorageType.S3;
            case 3 -> StorageType.OSS;
            case 4 -> StorageType.GCS;
            case 5 -> StorageType.ADLS;
            default -> throw invalid();
        };
    }

    private static void writeText(DataOutputStream out, String value, int maxBytes, boolean allowEmpty)
            throws IOException {
        byte[] bytes = utf8(value, maxBytes);
        if (allowEmpty ? bytes.length > maxBytes : bytes.length == 0) throw invalid();
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    private static void named(String value, int maxChars) {
        if (value == null || value.isEmpty()
                || value.codePointCount(0, value.length()) > maxChars
                || value.chars().anyMatch(c -> c == 0 || Character.isISOControl(c))
                || value.chars().allMatch(Character::isWhitespace)) throw invalid();
    }

    private static void text(String value, int maxBytes, boolean allowEmpty) {
        try {
            utf8(value, maxBytes);
        } catch (CharacterCodingException failure) {
            throw invalid();
        }
        if (!allowEmpty && value.isEmpty()) throw invalid();
        if (value.indexOf('\0') >= 0) throw invalid();
    }

    private static byte[] utf8(String value, int maxBytes) throws CharacterCodingException {
        if (value == null) throw invalid();
        var encoded = StandardCharsets.UTF_8.newEncoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .encode(CharBuffer.wrap(value));
        if (encoded.remaining() > maxBytes) throw invalid();
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        return bytes;
    }

    private static byte[] encode(Writer writer) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            writer.write(out);
            if (bytes.size() > MAX_BODY) throw invalid();
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw invalid();
        }
    }

    @FunctionalInterface
    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical FILE/Stage registry intent");
    }
}
