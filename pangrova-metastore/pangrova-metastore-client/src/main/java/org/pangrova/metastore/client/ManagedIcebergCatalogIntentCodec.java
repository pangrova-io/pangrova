package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Canonical managed Iceberg catalog action body for SourceAuthority command40.
 * Encoding only binds typed namespace/table names and the current metadata
 * location pointer; native metadata JSON, manifests, snapshots and data are
 * never part of this value.
 */
@Internal
public final class ManagedIcebergCatalogIntentCodec {
    public static final int DISCRIMINATOR = 40;
    private static final int MAX_IDENTIFIER_BYTES = 256;
    private static final int MAX_LOCATION_BYTES = 4096;
    private static final int MAX_PROPERTIES = 128;
    private static final int MAX_PROPERTY_BYTES = 1024;
    private static final int MAX_PROPERTY_TOTAL_BYTES = 16 * 1024;
    private static final int PRINTABLE_MIN = 0x20;
    private static final int PRINTABLE_MAX = 0x7e;

    private ManagedIcebergCatalogIntentCodec() {}

    public sealed interface Action permits CreateNamespace, AlterNamespace, DropNamespace,
            CreateTable, CommitTable, RenameTable, DropTable {
        int tag();
    }

    public record CreateNamespace(String namespace, Map<String, String> properties) implements Action {
        public CreateNamespace {
            identifier(namespace, "namespace");
            if (properties.size() > MAX_PROPERTIES) throw invalid("property count");
            properties = Map.copyOf(properties);
            validateProperties(properties);
        }
        @Override public int tag() { return 1; }
    }

    public record AlterNamespace(String namespace, long expectedRevision,
                                 Map<String, String> updates, List<String> removals) implements Action {
        public AlterNamespace {
            identifier(namespace, "namespace");
            if (expectedRevision <= 0) throw invalid("namespace expected revision");
            if (updates.size() > MAX_PROPERTIES) throw invalid("property count");
            if (removals.size() > MAX_PROPERTIES) throw invalid("removal count");
            updates = Map.copyOf(updates);
            removals = List.copyOf(removals);
            validateProperties(updates);
            validateRemovals(removals);
        }
        @Override public int tag() { return 2; }
    }

    public record DropNamespace(String namespace, long expectedRevision) implements Action {
        public DropNamespace {
            identifier(namespace, "namespace");
            if (expectedRevision <= 0) throw invalid("namespace expected revision");
        }
        @Override public int tag() { return 3; }
    }

    public record CreateTable(String namespace, String table, UUID tableUuid, String location,
                              String metadataLocation, int formatVersion) implements Action {
        public CreateTable {
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            checkLocation(location, "location");
            checkLocation(metadataLocation, "metadata location");
            checkFormatVersion(formatVersion);
        }
        @Override public int tag() { return 4; }
    }

    public record CommitTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                              String expectedMetadataLocation, int formatVersion,
                              String nextMetadataLocation) implements Action {
        public CommitTable {
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            if (expectedHeadRevision <= 0) throw invalid("expected head revision");
            checkLocation(expectedMetadataLocation, "expected metadata location");
            checkFormatVersion(formatVersion);
            checkLocation(nextMetadataLocation, "next metadata location");
            if (nextMetadataLocation.equals(expectedMetadataLocation)) {
                throw invalid("new metadata location must differ from current location");
            }
        }
        @Override public int tag() { return 5; }
    }

    public record RenameTable(String namespace, String table, long expectedHeadRevision,
                              String expectedMetadataLocation, String newNamespace,
                              String newTable) implements Action {
        public RenameTable {
            identifier(namespace, "namespace");
            identifier(table, "table");
            if (expectedHeadRevision <= 0) throw invalid("expected head revision");
            checkLocation(expectedMetadataLocation, "expected metadata location");
            identifier(newNamespace, "new namespace");
            identifier(newTable, "new table");
            if (namespace.equals(newNamespace) && table.equals(newTable)) {
                throw invalid("rename target equals current name");
            }
        }
        @Override public int tag() { return 6; }
    }

    public record DropTable(String namespace, String table, long expectedHeadRevision,
                            String expectedMetadataLocation) implements Action {
        public DropTable {
            identifier(namespace, "namespace");
            identifier(table, "table");
            if (expectedHeadRevision <= 0) throw invalid("expected head revision");
            checkLocation(expectedMetadataLocation, "expected metadata location");
        }
        @Override public int tag() { return 7; }
    }

    public record Intent(String coordinatorCertificate, String tenant, String principal,
                         String catalog, String catalogIncarnation, long catalogRevision,
                         Action action) {
        public Intent {
            SourceCatalogIntentCodec.digestBytes(coordinatorCertificate);
            identifier(tenant, "tenant");
            identifier(principal, "principal");
            identifier(catalog, "catalog");
            identifier(catalogIncarnation, "catalog incarnation");
            if (catalogRevision <= 0) throw invalid("catalog revision");
            Objects.requireNonNull(action, "action");
        }
    }

    public static EncodedIntent original(Intent intent, ByteString operation, Instant deadline) {
        byte[] body = SourceCatalogIntentCodec.encode(out -> write(out, intent));
        return SourcePublicationIntentCodec.command(DISCRIMINATOR, operation, body, deadline);
    }

    private static void write(DataOutputStream out, Intent intent) throws IOException {
        out.write(SourceCatalogIntentCodec.digestBytes(intent.coordinatorCertificate()));
        bounded(out, intent.tenant(), MAX_IDENTIFIER_BYTES);
        bounded(out, intent.principal(), MAX_IDENTIFIER_BYTES);
        bounded(out, intent.catalog(), MAX_IDENTIFIER_BYTES);
        bounded(out, intent.catalogIncarnation(), MAX_IDENTIFIER_BYTES);
        out.writeLong(intent.catalogRevision());
        writeAction(out, intent.action());
    }

    private static void writeAction(DataOutputStream out, Action action) throws IOException {
        out.writeByte(action.tag());
        if (action instanceof CreateNamespace a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            writeProperties(out, a.properties());
        } else if (action instanceof AlterNamespace a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            out.writeLong(a.expectedRevision());
            writeProperties(out, a.updates());
            List<String> removals = sortedRemovals(a.removals());
            if (removals.size() > MAX_PROPERTIES) throw invalid("removal count");
            out.writeShort(removals.size());
            for (String removal : removals) {
                bounded(out, removal, MAX_IDENTIFIER_BYTES);
            }
        } else if (action instanceof DropNamespace a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            out.writeLong(a.expectedRevision());
        } else if (action instanceof CreateTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            uuid(out, a.tableUuid());
            writeLocation(out, a.location());
            writeLocation(out, a.metadataLocation());
            out.writeByte(a.formatVersion());
        } else if (action instanceof CommitTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            uuid(out, a.tableUuid());
            out.writeLong(a.expectedHeadRevision());
            writeLocation(out, a.expectedMetadataLocation());
            out.writeByte(a.formatVersion());
            writeLocation(out, a.nextMetadataLocation());
        } else if (action instanceof RenameTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            out.writeLong(a.expectedHeadRevision());
            writeLocation(out, a.expectedMetadataLocation());
            bounded(out, a.newNamespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.newTable(), MAX_IDENTIFIER_BYTES);
        } else if (action instanceof DropTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            out.writeLong(a.expectedHeadRevision());
            writeLocation(out, a.expectedMetadataLocation());
        } else {
            throw invalid("action");
        }
    }

    private static void uuid(DataOutputStream out, UUID value) throws IOException {
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static void writeProperties(DataOutputStream out, Map<String, String> properties) throws IOException {
        List<Map.Entry<String, String>> entries = new ArrayList<>(properties.entrySet());
        entries.sort((left, right) -> Arrays.compareUnsigned(
                left.getKey().getBytes(StandardCharsets.UTF_8),
                right.getKey().getBytes(StandardCharsets.UTF_8)));
        if (entries.size() > MAX_PROPERTIES) throw invalid("property count");
        int total = 0;
        for (Map.Entry<String, String> entry : entries) {
            byte[] key = boundedBytes(entry.getKey(), MAX_PROPERTY_BYTES, "property key");
            byte[] value = boundedBytes(entry.getValue(), MAX_PROPERTY_BYTES, "property value");
            total = Math.addExact(total, Math.addExact(key.length, value.length));
        }
        if (total > MAX_PROPERTY_TOTAL_BYTES) throw invalid("property total bytes");
        out.writeShort(entries.size());
        for (Map.Entry<String, String> entry : entries) {
            bounded(out, entry.getKey(), MAX_PROPERTY_BYTES);
            bounded(out, entry.getValue(), MAX_PROPERTY_BYTES);
        }
    }

    private static void writeLocation(DataOutputStream out, String value) throws IOException {
        byte[] bytes = locationBytes(value);
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    private static void bounded(DataOutputStream out, String value, int max) throws IOException {
        byte[] bytes = boundedBytes(value, max, "text");
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    private static byte[] boundedBytes(String value, int max, String name) {
        if (value == null || value.isEmpty() || value.isBlank()) throw invalid(name);
        if (value.length() > max || value.indexOf('\0') >= 0
                || value.chars().anyMatch(c -> c < PRINTABLE_MIN || c > PRINTABLE_MAX)) {
            throw invalid(name);
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > max) throw invalid(name);
        return bytes;
    }

    private static byte[] locationBytes(String value) {
        if (value == null || value.isEmpty() || value.isBlank() || value.length() > MAX_LOCATION_BYTES
                || value.indexOf('\0') >= 0
                || value.chars().anyMatch(c -> c < PRINTABLE_MIN || c > PRINTABLE_MAX)) {
            throw invalid("location");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > MAX_LOCATION_BYTES) throw invalid("location");
        return bytes;
    }

    private static void identifier(String value, String name) {
        boundedBytes(value, MAX_IDENTIFIER_BYTES, name);
        if (value.contains("*")) throw invalid(name + " wildcard is not allowed");
    }

    private static void checkLocation(String value, String name) {
        locationBytes(value);
    }

    private static void checkFormatVersion(int value) {
        if (value < 1 || value > 3) throw invalid("format version");
    }

    private static void nonZero(UUID value) {
        if (value == null || (value.getMostSignificantBits() == 0 && value.getLeastSignificantBits() == 0)) {
            throw invalid("table UUID");
        }
    }

    private static void validateProperties(Map<String, String> properties) {
        if (properties.size() > MAX_PROPERTIES) throw invalid("property count");
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            boundedBytes(entry.getKey(), MAX_PROPERTY_BYTES, "property key");
            boundedBytes(entry.getValue(), MAX_PROPERTY_BYTES, "property value");
        }
    }

    private static void validateRemovals(List<String> removals) {
        if (removals.size() > MAX_PROPERTIES) throw invalid("removal count");
        for (String removal : removals) {
            boundedBytes(removal, MAX_IDENTIFIER_BYTES, "removal");
        }
    }

    private static List<String> sortedRemovals(List<String> removals) {
        List<String> sorted = new ArrayList<>(removals);
        sorted.sort((left, right) -> Arrays.compareUnsigned(
                left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8)));
        for (int i = 1; i < sorted.size(); i++) {
            if (sorted.get(i - 1).equals(sorted.get(i))) throw invalid("duplicate removal");
        }
        return sorted;
    }

    static boolean validReceiptRevisions(long namespaceRevision, long headRevision) {
        // Namespace-only actions carry a zero head. Table actions match a positive head below.
        return namespaceRevision > 0 && headRevision >= 0;
    }

    static boolean matches(Action action, int actualTag, String catalog, String expectedCatalog,
                           String namespace, String table, String tableUuid, long namespaceRevision,
                           long headRevision, String metadataLocation) {
        if (actualTag != action.tag() || !catalog.equals(expectedCatalog)
                || !validReceiptRevisions(namespaceRevision, headRevision)) return false;
        if (action instanceof CreateNamespace a) {
            return actualTag == 1 && namespace.equals(a.namespace())
                    && table.isEmpty() && zeroUuid(tableUuid) && namespaceRevision == 1
                    && headRevision == 0 && metadataLocation.isEmpty();
        }
        if (action instanceof AlterNamespace a) {
            return actualTag == 2 && namespace.equals(a.namespace())
                    && table.isEmpty() && zeroUuid(tableUuid)
                    && SourceAuthorityChecks.nextRevision(a.expectedRevision(), namespaceRevision)
                    && headRevision == 0 && metadataLocation.isEmpty();
        }
        if (action instanceof DropNamespace a) {
            return actualTag == 3 && namespace.equals(a.namespace())
                    && table.isEmpty() && zeroUuid(tableUuid)
                    && namespaceRevision == a.expectedRevision()
                    && headRevision == 0 && metadataLocation.isEmpty();
        }
        if (action instanceof CreateTable a) {
            return actualTag == 4 && namespace.equals(a.namespace())
                    && table.equals(a.table()) && tableUuid.equals(uuidHex(a.tableUuid()))
                    && headRevision == 1
                    && metadataLocation.equals(a.metadataLocation());
        }
        if (action instanceof CommitTable a) {
            return actualTag == 5 && namespace.equals(a.namespace())
                    && table.equals(a.table()) && tableUuid.equals(uuidHex(a.tableUuid()))
                    && SourceAuthorityChecks.nextRevision(a.expectedHeadRevision(), headRevision)
                    && metadataLocation.equals(a.nextMetadataLocation());
        }
        if (action instanceof RenameTable a) {
            return actualTag == 6 && namespace.equals(a.namespace())
                    && table.equals(a.table()) && !zeroUuid(tableUuid)
                    && SourceAuthorityChecks.nextRevision(a.expectedHeadRevision(), headRevision)
                    && metadataLocation.equals(a.expectedMetadataLocation());
        }
        if (action instanceof DropTable a) {
            return actualTag == 7 && namespace.equals(a.namespace())
                    && table.equals(a.table()) && !zeroUuid(tableUuid)
                    && headRevision == a.expectedHeadRevision()
                    && metadataLocation.isEmpty();
        }
        return false;
    }

    private static boolean zeroUuid(String value) {
        return value.isEmpty() || "00000000-0000-0000-0000-000000000000".equals(value);
    }

    static String uuidHex(UUID value) {
        return value.toString();
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException("Invalid managed Iceberg catalog intent: " + message);
    }
}
