package org.pangrova.file.api.importing;

import org.pangrova.common.enums.StagePublicationMode;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Canonical trusted row emission; input is the sealed manifest and its joined exact copy receipts. */
public final class StageImportRows {
    private static final DateTimeFormatter CREATED_AT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS")
            .withZone(ZoneOffset.UTC);
    private static final int MAX_SQL_BYTES = 8 * 1024 * 1024;

    private StageImportRows() {}

    /** Exact child table names and one admitted managed FILE column. */
    public record Target(String catalog, String schema, String table, String fileColumn) {
        public Target {
            for (String value : List.of(catalog, schema, table, fileColumn)) {
                if (value.isBlank() || value.length() > 256 || value.chars().anyMatch(Character::isISOControl)) {
                    throw new IllegalArgumentException("Invalid Stage target identifier");
                }
            }
        }
    }

    /** Canonical named FILE struct values in the immutable source sequence; no provider route is exposed. */
    public record FileRow(String sourceSha256, String uri, String mimeType, long sizeBytes,
                          String checksum, Instant createdAt) {
        private static FileRow from(StageImportManifest.CopyReceipt receipt, String uri, Instant createdAt) {
            return new FileRow(receipt.sourceSha256(), uri, receipt.mimeType(), receipt.object().size(),
                    receipt.object().checksum(), createdAt.truncatedTo(ChronoUnit.MICROS));
        }

        @Override public String toString() {
            return "FileRow[size=" + sizeBytes + ", identity=REDACTED]";
        }
    }

    /** Immutable deterministic execution, row values and byte identities. The plan is not a write permit. */
    public record Plan(String childExecutionId, String sql, String rowManifestSha256, String sqlSha256,
                       List<FileRow> rows) {
        public Plan {
            rows = List.copyOf(rows);
        }

        @Override public List<FileRow> rows() { return List.copyOf(rows); }

        public int expectedRows() { return rows.size(); }

        @Override public String toString() {
            return "StageImportRows.Plan[expectedRows=" + rows.size() + ", identity=REDACTED]";
        }
    }

    /** Minimal bounded nonsecret row identity frozen in the existing durable child intent. */
    public record ExactLocator(String sourceSha256, String uri) {
        public ExactLocator {
            if (!Sha256Digests.isSha256Hex(sourceSha256) || uri == null || uri.length() > 512) {
                throw new IllegalArgumentException("Invalid exact FILE row locator");
            }
        }
        @Override public String toString() { return "ExactLocator[redacted]"; }
    }

    /** One active mint generation and the original manifest-ordered locator sequence. */
    public record FrozenExactRows(UUID keyGeneration, List<ExactLocator> locators) {
        public FrozenExactRows {
            Objects.requireNonNull(keyGeneration);
            locators = List.copyOf(locators);
            if (locators.isEmpty() || locators.size() > StageImportManifest.MAX_SOURCES) {
                throw new IllegalArgumentException("Exact FILE intent requires bounded locators");
            }
        }
        @Override public List<ExactLocator> locators() { return List.copyOf(locators); }
        @Override public String toString() { return "FrozenExactRows[count=" + locators.size() + "]"; }
    }

    /** Stable child identity is never regenerated on restart. */
    public static String childExecutionId(UUID importId) {
        return UUID.nameUUIDFromBytes(("stage-import-write:" + importId).getBytes(StandardCharsets.UTF_8)).toString();
    }

    /** Principal-scoped durable query acceptance key; never regenerated on retry. */
    public static String idempotencyKeyDigest(UUID importId) {
        return Sha256Digests.sha256Hex("stage-import-child:" + importId);
    }

    /** Exact immutable manifest and emitted row/SQL content bind acceptance replay. */
    public static String requestFingerprint(StageImportManifest manifest, Plan plan) {
        return requestFingerprint(manifest, plan.sqlSha256(), plan.rowManifestSha256());
    }

    /** A frozen child can be checked after restart without reconstructing or submitting SQL. */
    public static String requestFingerprint(StageImportManifest manifest, String sqlSha256, String rowManifestSha256) {
        Sha256Digests.requireSha256(sqlSha256, "SQL");
        Sha256Digests.requireSha256(rowManifestSha256, "rows");
        return Sha256Digests.sha256Hex("stage-import-child-v1:" + manifest.sha256()
                + ":" + sqlSha256 + ":" + rowManifestSha256);
    }

    private static void requireMode(StageImportManifest manifest, StagePublicationMode mode) {
        if (manifest.publicationMode() != mode) {
            throw new IllegalArgumentException("Stage row publication mode differs from immutable manifest");
        }
    }

    /** No arbitrary caller SQL or path escapes this generator. */
    public static Plan plan(StageImportManifest manifest, List<StageImportManifest.VerifiedCopy> verified,
                            Set<String> joinedSources, Target target) {
        requireMode(manifest, StagePublicationMode.GOVERNED_CONTENT);
        var sourceIndex = manifest.indexSources();
        var bySource = new HashMap<String, FileRow>();
        for (var copy : verified) {
            sourceIndex.requireReceipt(copy.receipt());
            var row = FileRow.from(copy.receipt(), copy.governedFileUri(), manifest.discoveredAt());
            if (bySource.putIfAbsent(row.sourceSha256(), row) != null) {
                throw new IllegalArgumentException("Duplicate Stage receipt");
            }
        }
        if (!bySource.keySet().equals(joinedSources)) {
            throw new IllegalArgumentException("Stage row emission requires all exact joined sources");
        }
        return emit(manifest, target, bySource);
    }

    /** Private exact row projection from actual joined evidence supplied by current Stage authority. */
    public static Plan exactPlan(StageImportManifest manifest, List<StageImportManifest.JoinedExactCopy> joined,
            ManagedFileCapabilityKeyring keys, Target target) {
        requireMode(manifest, StagePublicationMode.EXACT_VERSIONED);
        Objects.requireNonNull(keys);
        var sourceIndex = manifest.indexSources();
        var bySource = new HashMap<String, FileRow>();
        for (var copy : joined) {
            sourceIndex.requireReceipt(copy.receipt());
            var reference = keys.exactReference(copy.revision());
            var row = FileRow.from(copy.receipt(), reference.uri(), manifest.discoveredAt());
            if (bySource.putIfAbsent(row.sourceSha256(), row) != null) {
                throw new IllegalArgumentException("Duplicate Stage exact joined source");
            }
        }
        return emit(manifest, target, bySource);
    }

    /** Captures the actual already emitted locator values; does not re-sign or create a child. */
    public static FrozenExactRows freezeExactRows(Plan emitted, ManagedFileCapabilityKeyring keys) {
        UUID generation = keys.activeGeneration();
        var locators = new ArrayList<ExactLocator>();
        for (var row : emitted.rows()) {
            var locator = ExactManagedFileReference.parse(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum());
            if (!generation.equals(locator.keyGeneration())) {
                throw new IllegalArgumentException("Stage exact row generation differs from active mint");
            }
            locators.add(new ExactLocator(row.sourceSha256(), row.uri()));
        }
        return new FrozenExactRows(generation, locators);
    }

    /** Reconstructs the immutable original projection using its retained key, never the active mint key. */
    public static Plan replayExactPlan(StageImportManifest manifest, List<StageImportManifest.JoinedExactCopy> joined,
            FrozenExactRows frozen, ManagedFileCapabilityKeyring keys, Target target) {
        requireMode(manifest, StagePublicationMode.EXACT_VERSIONED);
        var sourceIndex = manifest.indexSources();
        var copies = new HashMap<String, StageImportManifest.JoinedExactCopy>();
        for (var copy : joined) {
            sourceIndex.requireReceipt(copy.receipt());
            if (copies.putIfAbsent(copy.receipt().sourceSha256(), copy) != null) {
                throw new IllegalArgumentException("Duplicate Stage exact joined source");
            }
        }
        var sources = manifest.sources();
        var locators = frozen.locators();
        if (copies.size() != sources.size() || locators.size() != sources.size()) {
            throw new IllegalArgumentException("Stage exact row freeze requires every joined source");
        }
        var bySource = new HashMap<String, FileRow>();
        for (int index = 0; index < sources.size(); index++) {
            String source = sources.get(index).sha256();
            var locator = locators.get(index);
            var copy = copies.get(source);
            if (!Sha256Digests.equalSha256(source, locator.sourceSha256()) || copy == null) {
                throw new IllegalArgumentException("Stage exact row freeze differs from immutable source order");
            }
            var receipt = copy.receipt();
            var reference = ExactManagedFileReference.parse(locator.uri(), receipt.mimeType(),
                    receipt.object().size(), receipt.object().checksum());
            if (!frozen.keyGeneration().equals(reference.keyGeneration())) {
                throw new IllegalArgumentException("Stage exact row freeze differs from its key generation");
            }
            keys.requireExactReference(reference, copy.revision());
            bySource.put(source, FileRow.from(receipt, locator.uri(), manifest.discoveredAt()));
        }
        return emit(manifest, target, bySource);
    }

    private static Plan emit(StageImportManifest manifest, Target target, Map<String, FileRow> bySource) {
        Objects.requireNonNull(target);
        if (bySource.size() != manifest.sources().size()) {
            throw new IllegalArgumentException("Stage row emission requires all exact joined sources");
        }
        var rows = new ArrayList<FileRow>();
        var sql = new StringBuilder("INSERT INTO ").append(identifier(target.catalog())).append('.')
                .append(identifier(target.schema())).append('.').append(identifier(target.table()))
                .append(" (").append(identifier(target.fileColumn())).append(") VALUES ");
        var digest = Sha256Digests.sha256();
        // Feed the existing framed receipt directly into SHA-256 instead of retaining a second copy of every row.
        try (var framed = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
            framed.writeInt(1);
            framed.writeInt(manifest.sources().size());
            for (var source : manifest.sources()) {
                var row = bySource.get(source.sha256());
                if (row == null) throw new IllegalArgumentException("Stage row emission lacks an exact source");
                String createdAt = CREATED_AT.format(row.createdAt());
                text(framed, row.sourceSha256());
                text(framed, row.uri());
                text(framed, row.mimeType());
                framed.writeLong(row.sizeBytes());
                text(framed, row.checksum());
                text(framed, createdAt);
                if (!rows.isEmpty()) sql.append(',');
                rows.add(row);
                sql.append("(STRUCT(").append(literal(row.uri())).append(',')
                        .append(literal(row.mimeType())).append(',').append(row.sizeBytes()).append(',')
                        .append(literal(row.checksum())).append(",TIMESTAMP ")
                        .append(literal(createdAt)).append("))");
            }
            String rendered = sql.toString();
            byte[] sqlUtf8 = rendered.getBytes(StandardCharsets.UTF_8);
            if (sqlUtf8.length > MAX_SQL_BYTES) {
                throw new IllegalArgumentException("Stage child SQL exceeds the bounded submission size");
            }
            return new Plan(childExecutionId(manifest.importId()), rendered,
                    HexFormat.of().formatHex(digest.digest()), Sha256Digests.sha256Hex(sqlUtf8), rows);
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot render Stage row manifest", impossible);
        }
    }

    private static String identifier(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
