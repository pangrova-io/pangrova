package org.pangrova.file.api.importing;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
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
        return Sha256Digests.sha256Hex("stage-import-child-v1:" + manifest.sha256()
                + ":" + plan.sqlSha256() + ":" + plan.rowManifestSha256());
    }

    /** No arbitrary caller SQL or path escapes this generator. */
    public static Plan plan(StageImportManifest manifest, List<StageImportManifest.VerifiedCopy> verified,
                            Set<String> joinedSources, Target target) {
        Objects.requireNonNull(manifest);
        var bySource = new HashMap<String, FileRow>();
        for (var copy : verified) {
            manifest.requireReceipt(copy.receipt());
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

    /** Private exact row projection of actual joined evidence supplied by current Stage authority. */
    public static Plan exactPlan(StageImportManifest manifest, List<StageImportManifest.JoinedExactCopy> joined,
                           ManagedFileCapabilitySigner signer, Target target) {
        Objects.requireNonNull(manifest);
        Objects.requireNonNull(signer);
        var bySource = new HashMap<String, FileRow>();
        for (var copy : joined) {
            manifest.requireReceipt(copy.receipt());
            var reference = signer.exactReference(copy.revision());
            var row = FileRow.from(copy.receipt(), reference.uri(), manifest.discoveredAt());
            if (bySource.putIfAbsent(row.sourceSha256(), row) != null) {
                throw new IllegalArgumentException("Duplicate Stage exact joined source");
            }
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
        try (var bytes = new ByteArrayOutputStream(); var digest = new DataOutputStream(bytes)) {
            digest.writeInt(1);
            digest.writeInt(manifest.sources().size());
            for (var source : manifest.sources()) {
                var row = bySource.get(source.sha256());
                if (row == null) throw new IllegalArgumentException("Stage row emission lacks an exact source");
                String createdAt = CREATED_AT.format(row.createdAt());
                text(digest, row.sourceSha256());
                text(digest, row.uri());
                text(digest, row.mimeType());
                digest.writeLong(row.sizeBytes());
                text(digest, row.checksum());
                text(digest, createdAt);
                if (!rows.isEmpty()) sql.append(',');
                rows.add(row);
                sql.append("(STRUCT(").append(literal(row.uri())).append(',')
                        .append(literal(row.mimeType())).append(',').append(row.sizeBytes()).append(',')
                        .append(literal(row.checksum())).append(",TIMESTAMP ")
                        .append(literal(createdAt)).append("))");
            }
            String rendered = sql.toString();
            if (rendered.getBytes(StandardCharsets.UTF_8).length > MAX_SQL_BYTES) {
                throw new IllegalArgumentException("Stage child SQL exceeds the bounded submission size");
            }
            return new Plan(childExecutionId(manifest.importId()), rendered,
                    Sha256Digests.sha256Hex(bytes.toByteArray()), Sha256Digests.sha256Hex(rendered), rows);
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
