package org.pangrova.file.api.importing;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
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

    /** Immutable deterministic execution and byte identities. */
    public record Plan(String childExecutionId, String sql, String rowManifestSha256, String sqlSha256,
                       int expectedRows) {}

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
        Objects.requireNonNull(target);
        var bySource = new HashMap<String, StageImportManifest.VerifiedCopy>();
        for (var copy : verified) {
            manifest.requireReceipt(copy.receipt());
            if (bySource.putIfAbsent(copy.receipt().sourceSha256(), copy) != null) {
                throw new IllegalArgumentException("Duplicate Stage receipt");
            }
        }
        if (bySource.size() != manifest.sources().size() || !bySource.keySet().equals(joinedSources)) {
            throw new IllegalArgumentException("Stage row emission requires all exact joined sources");
        }
        var sql = new StringBuilder("INSERT INTO ").append(identifier(target.catalog())).append('.')
                .append(identifier(target.schema())).append('.').append(identifier(target.table()))
                .append(" (").append(identifier(target.fileColumn())).append(") VALUES ");
        try (var bytes = new ByteArrayOutputStream(); var digest = new DataOutputStream(bytes)) {
            digest.writeInt(1);
            digest.writeInt(manifest.sources().size());
            String createdAt = CREATED_AT.format(manifest.discoveredAt());
            boolean first = true;
            for (var source : manifest.sources()) {
                var copy = Objects.requireNonNull(bySource.get(source.sha256()));
                var receipt = copy.receipt();
                text(digest, source.sha256());
                text(digest, copy.governedFileUri());
                text(digest, receipt.mimeType());
                digest.writeLong(receipt.object().size());
                text(digest, receipt.object().checksum());
                text(digest, createdAt);
                if (!first) sql.append(',');
                first = false;
                sql.append("(STRUCT(").append(literal(copy.governedFileUri())).append(',')
                        .append(literal(receipt.mimeType())).append(',').append(receipt.object().size()).append(',')
                        .append(literal(receipt.object().checksum())).append(",TIMESTAMP ")
                        .append(literal(createdAt)).append("))");
            }
            String rendered = sql.toString();
            if (rendered.getBytes(StandardCharsets.UTF_8).length > MAX_SQL_BYTES) {
                throw new IllegalArgumentException("Stage child SQL exceeds the bounded submission size");
            }
            return new Plan(childExecutionId(manifest.importId()), rendered,
                    Sha256Digests.sha256Hex(bytes.toByteArray()), Sha256Digests.sha256Hex(rendered),
                    manifest.sources().size());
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
