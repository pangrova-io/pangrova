package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.persistence.ai.postgresql.enums.TrainingReadLock;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Export;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.IndexedPage;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.IndexedRange;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Published;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.generation.codec.format.TabularReadIndex;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.require;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireIntent;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireUnexpired;

final class JdbcTrainingReadIndex {
    // The selected output receipt is complete; parent lookup keys and retirement
    // diagnostic columns are not part of the immutable GenerationOutput.
    private static final String INDEX_OUTPUT_COLUMNS =
            "o.object_id,o.opaque_uri,o.object_role,o.source_object_id,o.object_ordinal,o.object_scope,"
            + "o.size_bytes,o.row_count,o.checksum_sha256,o.encryption_key_ref,o.s3_version_id,"
            + "o.exact_revision_provider,o.exact_revision_scope_sha256,o.exact_revision_key,"
            + "o.exact_revision_version,o.training_reclaimed_at";

    private JdbcTrainingReadIndex() {}

    record Header(String root, int count) {}

    static IndexedPage load(JdbcTrainingDatasetLifecycleStore.ConnectionSource source,
            GenerationTransactionAuthority authority, Key key, GenerationManifest manifest, Intent intent,
            long start, long stop, long maxBytes,
            int maxObjects, Instant now) {
        return JdbcTrainingDatasetLifecycleStore.transaction(source, connection -> {
            authority.requireCurrent(connection, key.id().tenantId(), intent.principal(), intent.authorizationScope());
            Version initial = JdbcTrainingDatasetLifecycleStore.require(connection, key, false);
            // Most requests take compatible shared locks; only a pre-V164 publication
            // enters the full one-time index build under the exclusive lifecycle lock.
            boolean absent = header(connection, initial, TrainingReadLock.NONE) == null;
            var header = header(connection, initial, absent ? TrainingReadLock.UPDATE : TrainingReadLock.SHARE);
            Version version = JdbcTrainingDatasetLifecycleStore.require(connection, key, false);
            JdbcTrainingDatasetLifecycleStore.requireIntent(version, intent);
            JdbcTrainingDatasetLifecycleStore.requireUnexpired(version, now);
            if (version.state() != TrainingDatasetState.PUBLISHED
                    || !version.published().orElseThrow().manifestSha256().equals(manifest.manifestSha256())) {
                throw new IllegalStateException("Training Dataset indexed publication is no longer readable");
            }
            requirePublishedIdentity(connection, key, version,
                    version.export().orElseThrow(), manifest);
            if (header == null) {
                header = build(connection, version, manifest, ignored -> {});
                recordHeader(connection, version, header);
            }
            return page(connection, version, manifest, header, start, stop, maxBytes, maxObjects);
        });
    }

    /**
     * Completes the catalog publication and immutable index in one transaction.
     * The caller has reauthorized the intent; this acquires the lifecycle lock.
     */
    static Version publish(Connection connection, Key key, GenerationManifest manifest, Intent intent,
            java.util.function.Consumer<GenerationOutput> requireOutput, Instant now) throws SQLException {
        Version version = require(connection, key, true);
        requireIntent(version, intent);
        requireUnexpired(version, now);
        var export = version.export().orElseThrow();
        requirePublishedIdentity(connection, key, version, export, manifest);
        var publication = new Published(manifest.manifestSha256(), version.definition().outputSchemaSha256(),
                manifest.rowCount(), manifest.objectCount(), manifest.totalBytes(), manifest.publishedAt());
        if (version.state() == TrainingDatasetState.PUBLISHED) {
            if (!version.published().orElseThrow().equals(publication)) {
                throw new IllegalStateException("Published Training Dataset manifest changed");
            }
            if (header(connection, version, TrainingReadLock.NONE) == null) {
                recordHeader(connection, version,
                        build(connection, version, manifest, requireOutput));
            }
            return version;
        }
        if (version.state() != TrainingDatasetState.PUBLISHING
                || version.pinState() != TrainingDatasetPinState.PINNED) {
            throw new IllegalStateException("Training Dataset cannot publish without its live confirmed pin");
        }
        var index = build(connection, version, manifest, requireOutput);
        try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET state='PUBLISHED',"
                + "manifest_sha256=?,manifest_schema_sha256=?,manifest_row_count=?,manifest_object_count=?,"
                + "manifest_total_bytes=?,published_at=?,updated_at=?" + WHERE_KEY)) {
            statement.setString(1, publication.manifestSha256());
            statement.setString(2, publication.schemaSha256());
            statement.setLong(3, publication.rowCount());
            statement.setLong(4, publication.objectCount());
            statement.setLong(5, publication.totalBytes());
            setInstant(statement, 6, publication.publishedAt());
            setInstant(statement, 7, now);
            bindKey(statement, key, 8);
            one(statement, "publish Training Dataset");
        }
        recordHeader(connection, version, index);
        return require(connection, key, false);
    }


    static Header header(Connection connection, Version version, TrainingReadLock lock) throws SQLException {
        var statement = switch (lock) {
            case NONE -> connection.prepareStatement("""
                    SELECT range_index_root,range_index_segments FROM training_dataset_lifecycle
                    WHERE tenant_id=? AND job_id=?
                    """);
            case UPDATE -> connection.prepareStatement("""
                    SELECT range_index_root,range_index_segments FROM training_dataset_lifecycle
                    WHERE tenant_id=? AND job_id=? FOR UPDATE
                    """);
            case SHARE -> connection.prepareStatement("""
                    SELECT range_index_root,range_index_segments FROM training_dataset_lifecycle
                    WHERE tenant_id=? AND job_id=? FOR SHARE
                    """);
        };
        try (statement) {
            bind(statement, version);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Training Dataset index owner disappeared");
                }
                String root = rows.getString(1);
                return root == null ? null : new Header(root, rows.getInt(2));
            }
        }
    }

    static void requirePublishedIdentity(Connection connection, Key key, Version version,
            Export export, GenerationManifest manifest) throws SQLException {
        JdbcDatasetSourceHolds.requireExportInputs(connection, version, manifest.dependencySet(), true);
        requireGenerationIdentity(connection, key, version, export, manifest, "ACTIVE");
    }

    static void requireRetiredIdentity(Connection connection, Key key, Version version,
            Export export, GenerationManifest manifest) throws SQLException {
        JdbcDatasetSourceHolds.requireExportInputs(connection, version, manifest.dependencySet(), false);
        requireGenerationIdentity(connection, key, version, export, manifest, "RETIRED");
    }

    private static void requireGenerationIdentity(Connection connection, Key key, Version version,
            Export export, GenerationManifest manifest, String generationState) throws SQLException {
        if (!key.id().tenantId().equals(manifest.tenantId()) || !export.jobId().equals(manifest.jobId())
                || !export.artifactId().equals(manifest.artifactId())
                || !export.generation().equals(manifest.generation())
                || !version.definition().source().snapshot().equals(manifest.sourceSnapshot())
                || !version.definition().source().id().equals(manifest.sourceId())) {
            throw new IllegalStateException("Training Dataset manifest belongs to a different export");
        }
        try (var statement = connection.prepareStatement("""
                SELECT g.*,j.dependency_set_sha256 FROM tabular_export_generations g JOIN artifact_build_jobs j
                  ON g.tenant_id=j.tenant_id AND g.job_id=j.job_id
                WHERE g.tenant_id=? AND g.artifact_id=? AND g.generation=? AND g.job_id=?
                  AND g.state=? AND j.state='PUBLISHED' FOR SHARE OF g,j
                """)) {
            statement.setString(1, key.id().tenantId());
            statement.setString(2, export.artifactId());
            statement.setString(3, export.generation());
            statement.setString(4, export.jobId());
            statement.setString(5, generationState);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !matchesManifestRow(manifest, rows)) {
                    throw new IllegalStateException("Training Dataset generic publication is missing or changed");
                }
            }
        }
    }

    private static boolean matchesManifestRow(GenerationManifest manifest, ResultSet rows) throws SQLException {
        return manifest.manifestSha256().equals(rows.getString("manifest_sha256"))
                && manifest.dependencySet().sha256().equals(rows.getString("dependency_set_sha256"))
                && manifest.schemaSha256().equals(rows.getString("schema_sha256"))
                && manifest.sourceId().equals(rows.getString("source_id"))
                && manifest.sourceSnapshot().equals(rows.getString("source_snapshot"))
                && manifest.rowCount() == rows.getLong("row_count")
                && manifest.objectCount() == rows.getLong("object_count")
                && manifest.totalBytes() == rows.getLong("total_bytes")
                && manifest.publishedAt().equals(getInstant(rows, "published_at"));
    }

    /**
     * Preserve the generic all-pages barrier within the already locked publication.
     * It is needed once when admitting the complete range index, not on each indexed read.
     */
    static void requireCompletePages(Connection connection, Version version) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT j.expected_pages, (
                    SELECT COUNT(*) FROM artifact_build_pages p
                    WHERE p.tenant_id=j.tenant_id AND p.job_id=j.job_id AND p.state='SUCCEEDED')
                FROM artifact_build_jobs j
                WHERE j.tenant_id=? AND j.job_id=? AND j.state='PUBLISHED'
                """)) {
            bind(statement, version);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || rows.getLong(1) != rows.getLong(2)) {
                    throw new IllegalStateException("Training Dataset generic export has incomplete work pages");
                }
            }
        }
    }

    /** Caller holds lifecycle write lock and exact active generic publication locks. */
    static Header build(Connection connection, Version version, GenerationManifest manifest,
            java.util.function.Consumer<GenerationOutput> requireOutput) throws SQLException {
        requireCompletePages(connection, version);
        var outputs = new ArrayList<GenerationOutput>();
        var pages = new HashMap<String, String>();
        try (var query = connection.prepareStatement("SELECT o.page_id," + INDEX_OUTPUT_COLUMNS + "\n" + """
                FROM artifact_build_outputs o WHERE tenant_id=? AND job_id=?
                FOR SHARE
                """)) {
            bind(query, version);
            query.setMaxRows(TabularOutputCohortContract.MAX_MANIFEST_OBJECTS + 1);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var output = output(rows);
                    requireOutput.accept(output);
                    outputs.add(output);
                    pages.put(output.objectId(), rows.getString("page_id"));
                }
            }
        }
        if (outputs.isEmpty()) {
            throw new IllegalStateException("Training Dataset complete export has no output receipts");
        }
        if (outputs.size() > TabularOutputCohortContract.MAX_MANIFEST_OBJECTS) {
            throw new IllegalStateException("Training Dataset index exceeds manifest limit");
        }
        var index = TabularReadIndex.build(binding(version, manifest), manifest, outputs);
        JdbcTrainingReclaimIndex.seal(connection, version, manifest);
        try (var insert = connection.prepareStatement("""
                INSERT INTO training_dataset_read_segments
                    (tenant_id,job_id,segment_index,row_start,row_stop,page_id,object_id,merkle_proof)
                VALUES (?,?,?,?,?,?,?,?)
                """)) {
            bind(insert, version);
            int pending = 0;
            // Only one proof is materialized per segment; executeBatch releases at most this SQL batch.
            for (var proven : index) {
                var segment = proven.segment();
                insert.setInt(3, segment.index());
                insert.setLong(4, segment.start());
                insert.setLong(5, segment.stop());
                insert.setString(6, pages.get(segment.output().objectId()));
                insert.setString(7, segment.output().objectId());
                insert.setBytes(8, proven.proof());
                insert.addBatch();
                if (++pending == 256) {
                    insert.executeBatch();
                    pending = 0;
                }
            }
            if (pending > 0) {
                insert.executeBatch();
            }
        }
        return new Header(index.root(), index.segmentCount());
    }

    static void recordHeader(Connection connection, Version version, Header header) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE training_dataset_lifecycle SET range_index_root=?,range_index_segments=?
                WHERE tenant_id=? AND job_id=? AND range_index_root IS NULL
                """)) {
            update.setString(1, header.root());
            update.setInt(2, header.count());
            update.setString(3, version.definition().key().id().tenantId());
            update.setString(4, version.export().orElseThrow().jobId());
            JdbcTrainingDatasetLifecycleStore.one(update, "commit immutable range index");
        }
    }

    /**
     * The primary-key seeks bound both ends of the requested range before loading output receipts.
     * Retain one extra segment beyond the object budget to verify the exact page boundary.
     */
    static IndexedPage page(Connection connection, Version version, GenerationManifest manifest, Header header,
            long start, long stop, long maxBytes, int maxObjects) throws SQLException {
        if (start < 0 || start >= stop || stop > manifest.rowCount() || maxBytes <= 0
                || maxObjects <= 0 || maxObjects > TrainingDatasetLifecycleStore.MAX_INDEX_PAGE_OBJECTS
                || header.count() <= 0
                || header.count() > manifest.objectCount()) {
            throw new IllegalArgumentException("Invalid Training Dataset indexed page bounds");
        }
        var accumulator = new PageAccumulator(start, stop, maxBytes, maxObjects);
        try (var query = connection.prepareStatement(
                "SELECT s.segment_index,s.row_start,s.row_stop,s.merkle_proof," + INDEX_OUTPUT_COLUMNS + "\n" + """
                FROM (SELECT * FROM training_dataset_read_segments
                    WHERE tenant_id=? AND job_id=? AND row_stop>?
                        AND row_stop<=COALESCE((SELECT terminal.row_stop
                            FROM training_dataset_read_segments terminal
                            WHERE terminal.tenant_id=? AND terminal.job_id=? AND terminal.row_stop>=?
                            ORDER BY terminal.row_stop LIMIT 1), ?)
                        AND row_start<? ORDER BY row_stop LIMIT ?) s
                LEFT JOIN LATERAL (SELECT * FROM artifact_build_outputs o
                    WHERE o.tenant_id=s.tenant_id AND o.job_id=s.job_id
                        AND o.page_id=s.page_id AND o.object_id=s.object_id LIMIT 1) o ON TRUE
                ORDER BY s.row_stop
                """)) {
            bind(query, version);
            query.setLong(3, start);
            bind(query, version, 4);
            query.setLong(6, stop);
            query.setLong(7, stop);
            query.setLong(8, stop);
            query.setInt(9, maxObjects + 1);
            String binding = binding(version, manifest);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var segment = new TabularReadIndex.Segment(rows.getInt("segment_index"),
                            rows.getLong("row_start"), rows.getLong("row_stop"), output(rows));
                    var proven = new TabularReadIndex.ProvenSegment(segment, rows.getBytes("merkle_proof"));
                    TabularReadIndex.verify(binding, header.root(), header.count(), proven);
                    if (!accumulator.accept(segment)) {
                        return accumulator.result();
                    }
                }
            }
        }
        if (accumulator.position < stop) {
            throw new IllegalStateException("Training Dataset index does not cover the requested range");
        }
        return accumulator.result();
    }

    private static final class PageAccumulator {
        private final long stop;
        private final long maxBytes;
        private final int maxObjects;
        private final List<IndexedRange> ranges = new ArrayList<>();
        private long position;
        private long bytes;
        private int previous = -1;

        private PageAccumulator(long start, long stop, long maxBytes, int maxObjects) {
            this.position = start;
            this.stop = stop;
            this.maxBytes = maxBytes;
            this.maxObjects = maxObjects;
        }

        /** Validate coverage before deciding if a budget boundary ends this page. */
        private boolean accept(TabularReadIndex.Segment segment) {
            if (position < segment.start() || position >= segment.stop()
                    || (previous >= 0 && (segment.index() != previous + 1 || segment.start() != position))) {
                throw new IllegalStateException("Training Dataset index has a missing or reordered segment");
            }
            if (ranges.size() == maxObjects || segment.output().sizeBytes() > maxBytes - bytes) {
                return false;
            }
            long next = Math.min(stop, segment.stop());
            ranges.add(new IndexedRange(segment.output(), position - segment.start(), next - segment.start()));
            bytes = Math.addExact(bytes, segment.output().sizeBytes());
            position = next;
            previous = segment.index();
            return position < stop;
        }

        private IndexedPage result() {
            if (ranges.isEmpty()) {
                throw new IllegalArgumentException("Training Dataset first range object exceeds its page budget");
            }
            return new IndexedPage(position, bytes, ranges);
        }
    }

    static String binding(Version version, GenerationManifest manifest) {
        var definition = version.definition();
        var key = definition.key();
        var id = key.id();
        var source = definition.source();
        var export = version.export().orElseThrow();
        return TabularReadIndex.digest("training-range-binding-v1",
                id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), Long.toString(key.version()),
                source.id(), source.snapshot(), source.format(), source.uuid(), source.location(),
                source.schemaFingerprint(), definition.pinOwner(), definition.outputSchemaSha256(),
                export.artifactId(), export.generation(), export.jobId(), export.storageAuthorityBase64(),
                TrainingDatasetLifecycleStore.ORDER_VERSION,
                definition.retentionUntil().toString(), manifest.manifestSha256(), manifest.manifestUri(),
                manifest.schemaSha256(), manifest.artifactType(), manifest.executionKind().name(),
                manifest.dependencySet().sha256(), manifest.emptyPartitionPolicy().name(), manifest.formatId(),
                Integer.toString(manifest.formatMajor()), Integer.toString(manifest.formatMinor()),
                manifest.writerBuildId(), manifest.publishedAt().toString(), Long.toString(manifest.rowCount()),
                Long.toString(manifest.objectCount()), Long.toString(manifest.totalBytes()));
    }

    private static void bind(PreparedStatement statement, Version version) throws SQLException {
        bind(statement, version, 1);
    }

    private static void bind(PreparedStatement statement, Version version, int first) throws SQLException {
        statement.setString(first, version.definition().key().id().tenantId());
        statement.setString(first + 1, version.export().orElseThrow().jobId());
    }

    private static GenerationOutput output(ResultSet rows) throws SQLException {
        if (rows.getString("object_id") == null || rows.getTimestamp("training_reclaimed_at") != null) {
            throw new IllegalStateException("Training Dataset indexed object is missing or reclaimed");
        }
        return originalOutput(rows);
    }

    static GenerationOutput originalOutput(ResultSet rows) throws SQLException {
        return new GenerationOutput(rows.getString("object_id"), rows.getString("opaque_uri"),
                rows.getString("object_role"), rows.getString("source_object_id"), rows.getInt("object_ordinal"),
                GenerationOutputScope.valueOf(rows.getString("object_scope")), rows.getLong("size_bytes"),
                rows.getLong("row_count"), rows.getString("checksum_sha256"), rows.getString("encryption_key_ref"),
                java.util.Objects.toString(rows.getString("s3_version_id"), ""),
                ExactObjectRevision.restore(rows.getString("exact_revision_provider"),
                        rows.getString("exact_revision_scope_sha256"), rows.getString("exact_revision_key"),
                        rows.getString("exact_revision_version"), rows.getLong("size_bytes")));
    }
}
