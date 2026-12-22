package org.pangrova.persistence.file.postgresql.importing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.SourceObservation;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.SourcePage;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.api.importing.StageImportStore.SnapshotPublication;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Metadata-only observation. Reuses the original exact copy lineage, never a Worker/provider read. */
final class JdbcStageJobSourceProgress {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    private static final JdbcStageCopyEvidence.Ledger NONE =
            new JdbcStageCopyEvidence.Ledger(List.of(), List.of(), Set.of());

    private JdbcStageJobSourceProgress() {}

    static SourcePage read(Connection connection, Job job, int offset, int limit) throws SQLException {
        var paths = job.submission().relativePaths();
        if (offset > paths.size()) throw new IllegalArgumentException("Stage source offset exceeds requested sources");
        var discovered = job.discovered().stream().collect(
                Collectors.toUnmodifiableMap(StageImportManifest.Source::relativePath, source -> source));
        if (!Set.copyOf(paths).containsAll(discovered.keySet())) throw unresolved();
        int end = Math.min(paths.size(), offset + limit);
        var selected = paths.subList(offset, end).stream().map(discovered::get)
                .filter(Objects::nonNull).map(StageImportManifest.Source::sha256).toList();
        var ledger = ledger(connection, job, selected);
        var prepared = ledger.prepared().stream().map(StageImportManifest.CopyReceipt::sourceSha256)
                .collect(Collectors.toUnmodifiableSet());
        var verified = ledger.verified().stream().collect(Collectors.toUnmodifiableMap(
                copy -> copy.receipt().sourceSha256(), StageImportManifest.VerifiedCopy::receipt));
        var joined = ledger.joined();
        if (job.submission().publicationMode() == StagePublicationMode.EXACT_VERSIONED
                && job.manifest().isPresent() && !selected.isEmpty()) {
            if (!verified.isEmpty() || !joined.isEmpty()) throw unresolved();
            var exact = JdbcStageExactPublicationRows.joinedSelections(connection, job.manifest().orElseThrow(),
                    ledger.prepared(), selected);
            verified = exact.values().stream().collect(Collectors.toUnmodifiableMap(
                    copy -> copy.receipt().sourceSha256(), StageImportManifest.JoinedExactCopy::receipt));
            joined = verified.keySet();
        }
        boolean published = job.terminal().filter(value -> value == StageImportTerminal.PUBLISHED).isPresent();
        if (published && (selected.size() != end - offset || joined.size() != selected.size())) {
            throw unresolved();
        }

        var observations = new ArrayList<SourceObservation>();
        for (int ordinal = offset; ordinal < end; ordinal++) {
            observations.add(observation(ordinal, paths.get(ordinal), discovered, prepared, verified,
                    joined, job));
        }
        return new SourcePage(job, offset, observations);
    }

    private static SourceObservation observation(int ordinal, String path,
            Map<String, StageImportManifest.Source> discovered, Set<String> prepared,
            Map<String, StageImportManifest.CopyReceipt> verified, Set<String> joined, Job job) {
        var source = discovered.get(path);
        if (source == null) {
            return new SourceObservation(ordinal, path, StoredStageSourcePhase.DISCOVERY_PENDING, null, null, null,
                null,
                    job.discoveryFailure(path));
        }
        String digest = source.sha256();
        var copy = verified.get(digest);
        StoredStageSourcePhase phase = job.terminal().orElse(null) == StageImportTerminal.PUBLISHED
                ? StoredStageSourcePhase.PUBLISHED
                : joined.contains(digest) ? StoredStageSourcePhase.JOINED
                : copy != null ? StoredStageSourcePhase.VERIFIED
                : prepared.contains(digest) ? StoredStageSourcePhase.PREPARED : StoredStageSourcePhase.DISCOVERED;
        return new SourceObservation(ordinal, path, phase, digest, source.sizeBytes(),
                copy == null ? null : copy.object().checksum(), copy == null ? null : copy.mimeType(), null);
    }

    private static JdbcStageCopyEvidence.Ledger ledger(Connection connection, Job job, List<String> selected)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT tenant_id,execution_id,table_id,manifest_sha256,manifest_json::text,
                       snapshot_version,commit_identity,snapshot_manifest_sha256,aborted
                FROM stage_import_manifests WHERE import_id=?
                """)) {
            query.setObject(1, job.submission().importId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    // Discovery can be ahead of the physical seal. Cancellation before any seal is legitimate.
                    if (job.terminal().filter(value -> value == StageImportTerminal.PUBLISHED).isPresent()
                            || job.terminal().isPresent() && job.manifest().isPresent()) throw unresolved();
                    return NONE;
                }
                var manifest = requireManifest(rows, job);
                requireTerminal(rows, job, manifest);
                return JdbcStageCopyEvidence.readPage(connection, manifest, manifest.sha256(), selected);
            }
        }
    }

    private static StageImportManifest requireManifest(ResultSet rows, Job job) throws SQLException {
        var manifest = job.manifest().orElseThrow(JdbcStageJobSourceProgress::unresolved);
        if (!manifest.tenantId().equals(rows.getString(1))
                || !manifest.executionId().equals(rows.getString(2))
                || !manifest.destinationTableId().equals(rows.getString(3))
                || !manifest.sha256().equals(rows.getString(4))
                || !manifest.equals(decode(rows.getString(5)))) throw unresolved();
        return manifest;
    }

    private static void requireTerminal(ResultSet rows, Job job, StageImportManifest manifest)
            throws SQLException {
        Long version = rows.getObject(6, Long.class);
        boolean aborted = rows.getBoolean(9);
        if (job.terminal().filter(value -> value == StageImportTerminal.PUBLISHED).isPresent()) {
            if (version == null || aborted) throw unresolved();
            // The same positive accepted snapshot receipt used by the fenced Stage state.
            new SnapshotPublication(manifest.destinationTableId(), version, rows.getString(7),
                    manifest.sha256(), rows.getString(8));
        }
        if (job.terminal().filter(value -> value == StageImportTerminal.ABORTED).isPresent()
                && (!aborted || version != null)) throw unresolved();
    }

    private static StageImportManifest decode(String value) {
        try {
            return JSON.readValue(value, StageImportManifest.class);
        } catch (JsonProcessingException malformed) {
            throw new IllegalStateException("Stage source manifest cannot be observed", malformed);
        }
    }

    private static IllegalStateException unresolved() {
        return new IllegalStateException("Stage source progress lacks matching original evidence");
    }
}
