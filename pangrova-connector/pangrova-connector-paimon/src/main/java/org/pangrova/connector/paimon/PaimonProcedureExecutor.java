package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.types.value.TypedRow;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.operation.CleanOrphanFilesResult;
import org.apache.paimon.operation.LocalOrphanFilesClean;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.TimeUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Executes Paimon maintenance procedures (compact, expire_snapshots, tags,
 * branches, repair, orphan-file cleanup, etc.) against the Paimon catalog.
 */
final class PaimonProcedureExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonProcedureExecutor.class);

    /** Paimon's own safe snapshot-retention window, used when the caller does not choose one. */
    private static final int DEFAULT_SNAPSHOT_RETAIN_MAX = 30;
    private static final int DEFAULT_SNAPSHOT_RETAIN_MIN = 10;

    /** Orphan deletion never uses a cutoff younger than this, so in-flight writes stay safe. */
    private static final long MIN_ORPHAN_AGE_MS = 24L * 60L * 60L * 1000L;

    private final Catalog catalog;

    private final String tempDir;

    PaimonProcedureExecutor(Catalog catalog, String tempDir) {
        this.catalog = catalog;
        this.tempDir = java.util.Objects.requireNonNull(tempDir, "tempDir");
    }

    String tempDirectory() {
        return tempDir;
    }

    /** Dispatches a procedure invocation to the matching handler. */
    List<TypedRow> execute(String procedureName, Map<String, String> arguments) {
        String tableName = arguments.getOrDefault("arg0", "");
        return switch (procedureName.toLowerCase(Locale.ROOT)) {
            case "compact" -> executeCompact(tableName, Optional.empty());
            case "expire_snapshots" -> executeExpireSnapshotsProcedure(tableName, arguments,
                    Optional.empty(), () -> {});
            case "create_tag" -> executeCreateTagProcedure(tableName, arguments);
            case "delete_tag" -> executeDeleteTagProcedure(tableName, arguments);
            case "rollback_to" -> executeRollbackToProcedure(tableName, arguments);
            case "create_branch" -> executeCreateBranchProcedure(tableName, arguments);
            case "delete_branch" -> executeDeleteBranchProcedure(tableName, arguments);
            case "merge_branch" -> executeMergeBranchProcedure(tableName, arguments);
            case "repair" -> executeRepairProcedure(tableName);
            case "rewrite_file_index" -> executeRewriteFileIndexProcedure(tableName, arguments);
            case "remove_orphan_files" -> executeRemoveOrphanFilesProcedure(tableName, arguments,
                    Optional.empty(), () -> {});
            case "reset_consumer" -> executeResetConsumerProcedure(tableName, arguments);
            case "rescale_bucket" -> executeRescaleBucketProcedure(tableName, arguments);
            default -> throw new ConnectorException(
                    PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Procedure not found: " + procedureName);
        };
    }

    List<TypedRow> executeRetention(String procedure, Map<String, String> args, ConnectorMaintenanceRun run,
            Runnable requireAuthority) {
        String table = args.getOrDefault("arg0", "");
        return switch (procedure) {
            case "expire_snapshots" -> executeExpireSnapshotsProcedure(table, args, Optional.of(run), requireAuthority);
            case "remove_orphan_files" -> executeRemoveOrphanFilesProcedure(
                    table, args, Optional.of(run), requireAuthority);
            default -> throw new IllegalArgumentException("Expected an admitted retention procedure");
        };
    }

    private static void requireRetentionOwner(FileStoreTable table, Optional<ConnectorMaintenanceRun> run,
            Runnable requireAuthority) {
        if (run.isPresent() && !PaimonReadBinder.version(table, table.snapshotManager().latestSnapshot())
                .token().equals(run.orElseThrow().versionBefore())) {
            throw new IllegalStateException("Paimon retention differs from the admitted table version");
        }
        requireAuthority.run();
    }

    /** Uses the original SDK compaction with a concrete maintenance-run identity, when available. */
    List<TypedRow> executeCompact(String tableName, Optional<ConnectorMaintenanceRun> run) {
        Table table = loadFreshTableByName(tableName);
        if (!(table instanceof FileStoreTable fileStoreTable)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Compact requires a Paimon file store table: " + tableName);
        }
        long startMs = System.nanoTime();
        try {
            var result = PaimonCompaction.execute(fileStoreTable, tempDir, run);
            long durationMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startMs);
            LOG.info("event=procedure_compact_executed table={} planned_buckets={} observation={} duration_ms={}",
                    tableName, result.plannedBuckets(), result.observation(), durationMs);
            return List.of(result.summary(tableName, durationMs, run));
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Compact failed for table: " + tableName + " — " + e.getMessage(), e);
        }
    }

    private List<TypedRow> executeExpireSnapshotsProcedure(
            String tableName, Map<String, String> args, Optional<ConnectorMaintenanceRun> run,
            Runnable requireAuthority) {
        int retainMax = parseIntArgument(args, "1", "retain_max", DEFAULT_SNAPSHOT_RETAIN_MAX);
        int retainMin = parseIntArgument(args, "2", "retain_min",
                Math.min(DEFAULT_SNAPSHOT_RETAIN_MIN, retainMax));
        if (retainMax < 1 || retainMin < 1 || retainMin > retainMax) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "expire_snapshots requires 1 <= retain_min <= retain_max, got retain_min="
                            + retainMin + ", retain_max=" + retainMax);
        }
        boolean dryRun = parseBooleanArgument(args, "3", "dry_run");
        Table table = loadFreshTableByName(tableName);
        if (!(table instanceof FileStoreTable fileStoreTable)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Expire snapshots requires a Paimon file store table: " + tableName);
        }
        long startMs = System.currentTimeMillis();
        int expiredCount;
        try {
            // The explicit procedure chooses the retention window, not permission to
            // exceed the table's SDK-configured physical maintenance work per run.
            PaimonSnapshotPinProvider.requirePermanentOwners(fileStoreTable);
            int maxDeletes = fileStoreTable.coreOptions().snapshotExpireLimit();
            if (dryRun) {
                expiredCount = estimateExpiredSnapshots(fileStoreTable, retainMax, maxDeletes);
                LOG.info("event=procedure_expire_snapshots_dry_run table={} retain_max={} "
                        + "retain_min={} wouldExpire={}", tableName, retainMax, retainMin, expiredCount);
                return List.of(TypedRow.builder()
                        .putString("result", "expire_snapshots dry run")
                        .putString("table", tableName)
                        .putLong("retain_max", retainMax)
                        .putLong("retain_min", retainMin)
                        .putLong("expired_snapshots", expiredCount)
                        .putString("dry_run", "true")
                        .putLong("duration_ms", System.currentTimeMillis() - startMs)
                        .build());
            }
            ExpireConfig expireConfig = ExpireConfig.builder()
                    .snapshotRetainMax(retainMax)
                    .snapshotRetainMin(retainMin)
                    .snapshotMaxDeletes(maxDeletes)
                    .build();
            var expiration = fileStoreTable.newExpireSnapshots().config(expireConfig);
            requireRetentionOwner(fileStoreTable, run, requireAuthority);
            expiredCount = expiration.expire();
            LOG.info("event=procedure_expire_snapshots_executed table={} retain_max={} "
                            + "retain_min={} expired={}",
                    tableName, retainMax, retainMin, expiredCount);
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Expire snapshots failed for table: " + tableName + " — " + e.getMessage(), e);
        }
        long durationMs = System.currentTimeMillis() - startMs;
        return List.of(TypedRow.builder()
                .putString("result", "expire_snapshots succeeded")
                .putString("table", tableName)
                .putLong("retain_max", retainMax)
                .putLong("retain_min", retainMin)
                .putLong("expired_snapshots", expiredCount)
                .putString("dry_run", "false")
                .putLong("duration_ms", durationMs)
                .build());
    }

    /** Estimates count-window candidates for this bounded invocation; the SDK applies retained consumers. */
    private static int estimateExpiredSnapshots(FileStoreTable table, int retainMax, int maxDeletes)
            throws Exception {
        long snapshots = table.snapshotManager().snapshotCount();
        return (int) Math.max(0L, Math.min(maxDeletes, snapshots - retainMax));
    }

    private List<TypedRow> executeCreateTagProcedure(String tableName, Map<String, String> args) {
        if (!args.containsKey("arg1")) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "create_tag requires at least 2 arguments: table_name and tag_name, "
                            + "but only 1 argument was provided");
        }
        Table table = loadFreshTableByName(tableName);
        String tagName = args.get("arg1");
        PaimonRetainedPublicationTag.requireOrdinaryTag(tagName);
        if (args.size() > 4 || (args.containsKey("arg3") && !args.containsKey("arg2"))) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "create_tag accepts table_name, tag_name, optional snapshot_id and time_retained");
        }
        try {
            java.time.Duration retention = args.containsKey("arg3")
                    ? TimeUtils.parseDuration(args.get("arg3")) : null;
            if (args.containsKey("arg2")) {
                long snapshotId = Long.parseLong(args.get("arg2"));
                if (snapshotId <= 0) {
                    throw new IllegalArgumentException("snapshot_id must be positive");
                }
                table.createTag(tagName, snapshotId, retention);
            } else {
                table.createTag(tagName);
            }
        } catch (IllegalArgumentException invalid) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Invalid create_tag snapshot_id or time_retained", invalid);
        }
        LOG.info("event=procedure_create_tag table={} tag={}", tableName, tagName);
        return List.of(TypedRow.builder()
                .putString("result", "create_tag succeeded")
                .putString("table", tableName)
                .putString("tag", tagName)
                .build());
    }

    private List<TypedRow> executeDeleteTagProcedure(String tableName, Map<String, String> args) {
        Table table = loadFreshTableByName(tableName);
        String tagName = args.getOrDefault("arg1", "");
        PaimonRetainedPublicationTag.requireOrdinaryTag(tagName);
        PaimonBranchTagOperations.deleteAndConfirm(table, tagName);
        LOG.info("event=procedure_delete_tag table={} tag={}", tableName, tagName);
        return List.of(TypedRow.builder()
                .putString("result", "delete_tag succeeded")
                .putString("table", tableName)
                .putString("tag", tagName)
                .build());
    }

    private List<TypedRow> executeRollbackToProcedure(String tableName, Map<String, String> args) {
        Table table = loadFreshTableByName(tableName);
        String target = args.getOrDefault("arg1", "");
        PaimonRetainedPublicationTag.requireOrdinaryTag(target);
        try {
            long snapshotId = Long.parseLong(target);
            table.rollbackTo(snapshotId);
            LOG.info("event=procedure_rollback_to table={} snapshotId={}", tableName, snapshotId);
        } catch (NumberFormatException e) {
            table.rollbackTo(target);
            LOG.info("event=procedure_rollback_to table={} tag={}", tableName, target);
        }
        return List.of(TypedRow.builder()
                .putString("result", "rollback_to succeeded")
                .putString("table", tableName)
                .putString("target", target)
                .build());
    }

    private List<TypedRow> executeCreateBranchProcedure(String tableName, Map<String, String> args) {
        Table table = loadFreshTableByName(tableName);
        String branchName = args.getOrDefault("arg1", "");
        PaimonBranchTagOperations.requireOrdinaryBranch(branchName);
        table.createBranch(branchName);
        LOG.info("event=procedure_create_branch table={} branch={}", tableName, branchName);
        return List.of(TypedRow.builder()
                .putString("result", "create_branch succeeded")
                .putString("table", tableName)
                .putString("branch", branchName)
                .build());
    }

    private List<TypedRow> executeDeleteBranchProcedure(String tableName, Map<String, String> args) {
        Table table = loadFreshTableByName(tableName);
        String branchName = args.getOrDefault("arg1", "");
        PaimonBranchTagOperations.requireOrdinaryBranch(branchName);
        table.deleteBranch(branchName);
        LOG.info("event=procedure_delete_branch table={} branch={}", tableName, branchName);
        return List.of(TypedRow.builder()
                .putString("result", "delete_branch succeeded")
                .putString("table", tableName)
                .putString("branch", branchName)
                .build());
    }

    private List<TypedRow> executeMergeBranchProcedure(String tableName, Map<String, String> args) {
        throw unsupportedProcedure("merge_branch", tableName);
    }

    private List<TypedRow> executeRepairProcedure(String tableName) {
        throw unsupportedProcedure("repair", tableName);
    }

    private List<TypedRow> executeRewriteFileIndexProcedure(
            String tableName, Map<String, String> args) {
        throw unsupportedProcedure("rewrite_file_index", tableName);
    }

    private List<TypedRow> executeRemoveOrphanFilesProcedure(
            String tableName, Map<String, String> args, Optional<ConnectorMaintenanceRun> run,
            Runnable requireAuthority) {
        long now = System.currentTimeMillis();
        Long requestedCutoff = parseLongArgumentOrNull(args, "1", "older_than_ms");
        long cutoff = requestedCutoff == null ? now - MIN_ORPHAN_AGE_MS : requestedCutoff;
        if (cutoff > now - MIN_ORPHAN_AGE_MS) {
            throw new ConnectorException(
                    PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "remove_orphan_files older_than_ms must be at least "
                            + Duration.ofMillis(MIN_ORPHAN_AGE_MS).toHours()
                            + " hours old so in-flight writes are never treated as orphans");
        }
        boolean dryRun = parseBooleanArgument(args, "2", "dry_run");
        Table table = loadFreshTableByName(tableName);
        if (!(table instanceof FileStoreTable fileStoreTable)) {
            throw new ConnectorException(
                    PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "remove_orphan_files requires a FileStoreTable: " + tableName);
        }
        try {
            var result = cleanOrphans(fileStoreTable, cutoff, dryRun,
                    () -> requireRetentionOwner(fileStoreTable, run, requireAuthority));
            long candidates = result.getDeletedFileCount();
            return List.of(TypedRow.builder()
                    .putString("result", dryRun
                            ? "remove_orphan_files dry run" : "remove_orphan_files succeeded")
                    .putString("table", tableName)
                    .putLong("orphan_file_count", candidates)
                    .putLong("deleted_file_count", dryRun ? 0L : candidates)
                    .putLong("deleted_bytes", dryRun ? 0L : result.getDeletedFileTotalLenInBytes())
                    .putString("dry_run", String.valueOf(dryRun))
                    .build());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Paimon orphan cleanup interrupted; outcome is unconfirmed", interrupted);
        } catch (Exception e) {
            throw new ConnectorException(
                    PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "remove_orphan_files failed for " + tableName + ": " + e.getMessage(), e);
        }
    }

    /** The SDK tracks candidates and uses deleteQuietly; its count is not a confirmed outcome. */
    static CleanOrphanFilesResult cleanOrphans(FileStoreTable table, long cutoff, boolean dryRun)
            throws java.io.IOException, java.util.concurrent.ExecutionException, InterruptedException {
        return cleanOrphans(table, cutoff, dryRun, () -> {});
    }

    private static CleanOrphanFilesResult cleanOrphans(FileStoreTable table, long cutoff, boolean dryRun,
            Runnable requireAuthority)
            throws java.io.IOException, java.util.concurrent.ExecutionException, InterruptedException {
        PaimonSnapshotPinProvider.requirePermanentOwners(table);
        var clean = new LocalOrphanFilesClean(table, cutoff, dryRun);
        requireAuthority.run();
        var result = clean.clean();
        if (dryRun) {
            return result;
        }
        var paths = result.getDeletedFilesPath();
        if (paths == null || paths.size() != result.getDeletedFileCount()) {
            throw new java.io.IOException("Paimon orphan cleanup did not return all candidate paths");
        }
        long confirmed = 0;
        var io = table.fileIO();
        for (var path : paths) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Paimon orphan cleanup confirmation interrupted");
            }
            if (io.exists(path)) {
                throw new java.io.IOException("Paimon orphan cleanup incomplete: a candidate is still present"
                        + " after " + confirmed + " observed absences; no retry was issued");
            }
            confirmed++;
        }
        return result;
    }

    private List<TypedRow> executeResetConsumerProcedure(
            String tableName, Map<String, String> args) {
        throw unsupportedProcedure("reset_consumer", tableName);
    }

    private List<TypedRow> executeRescaleBucketProcedure(
            String tableName, Map<String, String> args) {
        throw unsupportedProcedure("rescale_bucket", tableName);
    }

    /**
     * Procedures listed in {@link #execute} but not implemented by Pangrova must fail loudly.
     * Reporting "submitted" or "succeeded" for a no-op hides a maintenance gap from operators.
     */
    private static ConnectorException unsupportedProcedure(String procedure, String tableName) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                "Paimon procedure '" + procedure + "' is not implemented; refusing to report "
                        + "success for table: " + tableName);
    }

    private static int parseIntArgument(
            Map<String, String> args, String position, String alias, int defaultValue) {
        String raw = args.get("arg" + position);
        if (raw == null || raw.isBlank()) {
            raw = args.get(alias);
        }
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Invalid integer argument '" + alias + "': " + raw, e);
        }
    }

    private static Long parseLongArgumentOrNull(
            Map<String, String> args, String position, String alias) {
        String raw = args.get("arg" + position);
        if (raw == null || raw.isBlank()) {
            raw = args.get(alias);
        }
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Invalid long argument '" + alias + "': " + raw, e);
        }
    }

    private static boolean parseBooleanArgument(
            Map<String, String> args, String position, String alias) {
        String raw = args.get("arg" + position);
        if (raw == null || raw.isBlank()) {
            raw = args.get(alias);
        }
        if (raw == null || raw.isBlank()) {
            return false;
        }
        if (!"true".equalsIgnoreCase(raw.trim()) && !"false".equalsIgnoreCase(raw.trim())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Invalid boolean argument '" + alias + "': " + raw);
        }
        return Boolean.parseBoolean(raw.trim());
    }

    private Table loadFreshTableByName(String qualifiedName) {
        String[] parts = qualifiedName.split("\\.");
        String schema = parts.length >= 2 ? parts[0] : "default";
        String table = parts.length >= 2 ? parts[1] : parts[0];
        Identifier id = PaimonTableIdentity.physicalIdentifier(catalog, schema, table);
        try {
            return PaimonTableIdentity.loadFresh(catalog, id);
        } catch (Catalog.TableNotExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found: " + id, e);
        }
    }
}
