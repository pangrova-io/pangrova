package org.pangrova.common.client.dataset;

import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.text.Utf8Order;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Detached, immutable Dataset lifecycle observation, never authority to open a read. */
public record DatasetVersionStatus(
        DatasetVersionId id,
        DatasetVersionState state,
        DatasetReadStrategy readStrategy,
        DatasetReadCapability readCapability,
        String manifestSha256,
        String schemaSha256,
        List<String> columns,
        Long rowCount,
        String orderVersion,
        Integer epoch,
        long retentionUntilEpochMs,
        String generation,
        String jobId,
        List<SourceVersion> sourceVersions, DatasetPhysicalRead physicalRead) {

    public static final int MAX_SOURCE_VERSIONS = 16;
    public static final String MATERIALIZED_ORDER_VERSION = "artifact-manifest-order-v1";
    private static final long MAX_RETENTION_EPOCH_MILLIS = 253_402_300_799_999L;
    private static final String SHA256_PATTERN = "[0-9a-f]{64}";



    /** Ordinary Dataset metadata has no qualified physical supply observation. */
    public DatasetVersionStatus(DatasetVersionId id, DatasetVersionState state, DatasetReadStrategy readStrategy,
            DatasetReadCapability readCapability, String manifestSha256, String schemaSha256, List<String> columns,
            Long rowCount, String orderVersion, Integer epoch, long retentionUntilEpochMs, String generation,
            String jobId, List<SourceVersion> sourceVersions) {
        this(id, state, readStrategy, readCapability, manifestSha256, schemaSha256, columns, rowCount,
                orderVersion, epoch, retentionUntilEpochMs, generation, jobId, sourceVersions, null);
    }

    public DatasetVersionStatus {
        Objects.requireNonNull(id, "Dataset version ID");
        Objects.requireNonNull(state, "Dataset lifecycle state");
        Objects.requireNonNull(readStrategy, "Dataset read strategy");
        Objects.requireNonNull(readCapability, "Dataset read capability");
        if (!isDigest(schemaSha256) || (manifestSha256 != null && !isDigest(manifestSha256))
                || (state == DatasetVersionState.PUBLISHED && manifestSha256 == null)) {
            throw new IllegalArgumentException("Invalid Dataset manifest or schema digest");
        }
        if (retentionUntilEpochMs <= 0 || retentionUntilEpochMs > MAX_RETENTION_EPOCH_MILLIS) {
            throw new IllegalArgumentException("Invalid Dataset retention timestamp");
        }
        columns = List.copyOf(columns);
        sourceVersions = List.copyOf(sourceVersions);
        requireColumns(columns);
        requireSources(sourceVersions);
        if (physicalRead != null && (state != DatasetVersionState.PUBLISHED
                || readStrategy != DatasetReadStrategy.SNAPSHOT || sourceVersions.size() < 2)) {
            throw new IllegalArgumentException("Physical read requires its qualified published source vector");
        }
        requireReadShape(state, readStrategy, readCapability, rowCount, orderVersion, epoch, generation, jobId);
    }

    /** Returns the exact observed retention timestamp, not a read grant expiration. */
    public Instant retentionUntil() {
        return Instant.ofEpochMilli(retentionUntilEpochMs);
    }

    private static void requireColumns(List<String> columns) {
        if (columns.isEmpty() || columns.stream().anyMatch(value -> !validText(value))
                || new HashSet<>(columns).size() != columns.size()) {
            throw new IllegalArgumentException("Dataset projection requires unique nonempty columns");
        }
    }

    private static void requireSources(List<SourceVersion> sources) {
        if (sources.isEmpty() || sources.size() > MAX_SOURCE_VERSIONS) {
            throw new IllegalArgumentException("Dataset source versions must be a bounded nonempty list");
        }
        for (int i = 1; i < sources.size(); i++) {
            if (Utf8Order.compareUnsigned(sources.get(i - 1).sourceId(), sources.get(i).sourceId()) >= 0) {
                throw new IllegalArgumentException("Dataset source versions must be unique and canonical");
            }
        }
    }

    private static void requireReadShape(DatasetVersionState state, DatasetReadStrategy strategy,
            DatasetReadCapability capability,
            Long rowCount, String orderVersion, Integer epoch, String generation, String jobId) {
        if (strategy == DatasetReadStrategy.SNAPSHOT) {
            requireSnapshotShape(capability, rowCount, orderVersion, epoch, generation, jobId);
        } else {
            requireMaterializedShape(state, capability, rowCount, orderVersion, epoch, generation, jobId);
        }
    }

    private static void requireSnapshotShape(DatasetReadCapability capability, Long rowCount, String orderVersion,
            Integer epoch, String generation, String jobId) {
        if (capability != DatasetReadCapability.SNAPSHOT_SQL || rowCount != null || orderVersion != null
                || epoch != null || generation != null || jobId != null) {
            throw new IllegalArgumentException(
                    "Logical snapshot cannot advertise materialized row order or objects");
        }
    }

    private static void requireMaterializedShape(DatasetVersionState state, DatasetReadCapability capability,
            Long rowCount,
            String orderVersion, Integer epoch, String generation, String jobId) {
        if (capability != DatasetReadCapability.MATERIALIZED_RANGE || !MATERIALIZED_ORDER_VERSION.equals(orderVersion)
                || epoch == null || epoch != 0 || (rowCount != null && rowCount < 0)) {
            throw new IllegalArgumentException("Invalid Dataset materialization metadata");
        }
        if ((generation != null && !validText(generation)) || (jobId != null && !validText(jobId))) {
            throw new IllegalArgumentException("Invalid Dataset generation identity");
        }
        if (state == DatasetVersionState.PUBLISHED && (rowCount == null || generation == null || jobId == null)) {
            throw new IllegalArgumentException("Published materialization lacks complete generation metadata");
        }
    }

    private static boolean isDigest(String value) {
        return value != null && value.matches(SHA256_PATTERN);
    }

    private static boolean validText(String value) {
        return value != null && !value.isBlank()
                && value.codePoints().noneMatch(code -> code >= Character.MIN_SURROGATE
                        && code <= Character.MAX_SURROGATE);
    }

    /** One enrolled logical source version, never a physical object or read grant. */
    public record SourceVersion(String sourceId, String format, String snapshot) {
        private static final int MAX_SOURCE_ID_LENGTH = 2048;
        private static final int MAX_FORMAT_LENGTH = 64;
        private static final int MAX_SNAPSHOT_LENGTH = 1024;
        private static final int QUALIFIED_SOURCE_COMPONENTS = 3;

        public SourceVersion {
            if (!bounded(sourceId, MAX_SOURCE_ID_LENGTH) || !bounded(format, MAX_FORMAT_LENGTH)
                    || !bounded(snapshot, MAX_SNAPSHOT_LENGTH)) {
                throw new IllegalArgumentException("Invalid Dataset source version");
            }
            String[] components = sourceId.split("\\.", -1);
            if (components.length != QUALIFIED_SOURCE_COMPONENTS
                    || java.util.Arrays.stream(components).anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Dataset source version requires a qualified source");
            }
        }

        private static boolean bounded(String value, int maximum) {
            return validText(value) && value.codePointCount(0, value.length()) <= maximum;
        }
    }
}
