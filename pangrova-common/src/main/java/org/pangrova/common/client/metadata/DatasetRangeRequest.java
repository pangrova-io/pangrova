package org.pangrova.common.client.metadata;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.common.enums.DatasetReadCapability.MATERIALIZED_RANGE;
import static org.pangrova.common.enums.DatasetReadStrategy.MATERIALIZED;
import static org.pangrova.common.enums.DatasetVersionState.PUBLISHED;

/** An exact half-open ordinal range in a published materialized Dataset, not read authority. */
public record DatasetRangeRequest(DatasetVersionStatus versionStatus, long start, long stop, List<String> columns) {
    private static final int MAX_PROJECTED_COLUMNS = 4096;
    private static final int MAX_COMPONENT_LENGTH = 256;

    public DatasetRangeRequest {
        requireRange(versionStatus, start, stop);
        if (columns == null || columns.isEmpty() || columns.size() > MAX_PROJECTED_COLUMNS) {
            throw new IllegalArgumentException("Dataset projection requires bounded nonempty column names");
        }
        columns = List.copyOf(columns);
        requireProjection(versionStatus, columns);
    }

    /**
     * Deterministic contiguous quotient/remainder partition for external consumers.
     * Empty partitions are absent; this grants neither read authority nor equal storage bytes.
     */
    public Optional<DatasetRangeRequest> partition(int index, int count) {
        if (count <= 0 || index < 0 || index >= count) {
            throw new IllegalArgumentException("Invalid Dataset partition index or count");
        }
        long width = (stop - start) / count;
        long extra = (stop - start) % count;
        long first = start + index * width + Math.min(index, extra);
        long last = first + width + (index < extra ? 1 : 0);
        return first < last ? Optional.of(new DatasetRangeRequest(versionStatus, first, last, columns))
                : Optional.empty();
    }

    private static void requireRange(DatasetVersionStatus versionStatus, long start, long stop) {
        Objects.requireNonNull(versionStatus, "Dataset version status");
        var id = versionStatus.id();
        if (versionStatus.state() != PUBLISHED || versionStatus.readStrategy() != MATERIALIZED
                || versionStatus.readCapability() != MATERIALIZED_RANGE) {
            throw new IllegalArgumentException("Published materialized Dataset metadata is required");
        }
        if (!validComponent(id.catalog()) || !validComponent(id.schema()) || !validComponent(id.name())
                || start < 0 || start >= stop || stop > versionStatus.rowCount()) {
            throw new IllegalArgumentException("Invalid nonempty Dataset ordinal range");
        }
    }

    private static void requireProjection(DatasetVersionStatus versionStatus, List<String> columns) {
        if (columns.stream().anyMatch(value -> !validComponent(value))) {
            throw new IllegalArgumentException("Dataset projection requires bounded nonempty column names");
        }
        var remaining = new HashSet<>(columns);
        if (remaining.size() != columns.size()) {
            throw new IllegalArgumentException("Dataset projection requires unique columns");
        }
        // Retain only the requested names, even when a manifest has many additional columns.
        for (String column : versionStatus.columns()) {
            remaining.remove(column);
            if (remaining.isEmpty()) {
                break;
            }
        }
        if (!remaining.isEmpty()) {
            throw new IllegalArgumentException("Dataset projection contains a column absent from its version");
        }
    }

    private static boolean validComponent(String value) {
        return value != null && !value.isBlank() && value.length() <= MAX_COMPONENT_LENGTH
                && value.chars().noneMatch(Character::isISOControl)
                && value.codePoints().noneMatch(code -> code >= Character.MIN_SURROGATE
                        && code <= Character.MAX_SURROGATE);
    }
}
