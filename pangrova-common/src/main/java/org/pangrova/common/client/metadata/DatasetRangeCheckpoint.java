package org.pangrova.common.client.metadata;

import java.util.Objects;
import java.util.Optional;

/**
 * Application-confirmed position in one immutable logical Dataset range.
 * This detached value is not a read lease, server receipt or trainer checkpoint.
 */
public record DatasetRangeCheckpoint(DatasetRangeRequest request, long nextPosition) {
    public DatasetRangeCheckpoint {
        Objects.requireNonNull(request, "Dataset checkpoint original range");
        if (nextPosition < request.start() || nextPosition > request.stop()) {
            throw new IllegalArgumentException("Dataset checkpoint position is outside the original range");
        }
    }

    public static DatasetRangeCheckpoint begin(DatasetRangeRequest request) {
        Objects.requireNonNull(request, "Dataset checkpoint original range");
        return new DatasetRangeCheckpoint(request, request.start());
    }

    public boolean complete() {
        return nextPosition == request.stop();
    }

    /** Advance only after the external consumer confirms this exact contiguous interval. */
    public DatasetRangeCheckpoint advance(long start, long stop) {
        if (start != nextPosition || start >= stop || stop > request.stop()) {
            throw new IllegalArgumentException("Confirmed Dataset interval must advance the exact checkpoint");
        }
        return new DatasetRangeCheckpoint(request, stop);
    }

    /** Remaining immutable range; the caller must still use normal read admission. */
    public Optional<DatasetRangeRequest> remainingRequest() {
        return complete() ? Optional.empty() : Optional.of(new DatasetRangeRequest(
                request.versionStatus(), nextPosition, request.stop(), request.columns()));
    }

    /** Resume only against an independently loaded exact original logical range. */
    public Optional<DatasetRangeRequest> remainingRequest(DatasetRangeRequest expected) {
        if (!request.equals(expected)) {
            throw new IllegalArgumentException("Dataset checkpoint differs from the expected original range");
        }
        return remainingRequest();
    }
}
