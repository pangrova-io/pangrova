package org.pangrova.protocol.rest.data;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * The commit evidence one write task produced for its own attempt.
 *
 * <p>Row and byte totals are absent by design. The number of rows a write changed belongs to the connector
 * commit that publishes files, which is the only count a speculated, replayed, or abandoned attempt cannot
 * falsify; a per-task total on this channel would either duplicate that commit count or report rows no storage
 * operation ever observed.</p>
 */
public record WriteResultDescriptor(
    @JsonProperty("commit_metadata") byte[] commitMetadata,
    @JsonProperty("commit_fragments") List<byte[]> commitFragments
) {

    private static final int HASH_MULTIPLIER = 31;

    public WriteResultDescriptor {
        commitMetadata = commitMetadata != null ? commitMetadata.clone() : new byte[0];
        commitFragments = commitFragments == null
                ? List.of()
                : commitFragments.stream().map(byte[]::clone).toList();
    }

    /** Returns an owned copy so validated metadata cannot be mutated after admission. */
    @Override
    public byte[] commitMetadata() {
        return commitMetadata.clone();
    }

    /** Returns owned copies of every worker-staged commit fragment. */
    @Override
    public List<byte[]> commitFragments() {
        return commitFragments.stream().map(byte[]::clone).toList();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof WriteResultDescriptor that)) return false;
        return java.util.Arrays.equals(commitMetadata, that.commitMetadata)
                && fragmentsEqual(commitFragments, that.commitFragments);
    }

    @Override
    public int hashCode() {
        int result = java.util.Arrays.hashCode(commitMetadata);
        return HASH_MULTIPLIER * result + fragmentsHash(commitFragments);
    }

    private static boolean fragmentsEqual(List<byte[]> left, List<byte[]> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int index = 0; index < left.size(); index++) {
            if (!java.util.Arrays.equals(left.get(index), right.get(index))) {
                return false;
            }
        }
        return true;
    }

    private static int fragmentsHash(List<byte[]> fragments) {
        int result = 1;
        for (byte[] fragment : fragments) {
            result = HASH_MULTIPLIER * result + java.util.Arrays.hashCode(fragment);
        }
        return result;
    }
}
