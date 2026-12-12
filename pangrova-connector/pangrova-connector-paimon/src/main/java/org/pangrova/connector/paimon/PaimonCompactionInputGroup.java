package org.pangrova.connector.paimon;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;

import java.util.List;
import java.util.Objects;

/** Format-owned immutable SDK input group, including the actual original physical bucket. */
record PaimonCompactionInputGroup(BinaryRow partition, int bucket, int totalBuckets, List<DataFileMeta> files) {
    PaimonCompactionInputGroup {
        partition = Objects.requireNonNull(partition).copy();
        files = List.copyOf(files);
    }

    @Override public BinaryRow partition() { return partition.copy(); }
}
