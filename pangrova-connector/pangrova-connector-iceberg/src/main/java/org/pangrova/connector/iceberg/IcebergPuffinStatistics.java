package org.pangrova.connector.iceberg;

import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Optional snapshot-level NDV from the original Iceberg statistics declaration and Puffin file. */
final class IcebergPuffinStatistics {
    private static final Logger LOG = LoggerFactory.getLogger(IcebergPuffinStatistics.class);
    private static final String NDV_PROPERTY = "ndv";

    private IcebergPuffinStatistics() {}

    static Map<Integer, Long> read(Table table, Snapshot snapshot, boolean readSketches) {
        StatisticsFile selected = selectedFile(table.statisticsFiles(), snapshot.snapshotId());
        if (selected == null) return Map.of();
        var declarations = selectedDeclarations(selected, snapshot);
        Map<Integer, Long> ndvByField = new HashMap<>();
        Map<Integer, BlobMetadata> pending = new HashMap<>();
        for (var entry : declarations.entrySet()) {
            var declaration = entry.getValue();
            var properties = declaration.properties();
            String embedded = properties == null ? null : properties.get(NDV_PROPERTY);
            if (embedded != null) {
                long ndv = parseEmbeddedNdv(embedded);
                if (ndv >= 0) ndvByField.put(entry.getKey(), ndv);
                // An explicitly malformed declaration is unknown, not permission to infer another value.
            } else if (readSketches) {
                pending.put(entry.getKey(), declaration);
            }
        }
        if (!pending.isEmpty()) readFile(table, selected, pending, ndvByField);
        if (!ndvByField.isEmpty()) {
            LOG.debug("event=puffin_ndv_read table={} snapshotId={} columnsWithNdv={}",
                    table.name(), snapshot.snapshotId(), ndvByField.size());
        }
        return ndvByField;
    }

    // Iceberg's UpdateStatistics associates at most one statistics file with a snapshot.
    private static StatisticsFile selectedFile(List<StatisticsFile> files, long snapshotId) {
        if (files == null) return null;
        StatisticsFile selected = null;
        for (StatisticsFile file : files) {
            if (file.snapshotId() != snapshotId) continue;
            if (selected != null) return null;
            selected = file;
        }
        return selected;
    }

    private static Map<Integer, BlobMetadata> selectedDeclarations(StatisticsFile file, Snapshot snapshot) {
        Map<Integer, BlobMetadata> selected = new HashMap<>();
        var seen = new HashSet<Integer>();
        for (BlobMetadata blob : file.blobMetadata()) {
            if (!StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1.equals(blob.type())
                    || blob.sourceSnapshotId() != snapshot.snapshotId()
                    || blob.sourceSnapshotSequenceNumber() != snapshot.sequenceNumber()
                    || blob.fields().size() != 1) {
                continue;
            }
            int field = blob.fields().get(0);
            if (seen.add(field)) {
                selected.put(field, blob);
            } else {
                // Multiple declarations for one field do not identify a unique sketch.
                selected.remove(field);
            }
        }
        return selected;
    }

    private static void readFile(Table table, StatisticsFile file, Map<Integer, BlobMetadata> pending,
            Map<Integer, Long> ndvByField) {
        // One original FileIO stream and one footer scan for all pending fields.
        try (PuffinReader reader = Puffin.read(table.io().newInputFile(file.path())).build()) {
            var selected = matchingBlobs(reader.fileMetadata().blobs(), pending);
            for (var entry : selected.entrySet()) {
                long ndv = extractNdvFromSketchBlob(reader, file.path(), entry.getValue());
                if (ndv > 0) ndvByField.put(entry.getKey(), ndv);
            }
        } catch (Exception unavailable) {
            LOG.debug("event=puffin_statistics_read_failed path={} error={}", file.path(), unavailable.getMessage());
        }
    }

    private static Map<Integer, org.apache.iceberg.puffin.BlobMetadata> matchingBlobs(
            List<org.apache.iceberg.puffin.BlobMetadata> blobs, Map<Integer, BlobMetadata> pending) {
        Map<Integer, org.apache.iceberg.puffin.BlobMetadata> selected = new LinkedHashMap<>();
        var seen = new HashSet<Integer>();
        for (var original : blobs) {
            if (original.inputFields().size() != 1) continue;
            int field = original.inputFields().get(0);
            var declaration = pending.get(field);
            if (declaration == null || !sameBlob(declaration, original)) continue;
            if (seen.add(field)) {
                selected.put(field, original);
            } else {
                // Identical metadata at multiple offsets is ambiguous even if one was listed first.
                selected.remove(field);
            }
        }
        return selected;
    }

    private static boolean sameBlob(BlobMetadata expected, org.apache.iceberg.puffin.BlobMetadata original) {
        return expected.type().equals(original.type())
                && expected.fields().equals(original.inputFields())
                && expected.sourceSnapshotId() == original.snapshotId()
                && expected.sourceSnapshotSequenceNumber() == original.sequenceNumber()
                && Objects.equals(expected.properties(), original.properties());
    }

    private static long extractNdvFromSketchBlob(PuffinReader reader, String path,
            org.apache.iceberg.puffin.BlobMetadata blob) {
        // One failed extent does not hide unrelated usable fields from the same selected file.
        try {
            for (var pair : reader.readAll(List.of(blob))) {
                return estimateNdvFromThetaSketchBytes(pair.second());
            }
        } catch (Exception unavailable) {
            LOG.debug("event=puffin_sketch_read_failed path={} error={}", path, unavailable.getMessage());
        }
        return -1;
    }

    /**
     * Fast path: extract NDV from blob properties without reading the Puffin file.
     * Some writers (Spark, Trino) store the NDV estimate as a property.
     */
    private static long parseEmbeddedNdv(String ndv) {
        // Puffin requires non-negative decimal digits without surrounding whitespace.
        if (ndv.isEmpty()) return -1;
        for (int i = 0; i < ndv.length(); i++) {
            char digit = ndv.charAt(i);
            if (digit < '0' || digit > '9') return -1;
        }
        try {
            return Long.parseLong(ndv);
        } catch (NumberFormatException unavailable) {
            // A decimal estimate outside the signed-long statistics contract is unknown.
            LOG.debug("event=puffin_ndv_out_of_range");
            return -1;
        }
    }

    /**
     * Estimates NDV from a serialized Apache DataSketches Theta Sketch.
     * Parses the compact binary layout without requiring the DataSketches library.
     *
     * <p>Theta Sketch compact format (v3): byte 0 = preamble longs,
     * byte 5 = flags (bit 2 = empty). Estimate = retainedEntries / (theta / MAX_VALUE).</p>
     *
     * @return estimated NDV, or -1 if the sketch format is unrecognized
     */
    private static long estimateNdvFromThetaSketchBytes(ByteBuffer sketchData) {
        if (sketchData == null || sketchData.remaining() < 16) {
            return -1;
        }
        try {
            ByteBuffer buf = sketchData.slice().order(java.nio.ByteOrder.LITTLE_ENDIAN);
            return decodeSketchEstimate(buf);
        } catch (Exception e) {
            LOG.debug("event=theta_sketch_decode_failed error={}", e.getMessage());
            return -1;
        }
    }

    private static long decodeSketchEstimate(ByteBuffer buf) {
        int preambleLongs = Byte.toUnsignedInt(buf.get(0));
        if (preambleLongs < 1) {
            return -1;
        }
        boolean isEmpty = (Byte.toUnsignedInt(buf.get(5)) & 0x04) != 0;
        if (isEmpty) {
            return 0;
        }
        if (preambleLongs == 1 && buf.remaining() == 16) {
            return 1;
        }
        return decodeRetainedEntries(buf, preambleLongs);
    }

    private static long decodeRetainedEntries(ByteBuffer buf, int preambleLongs) {
        int retainedEntries = buf.getInt(preambleLongs == 1 ? 4 : 8);
        if (retainedEntries <= 0) {
            return 0;
        }
        return estimateFromTheta(buf, preambleLongs, retainedEntries);
    }

    private static long estimateFromTheta(ByteBuffer buf, int preambleLongs, int retainedEntries) {
        int thetaOffset = Math.max(preambleLongs * 8 - 8, 8);
        long theta = buf.getLong(thetaOffset);
        if (theta == 0 || theta == Long.MAX_VALUE) {
            return retainedEntries;
        }
        double thetaFraction = (double) theta / Long.MAX_VALUE;
        return Math.round(retainedEntries / thetaFraction);
    }

}
