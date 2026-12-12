package org.pangrova.execution.api.ownership;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.common.api.annotation.Experimental;

import java.net.URI;
import java.util.Objects;
import java.util.List;
import java.util.HashSet;
import java.util.regex.Pattern;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Recovery inventory for immutable files an admitted physical write attempt may create. */
@Experimental
public record PhysicalWriteIssuance(String tenantId, String provider, String catalogName,
        String catalogIncarnation, long catalogRevision, String targetTable, String outputHandleSha256,
        long baseSnapshotId, String writeId, String generation, String objectLocation, String allocationSha256,
        @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> outputLocations,
        @JsonInclude(JsonInclude.Include.NON_NULL) OrdinaryTransaction ordinaryTransaction,
        @JsonInclude(JsonInclude.Include.NON_NULL) RealtimeEventExtent realtimeEventExtent) {
    private static final int MAX_STORAGE_LOCATION = 8192;
    private static final int MAX_OUTPUT_LOCATIONS = 256;
    private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

    public PhysicalWriteIssuance(String tenantId, String provider, String catalogName, String catalogIncarnation,
            long catalogRevision, String targetTable, String outputHandleSha256, long baseSnapshotId, String writeId,
            String generation, String objectLocation, String allocationSha256) {
        this(tenantId, provider, catalogName, catalogIncarnation, catalogRevision, targetTable, outputHandleSha256,
                baseSnapshotId, writeId, generation, objectLocation, allocationSha256, List.of(), null, null);
    }

    /** Other formats keep exactly their existing location inventory. */
    public PhysicalWriteIssuance(String tenantId, String provider, String catalogName, String catalogIncarnation,
            long catalogRevision, String targetTable, String outputHandleSha256, long baseSnapshotId, String writeId,
            String generation, String objectLocation, String allocationSha256, List<String> outputLocations) {
        this(tenantId, provider, catalogName, catalogIncarnation, catalogRevision, targetTable, outputHandleSha256,
                baseSnapshotId, writeId, generation, objectLocation, allocationSha256, outputLocations, null, null);
    }

    /** Original ordinary transaction roster remains byte-identical when the realtime field is absent. */
    public PhysicalWriteIssuance(String tenantId, String provider, String catalogName, String catalogIncarnation,
            long catalogRevision, String targetTable, String outputHandleSha256, long baseSnapshotId, String writeId,
            String generation, String objectLocation, String allocationSha256, List<String> outputLocations,
            OrdinaryTransaction ordinaryTransaction) {
        this(tenantId, provider, catalogName, catalogIncarnation, catalogRevision, targetTable, outputHandleSha256,
                baseSnapshotId, writeId, generation, objectLocation, allocationSha256, outputLocations,
                ordinaryTransaction, null);
    }

    /** Exact source intervals of an already admitted task, not object paths or a new offset authority. */
    public record SourceInterval(String topic, int partition, long start, long end) {
        public SourceInterval {
            requireText(topic, "topic");
            if (partition < 0 || start < 0 || end <= start) {
                throw new IllegalArgumentException("Invalid realtime source interval");
            }
        }
    }

    /** The private content-addressed staging extent; individual files are reserved before actual PUT. */
    public record RealtimeEventExtent(String stream, String checkpointId, long streamEpoch, String sourceProvider,
            String sourceIncarnation, String acceptedMembership, String acceptedManifestSha256,
            String authorizationSha256,
            long maximumBytes, List<SourceInterval> ranges) {
        public RealtimeEventExtent {
            requireText(stream, "stream");
            requireText(checkpointId, "checkpointId");
            requireText(sourceProvider, "sourceProvider");
            requireText(sourceIncarnation, "sourceIncarnation");
            ranges = List.copyOf(ranges);
            if (streamEpoch < 0 || ranges.isEmpty() || ranges.size() > 256 || maximumBytes <= 0
                    || maximumBytes > 256L * 1024 * 1024 || !SHA256.matcher(acceptedMembership).matches()
                    || !SHA256.matcher(acceptedManifestSha256).matches()
                    || !SHA256.matcher(authorizationSha256).matches()) {
                throw new IllegalArgumentException("Invalid admitted realtime staging extent");
            }
        }
    }

    /** Original same-attempt content-addressed official metadata extent, not an arbitrary object list. */
    public record OrdinaryTransaction(String prefix, long maximumBytes) {
        public OrdinaryTransaction {
            requireStorageLocation(prefix);
            if (maximumBytes <= 0 || maximumBytes > 1024L * 1024
                    || !prefix.matches("(s3|oss)://[^/]+/.+/attempt-[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid original ordinary transaction extent");
            }
        }
    }

    public PhysicalWriteIssuance {
        requireText(tenantId, "tenantId");
        requireText(provider, "provider");
        requireText(catalogName, "catalogName");
        requireText(catalogIncarnation, "catalogIncarnation");
        requireText(targetTable, "targetTable");
        requireText(writeId, "writeId");
        requireText(generation, "generation");
        requireText(objectLocation, "objectLocation");
        if (catalogRevision <= 0 || baseSnapshotId < -1
                || !SHA256.matcher(Objects.requireNonNull(outputHandleSha256)).matches()
                || !SHA256.matcher(Objects.requireNonNull(allocationSha256)).matches()) {
            throw new IllegalArgumentException("Invalid physical allocation identity");
        }
        requireStorageLocation(objectLocation);
        outputLocations = outputLocations == null ? List.of() : List.copyOf(outputLocations);
        if (realtimeEventExtent != null && (ordinaryTransaction != null || !outputLocations.isEmpty()
                || baseSnapshotId <= 0 || !objectLocation.endsWith(
                        "/_pangrova/realtime-staging/" + writeId + "/attempt-" + generation)
                || !SHA256.matcher(generation).matches())) {
            throw new IllegalArgumentException("Realtime event extent must remain separate from ordinary output slots");
        }
        if (ordinaryTransaction != null) {
            String attempt = ordinaryTransaction.prefix().substring(ordinaryTransaction.prefix().lastIndexOf('/') + 1);
            int data = objectLocation.lastIndexOf("/data/");
            if (!"lance".equals(provider) || data < 0
                    || !objectLocation.substring(data + 6).equals(attempt + ".lance")
                    || !ordinaryTransaction.prefix().startsWith(objectLocation.substring(0, data) + "/")) {
                throw new IllegalArgumentException("Ordinary transaction must belong to the original data attempt");
            }
            String stem = objectLocation.substring(0, objectLocation.length() - ".lance".length());
            for (int ordinal = 1; ordinal < outputLocations.size(); ordinal++) {
                String expected = stem + String.format(java.util.Locale.ROOT, "-%03d.lance", ordinal);
                if (!expected.equals(outputLocations.get(ordinal))) {
                    throw new IllegalArgumentException("Ordinary file roster differs from its original attempt");
                }
            }
        }
        if (!outputLocations.isEmpty()) {
            if (outputLocations.size() < 2 || outputLocations.size() > MAX_OUTPUT_LOCATIONS
                    || !objectLocation.equals(outputLocations.get(0))
                    || new HashSet<>(outputLocations).size() != outputLocations.size()) {
                throw new IllegalArgumentException("Invalid immutable physical output inventory");
            }
            outputLocations.forEach(PhysicalWriteIssuance::requireStorageLocation);
        }
    }

    /** All pre-issued locations in canonical order; the old one-output inventory has no redundant JSON field. */
    public List<String> locations() {
        // An extent is not a physical object and must not be treated as a deletion or listing target.
        if (realtimeEventExtent != null) return List.of();
        return outputLocations.isEmpty() ? List.of(objectLocation) : outputLocations;
    }

    // This record is durable and operator-readable. Never retain signed URLs, endpoints, or user info.
    private static void requireStorageLocation(String value) {
        if (value.length() > MAX_STORAGE_LOCATION || value.indexOf('?') >= 0
                || value.indexOf('#') >= 0 || value.indexOf('\\') >= 0
                || value.startsWith("//") || value.indexOf(0) >= 0) {
            throw new IllegalArgumentException("Invalid physical storage location");
        }
        if (value.startsWith("/")) return;
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid physical storage location");
        }
        if (!qualifiedStorageUri(uri) || uri.isOpaque() || uri.getPath() == null || !uri.getPath().startsWith("/")) {
            throw new IllegalArgumentException("Invalid physical storage location");
        }
    }

    private static boolean qualifiedStorageUri(URI uri) {
        boolean file = "file".equals(uri.getScheme()) && uri.getRawAuthority() == null;
        boolean object = ("s3".equals(uri.getScheme()) || "oss".equals(uri.getScheme()))
                && uri.getHost() != null && uri.getUserInfo() == null && uri.getPort() == -1;
        return file || object;
    }
}
