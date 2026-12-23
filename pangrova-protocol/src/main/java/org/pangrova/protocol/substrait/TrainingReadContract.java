package org.pangrova.protocol.substrait;

import io.substrait.proto.NamedStruct;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TrainingReadDetail;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;

/** Validates a server-owned, immutable TABULAR_EXPORT range plan before dispatch. */
public final class TrainingReadContract {
    private static final int SHA256_BYTES = 32;
    public static final int MAX_OBJECTS = 4_096;

    private TrainingReadContract() {}

    /** Returns the exact projected schema and rejects incomplete or contradictory object ranges. */
    public static NamedStruct validate(TrainingReadDetail read) {
        return validate(read, false);
    }

    /** Validates only the exact internal candidate shape; this is not worker or public admission. */
    public static NamedStruct validateQualifiedCandidate(TrainingReadDetail read) {
        return validate(read, true);
    }

    private static NamedStruct validate(TrainingReadDetail read, boolean candidate) {
        if (read.getPlanNodeId().isBlank() || read.getReadId().isBlank() || read.getGeneration().isBlank()
                || !read.getUnknownFields().asMap().isEmpty()
                || read.getManifestSha256().size() != SHA256_BYTES
                || read.getSchemaSha256().size() != SHA256_BYTES
                || !read.hasSourceSchema() || !read.hasOutputSchema()
                || !read.getSchemaSha256().equals(
                        ProtocolChecksums.sha256(read.getSourceSchema().toByteString()).getDigest())
                || !read.getFormat().equals(BuiltInCapabilityCatalog.tabularExportFormat())
                || read.getSplitRowCount() < 0 || read.getRangeStart() < 0
                || read.getRangeStop() < read.getRangeStart() || read.getRangeStop() > read.getSplitRowCount()
                || read.getObjectRangesCount() == 0 || read.getObjectRangesCount() > MAX_OBJECTS) {
            throw new IllegalArgumentException("Incomplete or invalid immutable Training Dataset range");
        }
        if (read.hasStorageAuthority()) {
            if (candidate) {
                ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(read.getStorageAuthority());
            } else {
                ArtifactStorageAuthorityContract.validate(read.getStorageAuthority());
            }
        }
        var source = new HashMap<String, SubstraitSchemaFields.Field>();
        for (var field : SubstraitSchemaFields.fields(read.getSourceSchema())) {
            if (field.name().isBlank() || source.putIfAbsent(field.name(), field) != null) {
                throw new IllegalArgumentException("Training source schema requires unique nonempty columns");
            }
        }
        var projected = new ArrayList<SubstraitSchemaFields.Field>();
        var columnNames = new HashSet<String>();
        for (String name : read.getProjectionList()) {
            var field = source.get(name);
            if (field == null || !columnNames.add(name)) {
                throw new IllegalArgumentException("Training projection requires unique exact source columns");
            }
            projected.add(field);
        }
        if (projected.isEmpty()) throw new IllegalArgumentException("Training projection must not be empty");
        NamedStruct schema = SubstraitSchemaFields.schema(projected, read.getSourceSchema().getStruct());
        if (!schema.equals(read.getOutputSchema())) {
            throw new IllegalArgumentException("Training projection differs from the declared output schema");
        }
        var logical = org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(
                read.getSourceSchema(), read.getSourceLogicalTypesList());
        if (!java.security.MessageDigest.isEqual(logical.toByteArray(),
                read.getSourceLogicalTypesSha256().toByteArray())) {
            throw new IllegalArgumentException("Training VECTOR logical schema differs from its typed commitment");
        }
        validateObjects(read, candidate);
        return schema;
    }

    /** Full referenced object sizes, including unselected rows; bound this by the task grant. */
    public static long objectBytes(TrainingReadDetail read) {
        long total = 0;
        for (var item : read.getObjectRangesList()) {
            long bytes = item.getObject().getSizeBytes();
            if (bytes <= 0 || bytes > Long.MAX_VALUE - total) {
                throw new IllegalArgumentException("Training object bytes are outside the task accounting domain");
            }
            total += bytes;
        }
        return total;
    }

    private static boolean validStorageIdentity(TrainingReadDetail read,
            org.pangrova.protocol.v2.ArtifactObject object, boolean candidate) {
        if (candidate && read.hasStorageAuthority()
                && ArtifactStorageAuthorityContract.isOssCandidate(read.getStorageAuthority())) {
            return ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(
                    read.getStorageAuthority(), object).isPresent()
                    && object.getSizeBytes() <= ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES;
        }
        String version = object.getS3VersionId();
        ArtifactStorageAuthorityContract.requireTypedRevision(read.getStorageAuthority(), object);
        if (!read.hasStorageAuthority()) return version.isEmpty();
        var authority = read.getStorageAuthority();
        return ArtifactStorageAuthorityContract.contains(authority, object.getOpaqueUri(), false)
                && (authority.getRequireS3Version()
                    ? object.getOpaqueUri().startsWith("s3://") && !version.isBlank()
                        && object.getSizeBytes() <= ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES
                        && !version.equals("null") && object.getS3VersionIdBytes().size() <= 1024
                        && version.chars().noneMatch(Character::isISOControl)
                    : version.isEmpty());
    }

    private static void validateObjects(TrainingReadDetail read, boolean candidate) {
        long expected = read.getRangeStop() - read.getRangeStart();
        long rows = 0;
        var objects = new HashSet<String>();
        var workUnits = new HashSet<String>();
        String currentWorkUnit = null;
        int previousOrdinal = -1;
        for (int i = 0; i < read.getObjectRangesCount(); i++) {
            var item = read.getObjectRanges(i);
            var object = item.getObject();
            long start = item.getStartRow();
            long stop = item.getStopRow();
            String work = object.getSourceObjectId();
            int ordinal = object.getOrdinal();
            boolean sameWork = work.equals(currentWorkUnit);
            if (!item.hasObject() || !item.getUnknownFields().asMap().isEmpty()
                    || !object.getUnknownFields().asMap().isEmpty()
                    || object.getObjectId().isBlank() || !objects.add(object.getObjectId())
                    || work.isBlank() || ordinal < 0
                    || ordinal >= ArtifactStorageAuthorityContract.MAX_TABULAR_COHORT_OBJECTS
                    || (sameWork ? ordinal != previousOrdinal + 1
                        : !workUnits.add(work) || (i > 0 && ordinal != 0))
                    || object.getOpaqueUri().isBlank() || !object.getEncryptionKeyRef().isEmpty()
                    || !object.getObjectRole().equals("TABULAR_DATA")
                    || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT
                    || object.getRowCount() < 0
                    || !object.hasChecksum() || !object.getChecksum().getUnknownFields().asMap().isEmpty()
                    || object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                    || object.getChecksum().getDigest().size() != SHA256_BYTES
                    || !validStorageIdentity(read, object, candidate)
                    || start < 0 || stop < start || stop > object.getRowCount() || stop - start > expected - rows
                    || (expected == 0 && read.getObjectRangesCount() != 1)
                    || (expected > 0 && (start == stop || (i > 0 && start != 0)
                    || (i + 1 < read.getObjectRangesCount() && stop != object.getRowCount())))) {
                throw new IllegalArgumentException(
                        "Training object range is incomplete, contradictory or not TABULAR_DATA");
            }
            currentWorkUnit = work;
            previousOrdinal = ordinal;
            rows += stop - start;
        }
        if (rows != expected) {
            throw new IllegalArgumentException("Training object ranges do not cover the exact row count");
        }
        objectBytes(read);
    }
}
