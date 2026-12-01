package org.pangrova.protocol.index;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;

import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Private equivalence proof for one complete Native index source input.
 *
 * <p>Each input must be selected and retained by its existing source owner; a
 * match is not a retention acquisition, publication, reuse reservation or GC
 * permission. The first cohort is an exact Iceberg whole-Parquet data object
 * without dependent deletes. Missing version evidence, changed visibility,
 * incompatible writer/input schema, or non-forward lineage never qualifies.</p>
 */
@Internal
public final class NativeIndexSourceReadEquivalence {
    private NativeIndexSourceReadEquivalence() {}

    public record Input(IndexDescriptor index, ArtifactFormatRef format,
                        ConnectorReadSelection selection, DataSplit split) {
        public Input {
            Objects.requireNonNull(index, "index");
            Objects.requireNonNull(format, "format");
            Objects.requireNonNull(selection, "selection");
            Objects.requireNonNull(split, "split");
        }
    }

    public enum Result {
        EQUIVALENT_RETAINED_INPUT,
        NON_FORWARD_SNAPSHOT,
        INDEX_CONTRACT_CHANGED,
        SOURCE_SELECTION_UNQUALIFIED,
        SELECTED_SCHEMA_CHANGED,
        ROW_VISIBILITY_UNQUALIFIED,
        SOURCE_REVISION_UNQUALIFIED,
        SOURCE_READ_CHANGED
    }

    /** Compares two independently selected inputs and a connector-proven forward relation. */
    public static Result compare(Input previous, Input target, SnapshotRelation relation) {
        Objects.requireNonNull(previous, "previous");
        Objects.requireNonNull(target, "target");
        if (relation != SnapshotRelation.LEFT_ANCESTOR) {
            return Result.NON_FORWARD_SNAPSHOT;
        }
        if (!sameIndexContract(previous, target)) {
            return Result.INDEX_CONTRACT_CHANGED;
        }
        if (!qualifiedSelection(previous) || !qualifiedSelection(target)
                || previous.split().getSourceSnapshot().equals(target.split().getSourceSnapshot())) {
            return Result.SOURCE_SELECTION_UNQUALIFIED;
        }
        if (!previous.selection().schemaIdentity().orElseThrow().equals(
                target.selection().schemaIdentity().orElseThrow())) {
            return Result.SELECTED_SCHEMA_CHANGED;
        }
        if (!unfilteredWholeIceberg(previous.split()) || !unfilteredWholeIceberg(target.split())) {
            return Result.ROW_VISIBILITY_UNQUALIFIED;
        }
        try {
            // Parse the existing canonical receipt; neither infer a version
            // from a path nor claim to acquire its storage authority.
            var priorReceipt = ExactSourceReadContract.require(previous.split());
            var targetReceipt = ExactSourceReadContract.require(target.split());
            if (!priorReceipt.equals(targetReceipt)) {
                return Result.SOURCE_READ_CHANGED;
            }
        } catch (IllegalArgumentException unqualified) {
            return Result.SOURCE_REVISION_UNQUALIFIED;
        }
        // Only the selected logical snapshot fields and the derived split
        // ID may vary. All other typed read evidence (including catalog
        // deployment, provider receipt, partition values, range, sequence,
        // spec and inline schema mapping) must match exactly.
        return normalized(previous.split()).equals(normalized(target.split()))
                ? Result.EQUIVALENT_RETAINED_INPUT : Result.SOURCE_READ_CHANGED;
    }

    private static boolean sameIndexContract(Input previous, Input target) {
        var base = previous.index();
        var next = target.index();
        if (!base.indexId().equals(next.indexId()) || !base.tenantId().equals(next.tenantId())
                || !base.catalogName().equals(next.catalogName())
                || !base.schemaName().equals(next.schemaName())
                || !base.tableName().equals(next.tableName())
                || base.indexType() != next.indexType() || base.columnNames().size() != 1
                || !base.columnNames().equals(next.columnNames())
                || !base.properties().equals(next.properties())
                || !previous.format().equals(target.format())
                || !IndexSchemaFingerprint.isCurrent(base.sourceSchemaFingerprint())) {
            return false;
        }
        try {
            return expectedFormat(base).equals(previous.format());
        } catch (IllegalArgumentException unsupported) {
            return false;
        }
    }

    private static ArtifactFormatRef expectedFormat(IndexDescriptor index) {
        if (index.indexType() == IndexType.VECTOR) {
            return BuiltInCapabilityCatalog.vectorArtifactFormat(index.properties().getOrDefault("algorithm", "HNSW"));
        }
        if (index.indexType() == IndexType.INVERTED
                && "BM25".equals(index.properties().getOrDefault("algorithm", "BM25").trim().toUpperCase(Locale.ROOT))
                && "standard-v1".equals(index.properties().getOrDefault("analyzer", "standard-v1")
                        .trim().toLowerCase(Locale.ROOT))) {
            return BuiltInCapabilityCatalog.bm25ArtifactFormat();
        }
        throw new IllegalArgumentException("Index has no qualified Native source format");
    }

    private static boolean qualifiedSelection(Input input) {
        var index = input.index();
        var selection = input.selection();
        var split = input.split();
        if (selection.state() != ReadSnapshotState.SNAPSHOT || selection.handle().incrementalRange().isPresent()
                || selection.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || selection.schemaIdentity().isEmpty()
                || !selection.declaration().metadata().table().equals(new SchemaTableName(
                        index.schemaName(), index.tableName()))
                || !split.getSourceId().equals(new QualifiedTableName(
                        index.catalogName(), index.schemaName(), index.tableName()).toString())
                || !split.getSourceSnapshot().equals(Long.toString(selection.snapshotId().orElseThrow()))
                || !split.getSourceSnapshot().equals(index.buildSnapshotId())
                || !split.hasCatalog() || !split.getCatalog().getCatalogName().equals(index.catalogName())) {
            return false;
        }
        ConnectorReadSchemaIdentity schema = selection.schemaIdentity().orElseThrow();
        if (!"iceberg".equalsIgnoreCase(schema.tableIdentity().format())
                || schema.stability() != FieldIdStability.NON_REUSABLE_NAMESPACE) {
            return false;
        }
        return qualifiedProjection(index, schema);
    }

    private static boolean qualifiedProjection(IndexDescriptor index, ConnectorReadSchemaIdentity schema) {
        try {
            var column = IndexSchemaFingerprint.resolveExactColumn(index.columnNames().get(0), schema.fields());
            boolean qualifiedType = index.indexType() == IndexType.INVERTED
                    ? column.type() == PangrovaType.VARCHAR
                    : column.parameterizedType() instanceof VectorType vector
                            && vector.elementType() == VectorElementType.FLOAT;
            return qualifiedType && IndexSchemaFingerprint.of(index.columnNames(), schema.fields())
                    .equals(index.sourceSchemaFingerprint());
        } catch (IllegalArgumentException changed) {
            return false;
        }
    }

    private static boolean unfilteredWholeIceberg(DataSplit split) {
        if (!"iceberg".equals(split.getConnectorId()) || !split.hasFileDetail()
                || containsUnknownFields(split)) {
            return false;
        }
        FileSplitDetail detail = split.getFileDetail();
        return detail.hasIceberg() && detail.getIceberg().getDeleteFilesCount() == 0
                && !detail.hasSplitConstraint() && detail.getRequiredSubfieldsCount() == 0;
    }

    private static DataSplit normalized(DataSplit split) {
        var detail = split.getFileDetail();
        return split.toBuilder().clearSplitId().clearSourceSnapshot()
                .setFileDetail(detail.toBuilder().setIceberg(
                        detail.getIceberg().toBuilder().clearSnapshotId().clearReadMode())).build();
    }

    private static boolean containsUnknownFields(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            return true;
        }
        for (var entry : message.getAllFields().entrySet()) {
            if (entry.getKey().getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            if (entry.getKey().isRepeated()) {
                for (Object value : (List<?>) entry.getValue()) {
                    if (containsUnknownFields((Message) value)) {
                        return true;
                    }
                }
            } else if (containsUnknownFields((Message) entry.getValue())) {
                return true;
            }
        }
        return false;
    }
}
