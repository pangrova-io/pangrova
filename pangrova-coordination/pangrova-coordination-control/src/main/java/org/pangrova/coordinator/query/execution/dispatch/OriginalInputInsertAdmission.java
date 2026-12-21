package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.MediaSelection;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import org.pangrova.protocol.catalog.OriginalRetainedFile;

import java.util.Objects;
import java.util.Optional;

/** An internal server-authored first write with one exact target and bounded original producer grant. */
@Internal
public record OriginalInputInsertAdmission(String executionId, String tenantId,
        QualifiedTableName target, NativeOriginalInputLimits limits,
        Optional<MediaSelection> mediaCell, Optional<OriginalArrowRetainedMediaInput> resolvedMedia,
        Optional<OriginalRetainedFile> resolvedFile) {
    public OriginalInputInsertAdmission(String executionId, String tenantId,
            QualifiedTableName target, NativeOriginalInputLimits limits,
            Optional<MediaSelection> mediaCell, Optional<OriginalArrowRetainedMediaInput> resolvedMedia) {
        this(executionId, tenantId, target, limits, mediaCell, resolvedMedia, Optional.empty());
    }

    public OriginalInputInsertAdmission(String executionId, String tenantId,
            QualifiedTableName target, NativeOriginalInputLimits limits) {
        this(executionId, tenantId, target, limits, Optional.empty(), Optional.empty());
    }

    /** An explicit private cell request still requires the actual current host SELECT and hold. */
    public OriginalInputInsertAdmission(String executionId, String tenantId,
            QualifiedTableName target, NativeOriginalInputLimits limits, MediaSelection mediaCell) {
        this(executionId, tenantId, target, limits, Optional.of(mediaCell), Optional.empty());
    }
    public OriginalInputInsertAdmission {
        if (executionId == null || executionId.isBlank() || tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("Original input admission requires its exact query and tenant");
        }
        Objects.requireNonNull(target);
        Objects.requireNonNull(limits);
        Objects.requireNonNull(mediaCell);
        Objects.requireNonNull(resolvedMedia);
        if (resolvedFile.isPresent()) {
            var file = resolvedFile.orElseThrow();
            if (mediaCell.isPresent() || resolvedMedia.isPresent() || limits.maximumRows() != 1
                    || !file.executionId().equals(executionId) || !file.snapshot().tenant().equals(tenantId)
                    || target.equals(file.source())) {
                throw new IllegalArgumentException("Retained FILE requires its own singleton source and owner");
            }
        }
        if (mediaCell.isPresent() && limits.maximumRows() != 1) {
            throw new IllegalArgumentException("Original retained media requires its singleton current execution");
        }
        if (resolvedMedia.isPresent()) {
            var input = resolvedMedia.orElseThrow();
            var selected = input.getSelection();
            var actual = new RetainedMediaCell(selected.getFieldName(), selected.getPartitionId(),
                    selected.getPhysicalOffset(), selected.getStableRowId(), selected.getFieldId(),
                    input.getRangeOffset(), input.getRangeLength());
            var requested = mediaCell.orElseThrow(() -> new IllegalArgumentException("Missing media selection"));
            boolean matches = requested instanceof BlobSlice slice
                    ? slice.externalReference() == input.getExternalReference()
                            && slice.resolve(selected, input.getOriginalPlan()).filter(actual::equals).isPresent()
                    : !input.getExternalReference() && requested.equals(actual);
            if (!matches || !actual.column().equals(input.getDestinationColumn())
                    || !executionId.equals(input.getExecutionId())
                    || !tenantId.equals(selected.getAcceptedSnapshot().getTenantId())) {
                throw new IllegalArgumentException("Resolved media differs from the admitted cell or write owner");
            }
        }
    }

    /** Called only after the live execution has resolved the original exact source. */
    public OriginalInputInsertAdmission withResolvedFile(OriginalRetainedFile file) {
        if (resolvedFile.isPresent()) throw new IllegalStateException("FILE input is already selected");
        return new OriginalInputInsertAdmission(executionId, tenantId, target, limits,
                mediaCell, resolvedMedia, Optional.of(file));
    }

    /** The Coordinator supplies the actual resolved receipt only after original SELECT authorization. */
    public OriginalInputInsertAdmission withResolvedMedia(OriginalArrowRetainedMediaInput media) {
        if (mediaCell.isEmpty() || resolvedMedia.isPresent()) {
            throw new IllegalStateException("Original media input is not awaiting its real source resolution");
        }
        return new OriginalInputInsertAdmission(executionId, tenantId, target, limits,
                mediaCell, Optional.of(media));
    }

    /** Reconfirm the protected plan's ordinary target after query/tenant admission. */
    public void require(QuerySession session, QualifiedTableName actual, String writeMode,
            java.util.List<String> partitions) {
        requireTarget(session, actual, writeMode, partitions);
        if (mediaCell.isPresent() != resolvedMedia.isPresent()) {
            throw new IllegalArgumentException("Original input requires its resolved media selection");
        }
    }

    /** Check the compiled target before taking a retained source hold or reading its bytes. */
    public void requireTarget(QuerySession session, QualifiedTableName actual, String writeMode,
            java.util.List<String> partitions) {
        if (!executionId.equals(session.queryId()) || !tenantId.equals(session.tenantId())
                || !target.equals(actual) || !"INSERT".equals(writeMode) || !partitions.isEmpty()
                || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()) {
            throw new IllegalArgumentException("Original input requires its admitted plain INSERT");
        }
    }
}
