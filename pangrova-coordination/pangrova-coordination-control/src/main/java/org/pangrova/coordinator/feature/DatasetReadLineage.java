package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.governance.api.lineage.ExternalMediaInputReadReceipt;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;

/** Captures the actual input of an admitted direct Dataset read in the original query lineage owner. */
final class DatasetReadLineage {
    private DatasetReadLineage() {}

    /** A bounded physical page reads only its original selected source, not every retained member. */
    static void bindPhysical(QueryStateMachine state, TaskRequest exactRequest) {
        var split = singleSplit(exactRequest);
        bind(state, split.getSourceId(), new SourceSnapshot(split.getConnectorId(), split.getSourceSnapshot()));
    }

    static void bindTensor(QueryStateMachine state, TaskRequest exactRequest) {
        org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract.requireTensorStage(exactRequest);
        var split = exactRequest.getSplits(0);
        bind(state, split.getSourceId(), new SourceSnapshot(split.getConnectorId(), split.getSourceSnapshot()));
    }

    static void bindEmptyTensor(QueryStateMachine state, TaskRequest exactRequest,
            DatasetNativePartitionPlan.PreparedTensor data) {
        if (!data.splits().isEmpty() || exactRequest.getSplitsCount() != 0
                || data.objectBytes() != 0 || exactRequest.getResourceGrant().getObjectStoreReadBytes() != 0
                || exactRequest.hasLanceOssTensorSnapshot()) {
            throw new IllegalArgumentException("Empty tensor lineage requires the sealed zero-roster");
        }
        bind(state, data.sourceId(), new SourceSnapshot(data.publication().getCatalog().getConnectorProvider(),
                Long.toString(data.publication().getVersion())));
    }

    /** History reads one verified immutable stage. The split's base version is only its read anchor. */
    static void bindRetainedHistory(QueryStateMachine state, TaskRequest exactRequest,
            DatasetRealtimeHistoryManifest.Stage stage) {
        var split = singleSplit(exactRequest);
        if (!stage.split().equals(split)) {
            throw new IllegalArgumentException("Retained history lineage differs from its original selected split");
        }
        bind(state, split.getSourceId(), new SourceSnapshot(split.getConnectorId(),
                "realtime-history-stage-v1:" + stage.locator().revisionSha256()));
    }

    /** Keeps original table name and accepted source snapshot; no payload or object URI enters lineage. */
    static void bindRetainedBlob(QueryStateMachine state, TrainingDatasetSourceRetention.RetainedBlobSource blob) {
        bind(state, blob.context().selector().name().toString(),
                new SourceSnapshot(blob.context().deployment().descriptor().provider(),
                        Long.toString(blob.publication().version())));
    }

    private static DataSplit singleSplit(TaskRequest exactRequest) {
        if (exactRequest.getSplitsCount() != 1) {
            throw new IllegalArgumentException("Physical Dataset page requires its single original selected split");
        }
        return exactRequest.getSplits(0);
    }

    /** A materialized range reads the published Dataset itself, not its historical base sources. */
    static void bindMaterialized(QueryStateMachine state, Key key, String manifestSha256) {
        var id = key.id();
        var name = new QualifiedTableName(id.catalogName(), id.schemaName(), id.datasetName());
        // The logical Dataset manifest has no table-format connector. No physical object or URI
        // is part of this lineage; the original stored manifest is the exact read revision.
        bind(state, name.toString(), new SourceSnapshot(null, manifestSha256));
    }

    /** Records proved original media bytes without revealing member names or storage coordinates. */
    static void bindExternalMedia(QueryStateMachine state, Key key, String manifestSha256, String rootSha256,
            List<DatasetExternalMediaWindowBatch.SelectedPart> actual) {
        var id = key.id();
        var name = new QualifiedTableName(id.catalogName(), id.schemaName(), id.datasetName());
        var version = new SourceSnapshot(null, manifestSha256);
        var receipt = externalMediaReceipt(rootSha256, actual);
        state.bindLineageMetadata(new QueryLineageMetadata(List.of(
                new QueryLineageMetadata.Dataset("pangrova", name.toString(), List.of(), version, receipt)),
                List.of()));
    }

    static ExternalMediaInputReadReceipt externalMediaReceipt(String rootSha256,
            List<DatasetExternalMediaWindowBatch.SelectedPart> actual) {
        Sha256Digests.requireSha256(rootSha256, "external media lineage root");
        if (actual.isEmpty() || actual.size() > DatasetExternalMediaWindowBatch.MAX_WINDOWS) {
            throw new IllegalArgumentException("External media lineage requires the actual bounded response");
        }
        var ranges = CanonicalJsonMapper.createArrayNode();
        for (var selected : actual) {
            var part = selected.part();
            Sha256Digests.requireSha256(part.windowSha256(), "proved external media lineage slice");
            ranges.addObject().put("member", selected.memberId()).put("offset", part.offset())
                    .put("length", part.length()).put("sha256", part.windowSha256());
        }
        String selection = Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(ranges));
        return new ExternalMediaInputReadReceipt(rootSha256, selection);
    }

    private static void bind(QueryStateMachine state, String logicalName, SourceSnapshot revision) {
        state.bindLineageMetadata(new QueryLineageMetadata(
                List.of(new QueryLineageMetadata.Dataset("pangrova", logicalName, List.of(), revision)), List.of()));
    }
}
