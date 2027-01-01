package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.metastore.client.StageImportAuthorityClient.Head;
import org.pangrova.metastore.client.StageImportAuthorityClient.Stored;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.DiscoveryFailure;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;

import java.util.ArrayList;
import java.util.Optional;

/** HEAD results belong to the same ordered prefix after recovery. Only a durable seal forms a manifest. */
final class MetaStageImportProgress {
    private MetaStageImportProgress() {}

    static Job job(Submission original, Stored row, boolean cancelled) {
        var paths = original.relativePaths();
        if (row.discovered().size() > paths.size()
                || row.rejected() != null && row.discovered().size() == paths.size()) {
            throw new IllegalStateException("Stage discovery exceeds the original selection");
        }
        var sources = new ArrayList<StageImportManifest.Source>();
        for (var head : row.discovered()) {
            var source = new StageImportManifest.Source(paths.get(sources.size()), head.version(),
                    head.etag(), head.size());
            if (!original.matchesExpectedSource(source)) {
                throw new IllegalStateException("Stage HEAD differs from its exact selection");
            }
            sources.add(source);
        }
        var rejection = row.rejected() == null ? null
                : rejection(original, paths.get(sources.size()), row.rejected());
        var sealed = Optional.ofNullable(row.sealedAt()).map(at -> original.manifest(at, sources));
        var child = row.publication().child();
        if (child != null && (sealed.isEmpty()
                || !org.pangrova.file.api.importing.StageImportRows.childExecutionId(original.importId())
                        .equals(child.getExecutionId()))) {
            throw new IllegalStateException("Stage child changed");
        }
        Optional<StageImportTerminal> terminal = Optional.empty();
        if (row.aborted() || row.publication().stopped()) terminal = Optional.of(StageImportTerminal.ABORTED);
        if (child != null && child.getPublished()) terminal = Optional.of(StageImportTerminal.PUBLISHED);
        return new Job(original, sources, sealed, cancelled, child != null && child.getStarted(), terminal, rejection);
    }

    private static DiscoveryFailure rejection(Submission original, String path, Head head) {
        if (head.version() == null) {
            return new DiscoveryFailure(path, StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE);
        }
        var expected = original.expectation(path).orElseThrow();
        if (!head.version().equals(expected.immutableVersionId())) {
            return new DiscoveryFailure(path, StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED);
        }
        if (head.size() != expected.sizeBytes()) {
            return new DiscoveryFailure(path, StageDiscoveryFailureCode.STAGE_SOURCE_SIZE_MISMATCH);
        }
        throw new IllegalStateException("Stage rejection has no mismatched expectation");
    }
}
