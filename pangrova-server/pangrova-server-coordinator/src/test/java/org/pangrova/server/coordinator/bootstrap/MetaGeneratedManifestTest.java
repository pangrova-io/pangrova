package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.publication.GenerationManifest;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaGeneratedManifestTest {
    private static final Instant AT = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void nativePairsCountSourceRowsOnceAndBindBothOriginalRevisions() {
        var values = output("GENERATED_VALUES", 0, 3, "v1", "object");
        var locators = output("ROW_LOCATORS", 1, 3, "v2", "object");
        var first = manifest(List.of(values, locators));
        var reversed = manifest(List.of(locators, values));
        assertThat(first).isEqualTo(reversed);
        assertThat(first.objectCount()).isEqualTo(2);
        assertThat(first.rowCount()).isEqualTo(3);
        assertThat(first.totalBytes()).isEqualTo(40);
        assertThat(first.manifestSha256()).isNotEqualTo(manifest(List.of(values,
                output("ROW_LOCATORS", 1, 3, "another-version", "object"))).manifestSha256());
        assertThat(MetaGeneratedManifest.ordered(List.of(locators, values))).containsExactly(values, locators);
    }

    @Test
    void missingDuplicateForeignSourceAndUnequalPairsCannotPublish() {
        var values = output("GENERATED_VALUES", 0, 3, "v1", "object");
        assertThatThrownBy(() -> manifest(List.of(values))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> manifest(List.of(values, values))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> manifest(List.of(values, output("ROW_LOCATORS", 1, 2, "v2", "object"))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> manifest(List.of(values, output("ROW_LOCATORS", 1, 3, "v2", "other"))))
                .isInstanceOf(IllegalStateException.class);
    }

    private static GenerationOutput output(String role, int ordinal, long rows, String version, String source) {
        return new GenerationOutput("member-" + ordinal, "s3://bucket/member-" + ordinal, role, source,
                ordinal, GenerationOutputScope.SOURCE_OBJECT, 20, rows, "a".repeat(64), "", version);
    }

    private static GenerationManifest manifest(List<GenerationOutput> pair) {
        var job = new GenerationJob("tenant", "job", "artifact", GenerationOutputTypeIds.GENERATED_COLUMN_VALUES,
                "generation", "table", "snapshot", GenerationExecutionKind.BUILD,
                GenerationDependencySet.sourceSnapshot("table", "snapshot"), GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS,
                "s3://bucket/staging", "pangrova.generated-values.segment", 1, 0, "b".repeat(64), "native", "", "job",
                1, 0, GenerationJobState.QUEUED, 0, AT, AT, AT);
        byte[] report = {1};
        var split = new GenerationSplit("object", "AQ==", Sha256Digests.sha256Hex(report));
        var page = new GenerationPage("job", "page", 0, 0, 0, GenerationPageKind.SOURCE_MAP,
                List.of(split), List.of(), 3);
        var anchor = new ExecutionAnchor(new GenerationJobKey("tenant", "job").executionId(), "owner",
                "process", 1, AT, AT.plusSeconds(30));
        var lease = new GenerationLease("tenant", "job", "page", 0, 0, 0, page.kind(), page.splits(),
                List.of(), 0, 1, "owner", 1, anchor.expiresAt(), anchor);
        var receipt = new GenerationPageCompletion("tenant", "job", "page", 1, 1, report,
                Sha256Digests.sha256Hex(report), pair, AT.plusSeconds(1), GenerationExecutionOwner.from(anchor));
        return MetaGeneratedManifest.prepare(job, List.of(page), List.of(new MetaTabularManifest.Completed(lease, receipt)),
                AT.plusSeconds(2));
    }
}
