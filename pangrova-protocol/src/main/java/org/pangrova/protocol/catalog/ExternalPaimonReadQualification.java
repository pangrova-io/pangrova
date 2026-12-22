package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Set;

/** Independently signed external APPEND read. This conveys neither placement nor storage authority. */
@Internal
public record ExternalPaimonReadQualification(ExternalPaimonReadSnapshot selected,
        WorkerExecutionIdentity worker, String nativeInventorySha256) {
    /** A single fixed deployment, original Worker and bounded OSS inventory. */
    public record Report(ExternalPaimonReadSnapshot.Inventory inventory, String domain, String incarnation) {}

    public ExternalPaimonReadQualification {
        Objects.requireNonNull(selected);
        Objects.requireNonNull(worker);
        if (!Sha256Digests.isSha256Hex(nativeInventorySha256)) throw invalid();
    }

    /** Parse only the bounded report retained after verification of the independent read signature. */
    public static ExternalPaimonReadQualification decode(byte[] report, Set<String> cohorts,
            String expected, String nativeInventory) {
        if (report.length > 1024 * 1024 || !Sha256Digests.matchesSha256(report, expected)
                || !cohorts.equals(Set.of("PAIMON:EXTERNAL_V161_READ_V1:" + expected))) throw invalid();
        try {
            var body = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).readValue(report, Report.class);
            return new ExternalPaimonReadQualification(new ExternalPaimonReadSnapshot(body.inventory(), expected),
                    new WorkerExecutionIdentity(body.domain(), body.incarnation()), nativeInventory);
        } catch (IOException failed) {
            throw new IllegalArgumentException("Invalid external Paimon read report", failed);
        }
    }

    public boolean inventoryMatches(CapabilityInventory inventory) {
        return inventory != null && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.matchesSha256(inventory.toByteArray(), nativeInventorySha256);
    }

    /** Check the immutable wire before consulting an independently signed release. */
    public static DataSplit requireShape(TaskRequest task) {
        long budget = task.getResourceGrant().getObjectStoreReadBytes();
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() == 0
                || task.getSplitsCount() > ExternalPaimonReadSnapshot.MAX_MEMBERS
                || task.hasWorkerLocalCopyInput() || task.hasCopySourceStagingCommandSha256()
                || task.hasCdcIngest() || task.hasCompactionStage() || task.getExecutionOptions().hasWrite()
                || task.getOperatorBindingsCount() != 0 || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getSecurity().getTenantId().isBlank() || task.getSecurity().getPrincipal().isBlank()) {
            throw invalid();
        }
        var source = task.getSplits(0);
        var paths = new HashSet<String>();
        for (var split : task.getSplitsList()) {
            var revision = ExactSourceReadContract.inspectExternalPaimon(split);
            if (!source.getCatalog().equals(split.getCatalog()) || !paths.add(split.getOpaqueLocation())
                    || !source.getSourceId().equals(split.getSourceId())
                    || !source.getPaimonExactTableRoot().equals(split.getPaimonExactTableRoot())
                    || !source.getSourceSnapshot().equals(split.getSourceSnapshot())
                    || !source.getExternalPaimonRead().equals(split.getExternalPaimonRead())
                    || budget < revision.sizeBytes()) throw invalid();
            budget -= revision.sizeBytes();
        }
        return source;
    }

    /** Only the signed original incarnation may read a subset of the selected DATA objects. */
    public DataSplit requireTask(TaskRequest task, WorkerExecutionIdentity current) {
        var source = requireShape(task);
        var marker = source.getExternalPaimonRead();
        var inventory = selected.inventory();
        if (!worker.equals(current) || !current.toProto().equals(task.getAttempt().getWorkerExecutionIdentity())
                || !inventory.key().tenant().equals(task.getSecurity().getTenantId())
                || !inventory.table().toString().equals(source.getSourceId())
                || !Long.toString(inventory.snapshot()).equals(source.getSourceSnapshot())
                || !inventory.tableRoot().equals(source.getPaimonExactTableRoot())
                || !inventory.externalRoot().equals(marker.getExternalRoot())
                || !inventory.registrationId().equals(marker.getRegistrationId())
                || !Sha256Digests.matchesSha256(source.getCatalog().toByteArray(), inventory.catalogSha256())
                || !inventory.registrationSha256().equals(HexFormat.of().formatHex(
                        marker.getRegistrationSha256().toByteArray()))
                || !selected.closureSha256().equals(HexFormat.of().formatHex(
                        marker.getClosureSha256().toByteArray()))) {
            throw invalid();
        }
        for (var split : task.getSplitsList()) {
            var revision = ExactSourceReadContract.inspectExternalPaimon(split);
            if (inventory.data().stream().noneMatch(receipt -> receipt.uri().equals(split.getOpaqueLocation())
                    && receipt.revision().equals(revision))) {
                throw invalid();
            }
        }
        return source;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Expected the independently qualified original external Paimon OSS read");
    }
}
