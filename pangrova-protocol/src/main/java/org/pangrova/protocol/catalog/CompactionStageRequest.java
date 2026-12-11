package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/** Host-only projection of the exact original canonical maintenance Worker request. */
@Internal
public final class CompactionStageRequest {
    private final CatalogExecutionBinding catalogBinding;
    private final SourceTableKey key;
    private final String principal;
    private final SourceCatalogDeployment deployment;
    private final String provider;
    private final String configurationSha256;
    private final CompactionStage.Attempt attempt;
    private final long pageOrdinal;
    private final long deadlineEpochMs;
    private final String attemptSha256;
    private final byte[] canonical;
    private final boolean nativeSort;

    private CompactionStageRequest(TaskRequest request, CompactionStageCodec.Work work) {
        var binding = work.catalog();
        catalogBinding = binding;
        key = new SourceTableKey(request.getSecurity().getTenantId(),
                new SchemaTableName(work.schemaName(), work.tableName()));
        principal = request.getSecurity().getPrincipal();
        deployment = new SourceCatalogDeployment(binding.getCatalogName(),
                binding.getCatalogIncarnationId(), binding.getCatalogRevision());
        provider = binding.getConnectorProvider();
        configurationSha256 = HexFormat.of().formatHex(binding.getConfigurationFingerprint().getDigest()
                .toByteArray());
        attempt = work.attempt();
        pageOrdinal = work.pageOrdinal();
        deadlineEpochMs = request.getDeadlineEpochMs();
        attemptSha256 = Sha256Digests.sha256Hex(CanonicalTaskAdmissionSeals.create(request).getAttempt().toByteArray());
        nativeSort = request.getResourceGrant().hasCompactionNativeSort();
        canonical = request.toByteArray();
    }

    public static CompactionStageRequest admitted(TaskRequest request) {
        CanonicalTaskRequests.validateForAdmission(request);
        return new CompactionStageRequest(request, CompactionStageCodec.decodeTask(request));
    }

    public CatalogExecutionBinding catalogBinding() { return catalogBinding; }
    public SourceTableKey key() { return key; }
    public String principal() { return principal; }
    public SourceCatalogDeployment deployment() { return deployment; }
    public CompactionStage.Attempt attempt() { return attempt; }
    /** Presence in the validated, re-opened original grant; never inferred from a remote peer's URI or flags. */
    public boolean nativeSort() { return nativeSort; }

    public long pageOrdinal() { return pageOrdinal; }
    public long deadlineEpochMs() { return deadlineEpochMs; }
    public String attemptSha256() { return attemptSha256; }

    /** Durable lookup coordinates only; the host reopens issuance for the authenticated Worker independently. */
    public CompactionStageLocator locator() {
        return new CompactionStageLocator(attempt.plan().run().runId(), pageOrdinal, attempt.group().ordinal(),
                attempt.attemptId(), Sha256Digests.sha256Hex(canonical));
    }

    /** No credential or live permission is supplied by this immutable request. */
    public boolean matchesCanonicalBytes(byte[] retained) {
        return Arrays.equals(canonical, retained);
    }

    /** The caller first loads the actual current original deployment under its catalog authority. */
    public void requireDeployment(SourceCatalogDeclaration declaration) {
        Objects.requireNonNull(declaration);
        String fingerprint = HexFormat.of().formatHex(CatalogDeploymentFingerprint.checksum(declaration)
                .getDigest().toByteArray());
        if (!deployment.equals(declaration.deployment()) || !provider.equals(declaration.provider())
                || !configurationSha256.equals(fingerprint)) {
            throw new IllegalArgumentException("Maintenance stage differs from its original catalog deployment");
        }
    }
}
