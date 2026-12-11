package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HashSet;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Set;

/** Independent release cohort for the existing ordinary exact fixed-PK logical read, not storage authority. */
@Internal
public record PaimonOssLogicalReadQualification(Set<String> cohorts, String acceptanceSha256,
        String nativeInventorySha256) {
    public static final int MAX_COHORTS = 32;
    private static final String PREFIX = "PAIMON211:OSS:FIXED_PK_LOGICAL_V1:";

    public PaimonOssLogicalReadQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > MAX_COHORTS
                || cohorts.stream().anyMatch(key -> !key.startsWith(PREFIX)
                        || !Sha256Digests.isSha256Hex(key.substring(PREFIX.length())))
                || !Sha256Digests.isSha256Hex(acceptanceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected exact independent Paimon OSS logical release");
        }
    }

    /** Catalog, tenant and immutable provider route qualified independently of any data-object or request grant. */
    public record Source(CatalogExecutionBinding catalog, String tenant, String tableRoot, String scopeSha256) {
        public Source {
            Objects.requireNonNull(catalog);
            var root = StorageObjectScope.canonical("oss", tableRoot);
            if (!validCatalog(catalog) || tenant == null || tenant.isBlank() || tenant.length() > 256
                    || root.getRawPath().length() <= 1 || tableRoot.endsWith("/")
                    || !Sha256Digests.isSha256Hex(scopeSha256)) {
                throw new IllegalArgumentException("Expected exact retained Paimon OSS logical root");
            }
        }

        private static boolean validCatalog(CatalogExecutionBinding catalog) {
            var checksum = catalog.getConfigurationFingerprint();
            return catalog.getConnectorProvider().equals("paimon") && !catalog.getCatalogName().isBlank()
                    && !catalog.getCatalogIncarnationId().isBlank() && catalog.getCatalogRevision() > 0
                    && catalog.getUnknownFields().asMap().isEmpty()
                    && checksum.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256
                    && checksum.getDigest().size() == 32 && checksum.getUnknownFields().asMap().isEmpty();
        }
    }

    public boolean supports(Source source, WorkerExecutionIdentity worker) {
        return worker != null && cohorts.contains(cohort(source, worker));
    }

    /** The accepted inventory is compared to the actual installed Native/registered Worker inventory. */
    public void requireInventory(CapabilityInventory inventory) {
        CapabilityInventoryCodec.validate(inventory);
        if (!inventoryMatches(inventory)) {
            throw new IllegalStateException("Paimon OSS logical acceptance belongs to another Native release");
        }
    }

    /** Matches an already registered immutable inventory; a nonmatching Worker is not selected. */
    public boolean inventoryMatches(CapabilityInventory inventory) {
        return inventory != null && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(inventory.toByteArray()));
    }

    /** Canonical token signed by the independent release acceptance authority, never by a query or Worker. */
    public static String cohort(Source source, WorkerExecutionIdentity worker) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-oss-logical-read-cohort-v1");
        Sha256Digests.updateUtf8Frame(digest, source.catalog().getCatalogName());
        Sha256Digests.updateUtf8Frame(digest, source.catalog().getCatalogIncarnationId());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(source.catalog().getCatalogRevision()));
        Sha256Digests.updateUtf8Frame(digest, HexFormat.of().formatHex(
                source.catalog().getConfigurationFingerprint().getDigest().toByteArray()));
        Sha256Digests.updateUtf8Frame(digest, source.tenant());
        Sha256Digests.updateUtf8Frame(digest, source.tableRoot());
        Sha256Digests.updateUtf8Frame(digest, source.scopeSha256());
        Sha256Digests.updateUtf8Frame(digest, worker.admissionDomainId());
        Sha256Digests.updateUtf8Frame(digest, worker.incarnationId());
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }

    /** Recognizes the existing complete exact logical shape, without admitting a reader or a Worker. */
    public static boolean isCandidate(DataSplit split) {
        return split.hasPaimonExactTableRoot() && ExactSourceReadContract.isPaimonLogicalRead(split)
                && split.getExactSourceRevision().getProvider() == ExactObjectRevisionRef.Provider.PROVIDER_OSS;
    }

    public static boolean containsCandidate(TaskRequest task) {
        return task.getSplitsList().stream().anyMatch(PaimonOssLogicalReadQualification::isCandidate);
    }

    public static Source source(DataSplit split, String tenant) {
        if (!isCandidate(split)) throw unsupported();
        var primary = ExactSourceReadContract.require(split);
        return new Source(split.getCatalog(), tenant, split.getPaimonExactTableRoot(), primary.scopeSha256());
    }

    /** One original logical read covers one retained root and every exact member within the already granted budget. */
    public static Source requireTask(TaskRequest task) {
        requireRead(task);
        var tenant = task.getSecurity().getTenantId();
        var origin = source(task.getSplits(0), tenant);
        long maximum = task.getResourceGrant().getObjectStoreReadBytes();
        long bytes = 0;
        var seen = new HashSet<ExactObjectRevision>();
        for (var split : task.getSplitsList()) {
            if (!origin.equals(source(split, tenant))) throw unsupported();
            for (var member : ExactSourceReadContract.memberRevisions(split)) {
                if (member.provider() != StorageType.OSS || !origin.scopeSha256().equals(member.scopeSha256())) {
                    throw unsupported();
                }
                if (seen.add(member)) {
                    bytes = Math.addExact(bytes, member.sizeBytes());
                    if (bytes > maximum) throw unsupported();
                }
            }
        }
        return origin;
    }

    private static void requireRead(TaskRequest task) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() == 0
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getResourceGrant().getObjectStoreReadBytes() <= 0) {
            throw unsupported();
        }
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Expected one qualified original Paimon OSS logical read cohort");
    }
}
