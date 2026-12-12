package org.pangrova.protocol.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HashSet;
import java.util.Objects;

/** Original source identity, split shape and aggregate object budget for fixed-PK logical reads on OSS. */
@Internal
public final class PaimonOssLogicalReadContract {
    private PaimonOssLogicalReadContract() {}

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

    /** Recognizes the existing complete exact logical shape, without admitting a reader or a Worker. */
    public static boolean isCandidate(DataSplit split) {
        return split.hasPaimonExactTableRoot() && ExactSourceReadContract.isPaimonLogicalRead(split)
                && split.getExactSourceRevision().getProvider() == ExactObjectRevisionRef.Provider.PROVIDER_OSS;
    }

    public static boolean containsCandidate(TaskRequest task) {
        return task.getSplitsList().stream().anyMatch(PaimonOssLogicalReadContract::isCandidate);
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
