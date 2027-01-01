package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

import java.util.Objects;

/** Catalog, tenant and immutable provider route qualified independently of any data-object or request grant. */
@Internal
public record PaimonOssLogicalReadSource(CatalogExecutionBinding catalog, String tenant,
        String tableRoot, String scopeSha256) {
    public PaimonOssLogicalReadSource {
        Objects.requireNonNull(catalog);
        var root = StorageObjectScope.canonical("oss", tableRoot);
        if (!validCatalog(catalog) || tenant == null || tenant.isBlank() || tenant.length() > 256
                || root.getRawPath().length() <= 1 || tableRoot.endsWith("/")
                || !Sha256Digests.isSha256Hex(scopeSha256)) {
            throw new IllegalArgumentException("Expected exact retained Paimon OSS logical root");
        }
    }

    public boolean matches(SourceCatalogDeployment deployment) {
        return catalog.getCatalogName().equals(deployment.catalog())
                && catalog.getCatalogIncarnationId().equals(deployment.incarnation())
                && catalog.getCatalogRevision() == deployment.revision();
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
