package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/** Narrow, credential-free link to the already admitted catalog on the existing private lane. */
@Internal
public final class LanceFinalizationCatalogExchange {
    public static final String PATH = "/v1/internal/lance-finalization-catalog";
    public static final int MAX_FRAME_BYTES = 8192;
    private static final int MAX_CATALOG_BYTES = 2048;

    private LanceFinalizationCatalogExchange() {}

    public record Opened(LanceCompactionFinalCommand locator, String tenant, byte[] canonicalCatalog) {
        public Opened {
            Objects.requireNonNull(locator);
            if (tenant == null || tenant.isBlank() || tenant.length() > 256 || canonicalCatalog == null
                    || canonicalCatalog.length == 0 || canonicalCatalog.length > MAX_CATALOG_BYTES) {
                throw new IllegalArgumentException("Expected bounded original Lance catalog context");
            }
            canonicalCatalog = canonicalCatalog.clone();
        }

        @Override public byte[] canonicalCatalog() { return canonicalCatalog.clone(); }

        /** Only the admitted catalog identity, not its properties or access credentials. */
        public static Opened from(LanceCompactionFinalCommand locator, String tenant, CatalogExecutionBinding catalog)
                throws IOException {
            var reply = new Opened(locator, tenant, catalog.toByteArray());
            reply.reopen(locator);
            return reply;
        }

        /** Reopens only a canonical Lance catalog returned for the same exact task and role. */
        public CatalogExecutionBinding reopen(LanceCompactionFinalCommand expected) throws IOException {
            if (!locator.equals(expected)) throw new IOException("The returned Lance catalog locator differs");
            var catalog = CatalogExecutionBinding.parseFrom(canonicalCatalog);
            if (!Arrays.equals(catalog.toByteArray(), canonicalCatalog) || !catalog.getUnknownFields().asMap().isEmpty()
                    || !ConnectorFormat.LANCE.connectorId().equals(catalog.getConnectorProvider())
                    || catalog.getCatalogName().isBlank() || catalog.getCatalogIncarnationId().isBlank()
                    || catalog.getCatalogRevision() <= 0 || !catalog.hasConfigurationFingerprint()
                    || !catalog.getConfigurationFingerprint().getUnknownFields().asMap().isEmpty()
                    || catalog.getConfigurationFingerprint().getAlgorithm()
                            != org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                    || catalog.getConfigurationFingerprint().getDigest().size() != 32) {
                throw new IOException("The returned original Lance catalog is noncanonical");
            }
            return catalog;
        }
    }
}
