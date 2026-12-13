package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/** Narrow, credential-free link to the already admitted catalog on the existing private lane. */
@Internal
public final class LanceFinalizationCatalogExchange {
    public static final String PATH = "/v1/internal/lance-finalization-catalog";
    public static final int MAX_FRAME_BYTES = 8192;
    public static final int MAX_CONTEXT_FRAME_BYTES = 64 * 1024;
    private static final int MAX_CATALOG_BYTES = 2048;

    private LanceFinalizationCatalogExchange() {}

    /** Original catalog and plan metadata are returned together by the same qualified listener. */
    public record Resolved(Opened catalog, LanceFinalizationPlanContext plan) {
        public Resolved {
            Objects.requireNonNull(catalog);
            Objects.requireNonNull(plan);
        }

        /** Rebuilds the immutable request, still subject to the independently reopened Worker catalog. */
        public LanceFinalizationPlanContext.Expected reopen(LanceCompactionFinalCommand locator) throws IOException {
            return plan.reopen(locator, catalog);
        }
    }

    /** Original finite role assignment and persisted invocation, separate from the canonical journal seal. */
    public record RoleInput(LanceCompactionFinalWorkerLease assignment, SourcePrepareInvocation invocation) {
        public RoleInput {
            Objects.requireNonNull(assignment);
            Objects.requireNonNull(invocation);
            var endpoint = java.net.URI.create(invocation.workerEndpoint());
            if (!"https".equals(endpoint.getScheme()) || endpoint.getHost() == null || endpoint.getPort() <= 0
                    || endpoint.getUserInfo() != null || endpoint.getQuery() != null
                    || endpoint.getFragment() != null) {
                throw new IllegalArgumentException("Lance role input needs its exact private HTTPS endpoint");
            }
        }

        void requireOriginal(LanceCompactionFinalCommand locator) {
            locator.requireOriginal(assignment.role(), invocation);
            if (!assignment.owner().executionId().equals(locator.run().toString())) {
                throw new IllegalArgumentException("Lance role assignment changed the original execution owner");
            }
        }
    }

    public record Opened(LanceCompactionFinalCommand locator, String tenant, byte[] canonicalCatalog,
            RoleInput roleInput) {
        public Opened {
            Objects.requireNonNull(locator);
            Objects.requireNonNull(roleInput).requireOriginal(locator);
            if (tenant == null || tenant.isBlank() || tenant.length() > 256 || canonicalCatalog == null
                    || canonicalCatalog.length == 0 || canonicalCatalog.length > MAX_CATALOG_BYTES) {
                throw new IllegalArgumentException("Expected bounded original Lance catalog context");
            }
            canonicalCatalog = canonicalCatalog.clone();
        }

        @Override public byte[] canonicalCatalog() { return canonicalCatalog.clone(); }

        /** Joins only the original persisted role and catalog identity, never its options. */
        public static Opened from(LanceCompactionFinalCommand locator, String tenant, CatalogExecutionBinding catalog,
                RoleInput input) throws IOException {
            var reply = new Opened(locator, tenant, catalog.toByteArray(), input);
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
