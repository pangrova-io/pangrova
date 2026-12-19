package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease.ArtifactIdentity;
import java.nio.charset.StandardCharsets;

/** Exposes the actual Coordinator planning statement to the independent release replay. */
public final class ExternalIcebergPlanningFixture {
    public static final int FOOTER_BYTES = 256 * 1024;
    private static final long DECLARATION_BYTES = 1024 * 1024;
    private static final long PLANNING_BYTES = 8 * 1024 * 1024;

    private ExternalIcebergPlanningFixture() {}

    public static String cohort(ExternalIcebergReadSnapshot original, ArtifactIdentity artifact) {
        var fingerprint = Sha256Digests.sha256Hex((artifact.serviceArtifactSha256() + ":"
                + artifact.loaderClosureSha256()).getBytes(StandardCharsets.US_ASCII));
        return TrustedExternalIcebergReadPlanning.cohort(original, fingerprint,
                new TrustedExternalIcebergReadPlanning.Budget(DECLARATION_BYTES, PLANNING_BYTES, FOOTER_BYTES));
    }
}
