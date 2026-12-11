package org.pangrova.protocol.catalog;

import java.security.MessageDigest;
import java.util.Locale;
import java.util.List;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceExternalManifestObservationRequest;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;

/** Pure typed observation of immutable external format metadata. No accepted membership or write grant. */
@Internal
public final class LanceExternalManifestCodec {
    public static final int MAX_MANIFEST_BYTES = 8 * 1024 * 1024;
    public static final int MAX_RESULT_BYTES = 1024 * 1024;
    public static final int MAX_PATHS = 4096;
    private static final int MAX_PATH_LENGTH = 2048;

    private LanceExternalManifestCodec() {}

    /** The two official version-path schemes are exact; no version directory walk is needed. */
    public static String manifestPath(long version, boolean inverted) {
        if (version <= 0) throw new IllegalArgumentException("External observation requires a positive version");
        return "_versions/" + (inverted
                ? String.format(Locale.ROOT, "%020d", new java.math.BigInteger(Long.toUnsignedString(~version)))
                : Long.toString(version)) + ".manifest";
    }

    /** Validate the exact selected, bounded immutable schema observation input. */
    public static void requireRequest(LanceExternalManifestObservationRequest request) {
        String path = request.getManifestRelativePath();
        if (!request.getUnknownFields().asMap().isEmpty()
                || !request.hasCatalog() || !request.hasSecurity() || request.getVersion() <= 0
                || request.getSecurity().getTenantId().isBlank() || request.getSecurity().getPrincipal().isBlank()
                || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > MAX_MANIFEST_BYTES || request.getManifestBytes().isEmpty()
                || request.getManifestBytes().size() > request.getMetadataBudgetBytes()
                || !(path.equals(manifestPath(request.getVersion(), false))
                        || path.equals(manifestPath(request.getVersion(), true)))
                || !sameDigest(ProtocolChecksums.sha256(request.getManifestBytes()), request.getManifestSha256())) {
            throw new IllegalArgumentException("External observation requires its exact bounded manifest");
        }
    }

    /** Reserve conservative input/canonical-copy/SDK parse memory against the existing Native node owner. */
    public static long reservedBytes(LanceExternalManifestObservationRequest request) {
        requireRequest(request);
        return Math.addExact(Math.multiplyExact(request.getMetadataBudgetBytes(), 4L), MAX_RESULT_BYTES);
    }

    /** Verify that the parser returned the same exact manifest and its canonical dependency inventory. */
    public static void requireResult(LanceExternalManifestObservationRequest request,
            LanceExternalManifestObservationResult result) {
        requireRequest(request);
        if (!result.getUnknownFields().asMap().isEmpty() || result.getSerializedSize() > MAX_RESULT_BYTES
                || result.getVersion() != request.getVersion() || result.getRowCount() < 0
                || !result.getManifestRelativePath().equals(request.getManifestRelativePath())
                || !sameDigest(result.getManifestSha256(), request.getManifestSha256())
                || !validDigest(result.getPhysicalSchemaSha256()) || result.getRequiredRelativePathsCount() == 0
                || result.getRequiredRelativePathsCount() > MAX_PATHS) {
            throw new IllegalArgumentException("External format observation differs from its exact manifest");
        }
        requireDependencies(result);
    }

    /** Validated format observation for the persistence boundary, without generated protocol types. */
    public static final class Observation {
        private final SourceCatalogDeployment deployment;
        private final String tenant;
        private final long version;
        private final long deadline;
        private final String path;
        private final byte[] manifestSha256;
        private final byte[] schemaSha256;
        private final List<String> requiredPaths;
        private final byte[] encoded;

        private Observation(LanceExternalManifestObservationRequest request,
                LanceExternalManifestObservationResult result) {
            requireResult(request, result);
            var catalog = request.getCatalog();
            deployment = new SourceCatalogDeployment(catalog.getCatalogName(), catalog.getCatalogIncarnationId(),
                    catalog.getCatalogRevision());
            tenant = request.getSecurity().getTenantId();
            version = request.getVersion();
            deadline = request.getDeadlineEpochMs();
            path = request.getManifestRelativePath();
            manifestSha256 = result.getManifestSha256().getDigest().toByteArray();
            schemaSha256 = result.getPhysicalSchemaSha256().getDigest().toByteArray();
            requiredPaths = List.copyOf(result.getRequiredRelativePathsList());
            encoded = result.toByteArray();
        }

        /** Match the original provider-selected bytes, catalog, tenant and immutable selector. */
        public void requireOriginal(SourceCatalogDeployment expected, String expectedTenant, long expectedVersion,
                long expectedDeadline, String expectedPath, byte[] bytes) {
            if (!deployment.equals(expected) || !tenant.equals(expectedTenant) || version != expectedVersion
                    || deadline != expectedDeadline || !path.equals(expectedPath)
                    || !MessageDigest.isEqual(manifestSha256, Sha256Digests.sha256().digest(bytes))) {
                throw new IllegalStateException(
                        "External Native observation differs from its original provider receipt");
            }
        }

        public byte[] manifestSha256() { return manifestSha256.clone(); }
        public byte[] schemaSha256() { return schemaSha256.clone(); }
        public List<String> requiredPaths() { return requiredPaths; }
        public byte[] encoded() { return encoded.clone(); }
    }

    /** Only a successfully checked pair of original wire inputs can produce this neutral observation. */
    public static Observation observed(LanceExternalManifestObservationRequest request,
            LanceExternalManifestObservationResult result) {
        return new Observation(request, result);
    }

    private static void requireDependencies(LanceExternalManifestObservationResult result) {
        boolean manifest = false;
        String prior = "";
        for (String path : result.getRequiredRelativePathsList()) {
            requireRelative(path);
            if (prior.compareTo(path) >= 0 || !(path.equals(result.getManifestRelativePath())
                    || path.startsWith("data/") || path.startsWith("_transactions/"))) {
                throw new IllegalArgumentException("External dependencies require unique canonical order");
            }
            manifest |= path.equals(result.getManifestRelativePath());
            prior = path;
        }
        if (!manifest) throw new IllegalArgumentException("External dependencies lack the observed manifest");
    }

    private static void requireRelative(String path) {
        if (path.isEmpty() || path.length() > MAX_PATH_LENGTH || !path.matches("[A-Za-z0-9/_.=-]+")) {
            throw new IllegalArgumentException("External dependency requires a canonical path");
        }
        for (String part : path.split("/", -1)) {
            if (part.isEmpty() || part.equals(".") || part.equals("..")) {
                throw new IllegalArgumentException("External dependency requires a canonical path");
            }
        }
    }

    private static boolean validDigest(Checksum checksum) {
        return checksum.getUnknownFields().asMap().isEmpty()
                && checksum.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256 && checksum.getDigest().size() == 32;
    }

    private static boolean sameDigest(Checksum left, Checksum right) {
        return validDigest(left) && validDigest(right)
                && MessageDigest.isEqual(left.getDigest().toByteArray(), right.getDigest().toByteArray());
    }
}
