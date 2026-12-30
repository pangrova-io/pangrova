package org.pangrova.server.coordinator.bootstrap.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier.VerifiedCurrentCatalog;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongConsumer;

/** Original business catalog descriptor materialization from the selected
 * Meta compact record and its immutable original config. No provider
 * credentials are placed in the Meta compact record, and no live DAO lookup.
 */
final class CatalogDescriptorMaterializer {
    private static final int CONFIG_FORMAT = 1;
    private static final int MAX_CONFIG_BYTES = 4 * 1024 * 1024;

    private CatalogDescriptorMaterializer() {}

    /** Fixed canonical route fields; ConnectorStorageContract map iteration is not a wire order. */
    private record CatalogStorageContractFrame(String provider, int revision, RoutePolicy s3, RoutePolicy oss,
            RoutePolicy other) {
        private CatalogStorageContractFrame {
            if (provider == null || provider.isBlank() || revision <= 0 || s3 == null || oss == null || other == null) {
                throw new IllegalArgumentException("Invalid immutable original storage contract");
            }
        }

        static CatalogStorageContractFrame fromOriginal(ConnectorStorageContract original) {
            return original == null ? null : new CatalogStorageContractFrame(original.provider(), original.revision(),
                    original.routes().get(WarehouseRoute.S3), original.routes().get(WarehouseRoute.OSS),
                    original.routes().get(WarehouseRoute.OTHER));
        }

        ConnectorStorageContract original() {
            return new ConnectorStorageContract(provider, revision, Map.of(WarehouseRoute.S3, s3,
                    WarehouseRoute.OSS, oss, WarehouseRoute.OTHER, other));
        }
    }

    /** Exact immutable original unresolved config payload; never resolves secrets. */
    private record CatalogConfigurationFrame(int formatVersion, String catalogName, String catalogIncarnation,
            long descriptorRevision, CatalogType catalogType, String provider, CatalogState state,
            CatalogDeploymentUse deploymentUse, List<String> allowedTenants,
            CatalogStorageContractFrame storageContract, Map<String, String> properties, String comment) {
        private CatalogConfigurationFrame {
            if (formatVersion != CONFIG_FORMAT || catalogName == null || catalogName.isBlank()
                    || catalogIncarnation == null || catalogIncarnation.isBlank() || descriptorRevision <= 0
                    || catalogType == null || provider == null || state == null || deploymentUse == null
                    || allowedTenants == null || properties == null || comment == null
                    || properties.entrySet().stream().anyMatch(e -> e.getKey() == null || e.getValue() == null)) {
                throw new IllegalArgumentException("Invalid immutable catalog config");
            }
            properties = Collections.unmodifiableMap(new TreeMap<>(properties));
            var sorted = allowedTenants.stream().distinct().sorted((a, b) -> Arrays.compareUnsigned(
                    a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8))).toList();
            if (!sorted.equals(allowedTenants)) {
                throw new IllegalArgumentException("Catalog tenant roster is not canonical");
            }
            allowedTenants = List.copyOf(allowedTenants);
        }
    }

    /** Canonical original declaration snapshot for the single reserved config writer. */
    static byte[] encode(CatalogDescriptor descriptor) throws IOException {
        var frame = new CatalogConfigurationFrame(CONFIG_FORMAT, descriptor.name(), descriptor.incarnationId(),
                descriptor.revision(), descriptor.type(), descriptor.provider(), descriptor.state(),
                descriptor.deploymentUse(),
                tenants(descriptor),
                CatalogStorageContractFrame.fromOriginal(descriptor.storageContract()), descriptor.properties(),
                descriptor.comment());
        byte[] bytes = CanonicalJsonMapper.writeValueAsBytes(frame);
        if (bytes.length == 0 || bytes.length > MAX_CONFIG_BYTES) {
            throw new IOException("Immutable original catalog config exceeds bound");
        }
        return bytes;
    }

    static List<String> tenants(CatalogDescriptor descriptor) {
        return descriptor.allowedTenants().stream().sorted((a, b) -> Arrays.compareUnsigned(
                        a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8))).toList();
    }

    /** Same original unresolved-deployment fingerprint used by connector/task authorization. */
    static String fingerprint(CatalogDescriptor descriptor) {
        return HexFormat.of().formatHex(CatalogDeploymentFingerprint.checksum(descriptor.sourceDeclaration())
                .getDigest().toByteArray());
    }

    /**
     * Original provider route/accessor are selected by the trusted Coordinator
     * host, not by the wire record. Deadline is the same cut-limited original
     * monotonic workflow object. No new request/lease/clock anchor is created.
     */
    static CatalogDescriptor load(VerifiedCurrentCatalog current, ObjectStoreAccessor accessor,
            ObjectLocation location, MetaCallDeadline deadline, ScheduledExecutorService cancellation,
            LongConsumer reserveRead, Runnable ownerCheckpoint) throws IOException {
        Runnable checkpoint = () -> {
            ownerCheckpoint.run();
            deadline.requireLive();
        };
        var ref = current.config();
        checkpoint.run();
        byte[] original = ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, ref.revision(),
                ref.contentSha256(), MAX_CONFIG_BYTES, reserveRead, () -> Duration.ofNanos(deadline.remainingNanos()),
                cancellation, checkpoint);
        CatalogDescriptor descriptor = decode(current, original);
        checkpoint.run();
        return descriptor;
    }

    private static CatalogDescriptor decode(VerifiedCurrentCatalog current, byte[] original) throws IOException {
        try {
            String source = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(original)).toString();
            var frame = CanonicalJsonMapper.readExactValueUnchecked(source, CatalogConfigurationFrame.class);
            if (!frame.catalogName().equals(current.name()) || !frame.catalogIncarnation().equals(current.incarnation())
                    || frame.descriptorRevision() != current.descriptorRevision()
                    || !frame.catalogType().name().equals(current.type().name())
                    || !frame.provider().equals(current.provider())
                    || !frame.state().name().equals(current.state().name())
                    || !frame.deploymentUse().name().equals(current.use().name())
                    || !frame.allowedTenants().equals(current.tenants())) {
                throw invalid();
            }
            ConnectorStorageContract storage = current.storage().map(s -> new ConnectorStorageContract(
                    s.provider(), s.revision(), Map.of(
                            WarehouseRoute.S3, RoutePolicy.valueOf(s.s3().name()),
                            WarehouseRoute.OSS, RoutePolicy.valueOf(s.oss().name()),
                            WarehouseRoute.OTHER, RoutePolicy.valueOf(s.other().name())))).orElse(null);
            if (!java.util.Objects.equals(frame.storageContract(), CatalogStorageContractFrame.fromOriginal(storage))) {
                throw invalid();
            }
            var descriptor = new CatalogDescriptor(frame.catalogName(), frame.catalogType(), frame.provider(),
                    frame.state(), frame.properties(), frame.comment(), Set.copyOf(frame.allowedTenants()),
                    frame.catalogIncarnation(), frame.descriptorRevision(), frame.deploymentUse(),
                    frame.storageContract() == null ? null : frame.storageContract().original());
            if (!nativeOwnerMatches(descriptor, current)
                    || !Arrays.equals(encode(descriptor), original)
                    || !Sha256Digests.equalSha256(fingerprint(descriptor),
                            current.configurationFingerprintSha256())) {
                throw invalid();
            }
            return descriptor;
        } catch (IOException | RuntimeException invalid) {
            // Config may contain private unresolved references. Never echo
            // raw provider payload or a parsing exception that prints it.
            throw invalid();
        }
    }

    private static boolean nativeOwnerMatches(CatalogDescriptor descriptor,
            VerifiedCurrentCatalog current) {
        boolean nativeProvider = "iceberg".equals(descriptor.provider())
                || "paimon".equals(descriptor.provider());
        var owner = current.nativeFormatOwner();
        if (!nativeProvider) return owner.isEmpty();
        if (owner.isEmpty()) return false;
        return owner.get().internalMetaManaged() == selectsMetaCatalogType(descriptor.provider(), descriptor.properties());
    }

    static boolean selectsMetaCatalogType(String provider, Map<String, String> properties) {
        return "paimon".equals(provider)
                ? org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties.usesMeta(properties)
                : selectsMetaCatalogType(properties);
    }

    static boolean selectsMetaCatalogType(Map<String, String> properties) {
        String type = properties.get("type");
        String alias = properties.get("catalog-type");
        boolean managed = type != null && "meta".equalsIgnoreCase(type.trim())
                || alias != null && "meta".equalsIgnoreCase(alias.trim());
        if (managed && (properties.containsKey("catalog-impl")
                || type != null && alias != null && !type.trim().equalsIgnoreCase(alias.trim()))) {
            throw new IllegalArgumentException("Conflicting Meta catalog ownership properties");
        }
        return managed;
    }

    private static IOException invalid() {
        return new IOException("Immutable original catalog descriptor configuration mismatch");
    }
}
