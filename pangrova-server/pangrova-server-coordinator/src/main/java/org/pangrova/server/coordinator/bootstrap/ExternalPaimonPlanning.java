package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.io.IOException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;

/** Host-owned metadata windows. The isolated plugin receives neither a DATA reader nor a provider. */
final class ExternalPaimonPlanning implements MetadataReader {
    private final ObjectStoreAccessor accessor;
    private final ObjectLocation location;
    private final SplitPlanningBudget budget;
    private final Runnable current;
    private final Map<String, MetadataReceipt> allowed = new HashMap<>();

    ExternalPaimonPlanning(ExternalPaimonReadSnapshot.Inventory inventory, ObjectStoreAccessor accessor,
            ObjectLocation location, SplitPlanningBudget budget, Runnable current, boolean declaration) {
        this.accessor = accessor;
        this.location = location;
        this.budget = budget;
        this.current = current;
        if (accessor.storageType() != StorageType.OSS || !accessor.supportsExactVersionReads()) throw denied();
        for (var object : inventory.metadata()) {
            location.requireRevisionPath(StorageType.OSS, object.revision());
            if (!declaration || allowed.size() < 2) allowed.put(object.uri(), object);
        }
        for (var object : inventory.data()) location.requireRevisionPath(StorageType.OSS, object.revision());
    }

    @Override public synchronized MetadataObject read(String uri, long limit) throws IOException {
        current.run();
        budget.check(0);
        var receipt = allowed.remove(uri);
        if (receipt == null || limit != receipt.revision().sizeBytes()) throw denied();
        int bytes = Math.toIntExact(limit);
        int reserved = budget.encodedMetadata().reserve(bytes);
        if (reserved != bytes) {
            budget.encodedMetadata().refund(reserved);
            throw new IOException("External Paimon metadata exceeds its original stage budget");
        }
        try (var input = accessor.openRevisionRange(location, receipt.revision(), 0, bytes)) {
            var value = new MetadataObject(receipt, input.readNBytes(bytes));
            current.run();
            budget.check(0);
            return value;
        }
    }

    static SourceCatalogDeclaration requireActive(ExternalPaimonReadSnapshot.Inventory selected,
            CatalogDescriptor descriptor, ExternalSourceRegistration row) throws IOException {
        var deployment = new SourceCatalogDeployment(
                descriptor.name(), descriptor.incarnationId(), descriptor.revision());
        var catalog = new SourceCatalogDeclaration(deployment, descriptor.provider(), descriptor.properties(),
                descriptor.allowedTenants(), descriptor.storageContract());
        var binding = CatalogExecutionBinding.newBuilder().setConnectorProvider(descriptor.provider())
                .setCatalogName(deployment.catalog()).setCatalogIncarnationId(deployment.incarnation())
                .setCatalogRevision(deployment.revision())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog)).build();
        if (!deployment.equals(selected.deployment()) || !"paimon".equals(descriptor.provider())
                || !selected.externalRoot().equals(descriptor.properties().get("external_read_root"))
                || !Sha256Digests.matchesSha256(binding.toByteArray(), selected.catalogSha256())
                || !selected.registrationId().equals(row.registrationId()) || !selected.key().equals(row.key())
                || !selected.tableRoot().equals(row.datasetUri()) || selected.snapshot() != row.version()
                || row.originRevision() != deployment.revision()
                || !Sha256Digests.matchesSha256(row.payload(), selected.registrationSha256())
                || !selected.schemaSha256().equals(HexFormat.of().formatHex(row.schemaSha256()))
                || !selected.metadata().get(0).sha256().equals(HexFormat.of().formatHex(row.manifestSha256()))) {
            throw denied();
        }
        var mapper = JsonMapperFactory.shared();
        var body = mapper.readTree(row.payload());
        if (!ExternalTableMetadataFormat.OBSERVATION_PROFILE.equals(body.path("profile").asText())
                || !"paimon".equals(body.path("formatProvider").asText())
                || !selected.snapshotUuid().equals(body.path("versionIdentity").asText())
                || !selected.tableRoot().equals(body.path("tableRoot").asText())
                || body.path("version").asLong() != selected.snapshot()
                || !selected.schemaSha256().equals(body.path("schemaSha256").asText())
                || !selected.metadata().subList(0, 2).equals(java.util.Arrays.asList(
                        mapper.treeToValue(body.path("receipts"), MetadataReceipt[].class)))) {
            throw denied();
        }
        return catalog;
    }

    private static SecurityException denied() {
        return new SecurityException("External Paimon no longer has the exact authorized OSS registration");
    }
}
