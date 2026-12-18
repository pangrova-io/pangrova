package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.postgresql.source.ExternalIcebergInventoryFixture;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalTableMetadata;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.testfixtures.iceberg.MixedIcebergOssSdkFixture;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/** Test-only measurement from the exact installed plugin and original versioned OSS bytes. */
final class ExternalIcebergRegistrationEvidence {
    record Measured(byte[] canonicalInventory, Path measuredReport, ConnectorServiceLease.ArtifactIdentity artifact,
            List<MetadataReceipt> members, int budget) {}

    private ExternalIcebergRegistrationEvidence() {}

    static Measured measure(LocalRuntimeArtifacts artifacts, CatalogDescriptor descriptor, SourceTableKey key,
            MixedIcebergOssSdkFixture.Published seed, ObjectStoreAccessorProvider accessProvider,
            Map<String, String> fixtureEnv, Path report) throws IOException {
        String root = descriptor.properties().get("external_read_root");
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(descriptor.properties());
        var credentials = new HashMap<String, String>();
        CatalogStorageRoutingContract.externalOssCredentialReferences(descriptor.properties())
                .forEach((name, reference) -> {
                    if (!reference.startsWith("${ENV:") || !reference.endsWith("}")) {
                        throw new IllegalArgumentException("Expected isolated ENV fixture credential");
                    }
                    credentials.put(name, Objects.requireNonNull(
                            fixtureEnv.get(reference.substring("${ENV:".length(), reference.length() - 1))));
                });
        var location = ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, root,
                route.endpoint(), route.region(), credentials, route.options());
        String directory = StorageObjectScope.directory("oss", root, root);
        String tableRoot = StorageObjectScope.directory("oss", root, seed.tableRoot());
        var selection = new ExternalTableMetadataFormat.Selection(root, seed.metadataUri(), seed.snapshotId(),
                location.revisionScopeSha256(), ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES);
        var roster = new LinkedHashMap<String, MetadataReceipt>();
        var accessor = accessProvider.accessor(location.profile());
        for (var entry : seed.receipts().entrySet()) {
            String uri = StorageObjectScope.object("oss", tableRoot, entry.getKey());
            var source = entry.getValue();
            var revision = location.exactRevision(uri.substring(directory.length()),
                    source.versionId(), source.sizeBytes());
            if (source.provider() != StorageType.OSS || !source.objectKey().equals(revision.objectKey())) {
                throw new IOException("Measured revision changed its provider object key");
            }
            byte[] bytes = readMeasuredObject(accessor, location, revision, selection.maxBytes());
            roster.put(uri, new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes)));
        }

        var used = new AtomicLong();
        var host = ConnectorServiceLease.captureHostContext();
        ExternalTableMetadataFormat.MetadataReader reader = (uri, limit) -> {
            try {
                return host.call(() -> {
                    var receipt = roster.get(uri);
                    if (receipt == null) {
                        throw new IllegalArgumentException("Object not in measured fixture roster");
                    }
                    long length = receipt.revision().sizeBytes();
                    if (used.addAndGet(length) > selection.maxBytes()) {
                        throw new IllegalArgumentException("Official measurement exceeded its fixed byte budget");
                    }
                    try {
                        return new ExternalTableMetadataFormat.MetadataObject(receipt,
                                readMeasuredObject(accessor, location, receipt.revision(), limit));
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                });
            } catch (UncheckedIOException failure) {
                throw failure.getCause();
            }
        };
        var pluginRoot = artifacts.coordinatorPlugins().orElseThrow();
        ExternalTableMetadataFormat.Observation observation;
        ConnectorServiceLease.ArtifactIdentity artifact;
        try (var inventory = ConnectorPluginInventory.open(packagedParent(), ConnectorRole.COORDINATOR,
                Optional.of(pluginRoot), ConnectorServiceContracts.INSTANCE);
                var lease = inventory.acquireService(descriptor.provider(), ExternalTableMetadataFormat.class)
                        .orElseThrow()) {
            artifact = lease.requireIsolatedArtifactIdentity();
            observation = lease.call(format -> {
                try {
                    var observed = format.observe(selection, reader);
                    format.verifyReadClosure(selection, observed, seed.sequenceNumber(), roster, reader);
                    return observed;
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
        if (!seed.tableUuid().equals(observation.tableIdentity().orElseThrow())
                || !seed.tableRoot().equals(observation.tableRoot()) || seed.snapshotId() != observation.version()) {
            throw new IOException("Official measured table differs from original SDK seed");
        }
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var members = List.copyOf(roster.values());
        byte[] document = ExternalIcebergInventoryFixture.encodeObserved(deployment, key,
                UUID.randomUUID().toString(), selection, observation, seed.sequenceNumber(), members);
        String hash = Sha256Digests.sha256Hex(document);
        var verified = ExternalIcebergInventoryFixture.verifiedMembers(document, hash);
        if (verified.size() != members.size() || !verified.containsAll(members)) {
            throw new IOException("V161 codec changed the official measured roster");
        }
        long fullRead = members.stream().mapToLong(receipt -> receipt.revision().sizeBytes()).sum();
        int budget = Math.toIntExact(Math.addExact(fullRead, Math.addExact(used.get(), 1L)));
        Files.write(report, JsonMapperFactory.shared().writeValueAsBytes(Map.of(
                "tableUuid", seed.tableUuid(), "snapshot", seed.snapshotId(), "sequence", seed.sequenceNumber(),
                "inventorySha256", hash, "members", verified, "closureValidated", true)));
        return new Measured(document, report, artifact, verified, budget);
    }

    /** The test classpath contains connector dependencies that are absent from the packaged parent. */
    private static ClassLoader packagedParent() {
        return new ClassLoader(ExternalIcebergRegistrationEvidence.class.getClassLoader()) {
            @Override
            public Enumeration<URL> getResources(String name) throws IOException {
                if (name.equals("META-INF/services/" + ConnectorFactory.class.getName())) {
                    return Collections.emptyEnumeration();
                }
                return super.getResources(name);
            }
        };
    }

    private static byte[] readMeasuredObject(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, long limit) throws IOException {
        long size = revision.sizeBytes();
        if (size <= 0 || size > limit || size > ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
            throw new IOException("Invalid bounded fixture object size");
        }
        try (var input = accessor.openRevisionRange(location, revision, 0, size)) {
            var bytes = input.readNBytes(Math.toIntExact(size + 1));
            if (bytes.length != size) throw new IOException("Short or overlong measured exact fixture object");
            return bytes;
        }
    }
}
