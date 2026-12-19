package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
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
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.server.coordinator.bootstrap.ExternalIcebergPlanningFixture;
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

    record Plan(DataSplit split, String cohort, Path planningReport, Path readerReport) {}

    /** Replay the installed planner over the exact immutable bytes observed in the registration. */
    static Plan plan(LocalRuntimeArtifacts artifacts, CatalogDescriptor descriptor, ExternalIcebergReadSnapshot source,
            Measured measured, MixedIcebergOssSdkFixture.Published seed, MixedIcebergOssSdkFixture.StagedFileIO staging,
            Path directory) throws IOException {
        var bytes = new HashMap<String, byte[]>();
        for (var receipt : source.members()) {
            var body = Files.readAllBytes(staging.local(receipt.uri()));
            if (!Sha256Digests.matchesSha256(body, receipt.sha256())
                    || body.length != receipt.revision().sizeBytes() || bytes.put(receipt.uri(), body) != null) {
                throw new IOException("Fixture no longer matches the signed original external inventory");
            }
        }
        var declaration = new SourceCatalogDeclaration(source.deployment(), descriptor.provider(),
                descriptor.properties(), descriptor.allowedTenants(), descriptor.storageContract());
        String root = descriptor.properties().get("external_read_root");
        try (var plugins = ConnectorPluginInventory.open(packagedParent(), ConnectorRole.COORDINATOR,
                artifacts.coordinatorPlugins(), ConnectorServiceContracts.INSTANCE);
                var lease = plugins.acquireService(descriptor.provider(), ExternalTableMetadataFormat.class)
                        .orElseThrow()) {
            var artifact = lease.requireIsolatedArtifactIdentity();
            if (!artifact.equals(measured.artifact())) throw new IOException("Different isolated planning artifact");
            var split = lease.call(format -> {
                try {
                    var selection = format.bindFrozenIcebergDeclaration(source, (uri, limit) -> {
                        var found = source.members().stream().filter(value -> value.uri().equals(uri))
                                .findFirst().orElseThrow();
                        if (bytes.get(uri).length > limit) throw new IOException("Declaration over budget");
                        return new ExternalTableMetadataFormat.MetadataObject(found, bytes.get(uri));
                    }, ignored -> {});
                    var planned = format.planFrozenIcebergRead(source, declaration, selection.handle(), root,
                            SplitPlanningBudget.standard(), ExternalIcebergPlanningFixture.FOOTER_BYTES,
                            (member, offset, length) -> {
                                int start = Math.toIntExact(offset);
                                byte[] body = bytes.get(member.uri());
                                java.util.Objects.checkFromIndexSize(start, length, body.length);
                                return java.util.Arrays.copyOfRange(body, start, start + length);
                            }, ignored -> {});
                    if (planned.splits().size() != 1) throw new IOException("Expected one mixed-delete split");
                    return CanonicalConnectorSplit.from(planned.splits().get(0));
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
            if (!split.getOpaqueLocation().equals(seed.dataUri())
                    || split.getFileDetail().getIceberg().getDeleteFilesCount() != 2) {
                throw new IOException("Expected both of the SDK delete files");
            }
            var planning = Files.write(directory.resolve("original-planned-split.pb"), split.toByteArray());
            var oracle = Files.write(directory.resolve("original-sdk-source.json"),
                    JsonMapperFactory.shared().writeValueAsBytes(Map.of("snapshot", seed.snapshotId(),
                            "data", seed.dataUri(), "position", seed.deleteUri(), "equality", seed.equalityUri(),
                            "inventory", source.registrationSha256(), "expected", List.of("1", "row-1"))));
            return new Plan(split, ExternalIcebergPlanningFixture.cohort(source, artifact), planning, oracle);
        }
    }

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
