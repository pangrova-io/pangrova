package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.lance.LanceConnectorFactory;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Imports the accepted native history with an isolated, exact catalog config and a namespace owner. */
record LiveLanceCatalogSeed(VersionedTestBucket bucket) implements LiveQueryHostScenario.CatalogSeed {
    // The signed historical table is source-one, generation 1 in tenant/lake/catalog-inc.
    static final String TABLE_ID = "13638a38-3481-8b4e-90e1-3e29621dd7c0";
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final HexFormat HEX = HexFormat.of();

    private static CatalogDescriptor descriptor() {
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake"), "original", Set.of("tenant"), "catalog-inc", 2,
                CatalogDeploymentUse.SERVING, new LanceConnectorFactory().storageContract());
    }

    @Override
    public List<Row> initialRows() throws IOException {
        var original = descriptor();
        var bytes = CatalogInstallationFixtures.encode(original);
        var sha = Sha256Digests.sha256Hex(bytes);
        var path = Sha256Digests.sha256Hex(original.name()) + "/" + Sha256Digests.sha256Hex(original.incarnationId())
                + "/" + original.revision() + "/" + sha + ".json";
        var location = bucket.location();
        TransferObject config;
        try (var access = bucket.newProvider()) {
            var store = access.accessor(location.profile());
            var transfer = ReservedObjectTransfer.preflight(store, location, path, bytes.length, sha);
            config = new TransferObject(ReservedObjectTransfer.putOriginal(store, location, path, transfer.target(),
                    new ByteArrayInputStream(bytes), "application/json", LIMIT), sha);
        }
        assertEquals(List.of(config.revision()), bucket.versions());
        assertArrayEquals(bytes, bucket.readExact(config.revision(), LIMIT));
        var fingerprint = CatalogDeploymentFingerprint.checksum(original.sourceDeclaration()).getDigest().toByteArray();
        var routing = CatalogCellVerifier.CatalogRouting.REQUIRE_STANDARD_BINDING;
        var projection = new CatalogProjection(original.name(), original.provider(), original.incarnationId(),
                CatalogCellVerifier.CatalogType.CONNECTOR, CatalogCellVerifier.CatalogState.ACTIVE,
                CatalogCellVerifier.CatalogUse.SERVING, original.revision(), List.of("tenant"),
                Optional.of(new CatalogCellVerifier.CatalogStorageContract("lance", 1, routing, routing, routing)),
                Optional.empty());
        // The import signer binds the observed historical version, not a foreground DDL transfer.
        var proof = Sha256Digests.sha256().digest(SourceCatalogIntentCodec.encode(out -> {
            config.encodeTo(out);
            out.write(fingerprint);
        }));
        var roster = new ArrayList<Row>();
        for (var row : LiveLanceTaskRegistration.history()) {
            roster.add(row.cellTag() == 6
                    ? SourceBootstrapCodec.catalogRow(row, projection, config, fingerprint, proof) : row);
        }
        try (var stream = LiveLanceCatalogSeed.class.getResourceAsStream("/bootstrap/lance-owners.hex")) {
            assertNotNull(stream);
            var rows = new String(stream.readAllBytes(), StandardCharsets.US_ASCII).lines().toList();
            assertEquals(4, rows.size());
            for (var row : rows) {
                var parts = row.split(" ");
                assertEquals(4, parts.length);
                assertEquals("1", parts[0]);
                assertEquals("false", parts[1]);
                roster.add(new Row(HEX.parseHex(parts[2]), HEX.parseHex(parts[3]), 1, false));
            }
        }
        return List.copyOf(roster);
    }

    @Override
    public Optional<Row> prepareReadPolicy() {
        return Optional.empty();
    }

    @Override
    public void create(CoordinatorMembershipSession reader, MetaRoute source, MetaRoute execution,
            MetaClient coordinator, MetaClient issuer, MetaClient provider) throws IOException {
        verify(reader);
    }

    @Override
    public void verifyRestart(CoordinatorMembershipSession reader, MetaClient coordinator, MetaRoute source,
            Runnable revokeReader) throws IOException {
        verify(reader);
    }

    private void verify(CoordinatorMembershipSession reader) throws IOException {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        reader.register(end);
        var baseline = reader.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), end);
        LiveLanceTaskRegistration.requireBaseline(baseline);
        var current = CatalogCellVerifier.verify(baseline.records().get(0));
        reader.confirmCatalogConfigPolicy(baseline, reader.readCatalogConfigPolicy(baseline));
        assertEquals(List.of(current.config().revision()), bucket.versions());
        var bytes = CatalogInstallationFixtures.encode(descriptor());
        assertArrayEquals(bytes, bucket.readExact(current.config().revision(), LIMIT));
        assertEquals(Sha256Digests.sha256Hex(bytes), current.config().contentSha256());
        reader.markReady(baseline, end);
        reader.beginDrain(end);
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, reader.retire(end).getLifecycle());
        System.out.println("PASS Lance baseline and exact MinIO config on the current Coordinator");
    }
}
