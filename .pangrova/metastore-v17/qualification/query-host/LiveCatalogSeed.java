package org.pangrova.metastore.client;

import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;
import org.pangrova.server.coordinator.bootstrap.LiveStreamAppend;
import org.pangrova.streaming.api.checkpoint.StreamState;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.iceberg.LiveQualityTable;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.materialization.api.domain.MaterializationDeclaration;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.QualityWrite;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.server.coordinator.bootstrap.LiveScheduledRule;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Publish a first revision with the real SDK before a separately enrolled SQL process alters it. */
record LiveCatalogSeed(VersionedTestBucket bucket, boolean alter, Optional<LiveQualityTable> warehouse,
        Optional<Schedule> schedule, boolean columnTags, boolean replacePublishedKeys, QualityWrite write,
        Optional<VersionedTestBucket> paimon, Optional<StreamCase> stream) implements LiveQueryHostScenario.CatalogSeed {
    static final class StreamCase {
        final org.pangrova.server.coordinator.bootstrap.LiveStreamCheckpoint source;
        private CoordinatorMembershipSession member;
        private ExecutionOwnerClient leaders;
        private SourceCoordinatorActor actor;
        private SelectedMetaScope metadata;
        private StreamDefinitionClient definitions;
        private LiveStreamAppend.Published publication;
        private boolean initialRead;

        void published(LiveStreamAppend.Published result) {
            assertTrue(initialRead && publication == null);
            publication = java.util.Objects.requireNonNull(result);
        }

        void verifyRestored(SelectedMetaScope scope) throws Exception {
            if (!initialRead) {
                source.verifyRestored(scope);
                initialRead = true;
            } else {
                LiveStreamAppend.verifyRestored(scope, source, java.util.Objects.requireNonNull(publication));
            }
        }

        StreamCase(org.pangrova.server.coordinator.bootstrap.LiveStreamCheckpoint source) {
            this.source = source;
        }

        void attach(CoordinatorMembershipSession session, ExecutionOwnerClient owners,
                SourceCatalogIntentCodec.DdlOwner owner, SelectedMetaScope selected) {
            var identity = session.expectedPrivatePeerFence().getIdentity();
            actor = new SourceCoordinatorActor(HEX.parseHex(owner.coordinatorCertificate()), owner.enrollmentRevision(),
                    identity.getCoordinatorId(), identity.getIncarnation());
            member = session;
            leaders = owners;
            metadata = selected;
            definitions = selected.streamDefinitions();
        }

        void freeze() throws Exception {
            var fence = member.expectedPrivatePeerFence();
            var end = MetaCallDeadline.absoluteAfter(LIMIT);
            var leadership = leaders.begin(LiveMaintenanceTerm.acquisition("streams"), end).submit();
            assertTrue(leadership.hasReceipt(), leadership::toString);
            var term = leadership.getReceipt().getLeadership();
            assertEquals(fence, term.getHolder());
            var guard = MetaCallDeadline.start(end, LIMIT);
            var client = definitions.checkpoints();
            var page = metadata.readPage(MetadataPageRequest.runningStreams(
                    StreamState.RUNNING_PAGE_SCHEMA, fence, term.getEpoch(), Optional.empty()), end, guard);
            assertEquals(1, page.rows().size());
            var row = page.rows().get(0);
            assertEquals("order_changes", row.name());
            var selected = metadata.readList(MetadataListRequest.streamDefinitions(
                    StreamState.READ_SCHEMA, row.scope(), Optional.of(row.name())), page.expiresAt(), guard);
            assertEquals(1, selected.size());
            var definition = selected.get(0);
            assertEquals(row.checkpoint(), definition.checkpoint());
            assertEquals(row.epoch(), definition.epoch());
            assertTrue(definition.enrollment().isEmpty() && definition.progress().isEmpty());
            var observation = source.observe(row, definition, guard);
            var exact = new StreamCheckpointClient.Selection(row.scope(), definition, observation, actor, fence,
                    term.getEpoch());
            var saved = source.freeze(client, exact, page.expiresAt());
            assertTrue(saved instanceof StreamCheckpointClient.Confirmed, saved::toString);
            assertEquals(saved, client.freeze(exact, page.expiresAt(), guard));
            var changed = observation.toBuilder().setIncarnation("replacement").build();
            var conflict = client.freeze(new StreamCheckpointClient.Selection(row.scope(), definition, changed,
                    actor, fence, term.getEpoch()), page.expiresAt(), guard);
            assertTrue(conflict instanceof StreamCheckpointClient.Refused, conflict::toString);
            assertTrue(leaders.begin(LiveMaintenanceTerm.release("streams-end", term), end)
                    .submit().getReceipt().getLeadership().getReleased());
            org.junit.jupiter.api.Assertions.assertThrows(IOException.class,
                    () -> metadata.readPage(MetadataPageRequest.runningStreams(
                            StreamState.RUNNING_PAGE_SCHEMA, fence, term.getEpoch(), Optional.empty()), end, guard));
            member.beginDrain(end);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, member.retire(end).getLifecycle());
            System.out.println("PASS Kafka enrollment, duplicate, source replacement refusal and retired term");
        }
    }

    @Override
    public List<SourceBootstrapCodec.Row> initialRows() throws IOException {
        if (paimon.isPresent()) {
            var rows = new java.util.ArrayList<>(LiveQueryHostScenario.CatalogSeed.super.initialRows());
            var fingerprint = LiveMetaQueryHost.paimonFingerprint(descriptor(1).properties().get("warehouse"));
            rows.add(SourceBootstrapCodec.aclPaimonRead("tenant-a", "lake", "sales", "orders",
                    "paimon-inc", 1, fingerprint, new SourceBootstrapCodec.ReadSubject("lake-owner", 1, List.of("ddl"))));
            return List.copyOf(rows);
        }
        if (!LiveMetaQueryHost.GENERATED_CREATE) return LiveQueryHostScenario.CatalogSeed.super.initialRows();
        var rows = new java.util.ArrayList<>(LiveEmbeddingGrants.signedRows());
        if (LiveMetaQueryHost.GENERATED_APPEND) {
            rows.add(SourceBootstrapCodec.aclGeneratedWrite("tenant-a", "lake", "sales", "orders",
                    "iceberg-inc", 1, LiveMetaQueryHost.generatedDeclaration(),
                    new SourceBootstrapCodec.ReadSubject("lake-owner", 1, List.of("ddl")), Optional.empty(), List.of(
                            new SourceBootstrapCodec.ReadColumn(1, "id", true, Optional.empty()),
                            new SourceBootstrapCodec.ReadColumn(2, "content", true, Optional.empty()),
                            new SourceBootstrapCodec.ReadColumn(3, "embedding", true, Optional.empty()))));
        }
        return List.copyOf(rows);
    }

    private static final long ORDERS_HEAD = 2;
    private static final String QUERY = "catalog-create";
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final HexFormat HEX = HexFormat.of();

    private static SourceBootstrapCodec.ReadMember member(SourceBootstrapCodec.ReadMemberKind role,
            org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt receipt) {
        return new SourceBootstrapCodec.ReadMember(role, new TransferObject(receipt.revision(), receipt.sha256()));
    }

    static List<SourceBootstrapCodec.ReadMember> members(LiveQualityTable table) {
        return java.util.stream.Stream.of(
                member(SourceBootstrapCodec.ReadMemberKind.MANIFEST_LIST, table.manifestList()),
                member(SourceBootstrapCodec.ReadMemberKind.MANIFEST, table.manifest()),
                member(SourceBootstrapCodec.ReadMemberKind.DATA, table.data()))
                .sorted(java.util.Comparator.comparing(item -> item.object().revision().objectKey()))
                .toList();
    }

    @Override
    public Optional<SourceBootstrapCodec.Row> prepareReadPolicy() throws IOException {
        if (warehouse.isEmpty() || LiveMetaQueryHost.ICEBERG_CREATE) return Optional.empty();
        var original = warehouse.orElseThrow();
        var metadata = original.publish();
        var descriptor = descriptor(1);
        var columns = metadata.schema().columns().stream()
                .sorted(java.util.Comparator.comparingInt(org.apache.iceberg.types.Types.NestedField::fieldId))
                .map(field -> new SourceBootstrapCodec.ReadColumn(field.fieldId(), field.name(), true, Optional.empty()))
                .toList();
        var subject = new SourceBootstrapCodec.ReadSubject("lake-owner", 1, List.of("ddl"));
        var snapshot = new SourceBootstrapCodec.ReadSnapshot(ORDERS_HEAD, metadata.metadataFileLocation(),
                metadata.currentSnapshot().snapshotId(), new TransferObject(original.metadataRevision(),
                        original.metadataSha256()), members(original));
        var policy = SourceBootstrapCodec.aclIcebergRead("tenant-a", descriptor.name(), "sales", "orders",
                descriptor.incarnationId(), java.util.UUID.fromString(metadata.uuid()), subject, snapshot,
                Optional.empty(), columns);
        return Optional.of(policy);
    }

    private static String createStatement(CatalogDescriptor descriptor) {
        var properties = new java.util.TreeMap<>(descriptor.properties());
        var clause = new java.util.StringJoiner(", ");
        clause.add("connector = '" + descriptor.provider() + "'");
        properties.forEach((key, value) ->
                clause.add("\"" + key + "\" = '" + value.replace("'", "''") + "'"));
        return "CREATE CATALOG lake WITH (" + clause + ")";
    }

    private CatalogDescriptor descriptor(long revision) {
        if (paimon.isPresent()) {
            var location = paimon.orElseThrow().location();
            var profile = location.profile();
            var properties = Map.of("type", "meta",
                    "warehouse", "s3://" + profile.bucket() + "/" + location.baseKey(),
                    "native.storage.s3.endpoint", profile.endpoint(),
                    "native.storage.s3.region", profile.region(),
                    "native.storage.s3.tls-enabled", "false",
                    "native.storage.s3.path-style-access", profile.options().get("path-style-access"),
                    "native.storage.s3.access-key", "${ENV:PANGROVA_QUALITY_ACCESS}",
                    "native.storage.s3.secret-key", "${ENV:PANGROVA_QUALITY_SECRET}");
            return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    properties, "original", Set.of("tenant-a"), "paimon-inc", revision, CatalogDeploymentUse.SERVING,
                    new org.pangrova.connector.paimon.PaimonConnectorFactory().storageContract());
        }
        if (warehouse.isPresent()) {
            return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    warehouse.orElseThrow().catalogProperties(), "original",
                    Set.of("tenant-a"), "iceberg-inc", revision, CatalogDeploymentUse.SERVING,
                    new IcebergConnectorFactory().storageContract());
        }
        var properties = revision == 1 ? Map.of("warehouse", "s3://bucket/lake")
                : Map.of("warehouse", "s3://bucket/lake", "client.note", "edition-two");
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE, properties,
                "original", Set.of("tenant-a"), "lance-inc", revision, CatalogDeploymentUse.SERVING);
    }

    @Override
    public void create(CoordinatorMembershipSession session, MetaRoute source, MetaRoute execution,
            MetaClient coordinator, MetaClient issuer, MetaClient provider) throws IOException {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(end, LIMIT);
        var location = bucket.location();
        assertTrue(bucket.versions().isEmpty());
        var registered = session.register(end);
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED, registered.getLifecycle());
        var baseline = session.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), end);
        assertTrue(baseline.records().isEmpty());
        var policy = session.readCatalogConfigPolicy(baseline);
        var observed = policy.observation();
        assertEquals(location.revisionScopeSha256(), HEX.formatHex(observed.getScopeSha256().toByteArray()));
        assertEquals(location.baseKey(), observed.getKeyPrefix());
        session.confirmCatalogConfigPolicy(baseline, policy);
        var ready = session.markReady(baseline, end);
        var owners = coordinator.executionOwner(execution, ready.getFence(), 8);
        var anchor = LiveQueryJournal.acquireTenant(owners, QUERY, end);
        var owner = session.requireNewQueryOwner(owners, anchor, workflow).owner();
        var original = descriptor(1);
        var bytes = CatalogInstallationFixtures.encode(original);
        var path = path(original, bytes);
        var storage = Optional.ofNullable(original.storageContract()).map(contract ->
                new CatalogCellVerifier.CatalogStorageContract(contract.provider(), contract.revision(),
                        CatalogCellVerifier.CatalogRouting.valueOf(contract.routes().get(WarehouseRoute.S3).name()),
                        CatalogCellVerifier.CatalogRouting.valueOf(contract.routes().get(WarehouseRoute.OSS).name()),
                        CatalogCellVerifier.CatalogRouting.valueOf(contract.routes().get(WarehouseRoute.OTHER).name())));
        var projection = new CatalogProjection(original.name(), original.provider(), original.incarnationId(),
                CatalogCellVerifier.CatalogType.CONNECTOR, CatalogCellVerifier.CatalogState.ACTIVE,
                CatalogCellVerifier.CatalogUse.SERVING, 1, List.of("tenant-a"), storage,
                storage.map(ignored -> new CatalogCellVerifier.NativeFormatOwner(true,
                        com.google.protobuf.ByteString.copyFromUtf8("managed-" + original.provider()))));
        var fingerprint = CatalogDeploymentFingerprint.checksum(original.sourceDeclaration()).getDigest();
        try (var access = bucket.newProvider()) {
            var accessor = access.accessor(location.profile());
            var intent = ReservedObjectTransfer.preflight(accessor, location, path, bytes.length,
                    Sha256Digests.sha256Hex(bytes));
            var target = new TransferTarget(intent.target(), intent.sha256());
            var draft = new DraftIntent(QUERY, "tenant-a", "lake-owner", owner, Optional.empty(),
                    new CatalogDraft(projection, target, HEX.formatHex(fingerprint.toByteArray())));
            var subject = LiveCatalogChange.attest(issuer.sourceIssuerAuthority(source), draft,
                    warehouse.isPresent() || paimon.isPresent() ? createStatement(original)
                            : "CREATE CATALOG lake WITH (connector = 'lance', warehouse = 's3://bucket/lake')",
                    end, workflow);
            var writer = new LiveCatalogChange.Writer(coordinator.sourceCatalogAuthority(source),
                    provider.sourceCatalogAuthority(source), draft, subject, observed, end, workflow);
            var saved = writer.save(new LiveCatalogChange.Storage() {
                @Override
                public TransferObject put(TransferTarget reserved) throws IOException {
                    assertEquals(target, reserved);
                    var actual = ReservedObjectTransfer.putOriginal(accessor, location, path, reserved.target(),
                            new ByteArrayInputStream(bytes), "application/json",
                            Duration.ofNanos(workflow.remainingNanos()));
                    return new TransferObject(actual, reserved.contentSha256());
                }

                @Override
                public void verify(TransferObject acknowledged) {
                    assertEquals(List.of(acknowledged.revision()), bucket.versions());
                    assertArrayEquals(bytes, bucket.readExact(acknowledged.revision(),
                            Duration.ofNanos(workflow.remainingNanos())));
                }
            });
            assertTrue(saved.hasCatalogChanged(), saved::toString);
        }
        var current = owners.read(QUERY, end).getObservation();
        assertTrue(current.getRetirementReady(), current::toString);
        var exit = owners.begin(LiveCoordinatorWork.retireRequest(current.getOwner(), "catalog").build(), end).submit();
        assertTrue(exit.hasReceipt() && exit.getReceipt().getAnchor().getRetired(), exit::toString);
        if (LiveMetaQueryHost.ICEBERG_CREATE) {
            commit(coordinator.managedIcebergCatalogAuthority(source),
                    new ManagedIcebergCatalogIntentCodec.CreateNamespace("sales", Map.of()));
        } else if (warehouse.isPresent() && !LiveMetaQueryHost.ICEBERG_CREATE) {
            createQualityTable(coordinator.managedIcebergCatalogAuthority(source));
            if (replacePublishedKeys) warehouse.orElseThrow().replacePublishedKeys();
        }
        if (stream.isPresent()) {
            // The seed installed an empty baseline. The maintenance term requires the published catalog.
            var interval = session.readCatalogInvalidation(262_144, end);
            assertEquals(1, interval.records().size());
            assertEquals(1, interval.affectedCatalogs().size());
            var installed = CatalogCellVerifier.verify(interval.affectedCatalogs().get(0));
            assertEquals(original.name(), installed.name());
            assertEquals(original.incarnationId(), installed.incarnation());
            assertEquals(1, installed.descriptorRevision());
            assertEquals(location.baseKey() + "/" + path, installed.config().revision().objectKey());
            assertArrayEquals(bytes, bucket.readExact(installed.config().revision(), LIMIT));
            session.confirmCatalogConfigPolicy(interval, session.readCatalogConfigPolicy(interval));
            assertEquals(ready.getFence(), session.commitInvalidation(interval, end).getFence());
            stream.get().attach(session, owners, owner,
                    SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(source)));
        } else {
            session.beginDrain(end);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, session.retire(end).getLifecycle());
        }
        System.out.println("PASS initial catalog revision published through authenticated SDK and MinIO");
    }

    private void createQualityTable(ManagedIcebergCatalogAuthorityClient client) throws IOException {
        var table = warehouse.orElseThrow().verify();
        var uuid = java.util.UUID.fromString(table.uuid());
        String previous = table.previousFiles().get(0).file();
        commit(client, new ManagedIcebergCatalogIntentCodec.CreateNamespace("sales", Map.of()));
        var created = commit(client, new ManagedIcebergCatalogIntentCodec.CreateTable(
                "sales", "orders", uuid, table.location(), previous, 2, Optional.empty()));
        var updated = commit(client, new ManagedIcebergCatalogIntentCodec.CommitTable("sales", "orders", uuid,
                created.headRevision(), previous, 2, table.metadataFileLocation(), Optional.empty()));
        assertTrue(updated.headRevision() > created.headRevision());
        assertEquals(ORDERS_HEAD, updated.headRevision());
        assertEquals(updated.headRevision(), requireHead(client, table, 0));
    }

    private static ManagedIcebergCatalogAuthorityClient.Receipt commit(ManagedIcebergCatalogAuthorityClient client,
            ManagedIcebergCatalogIntentCodec.Action action) {
        var intent = client.intent("tenant-a", "lake-owner", "lake", "iceberg-inc", 1, action);
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var result = client.mutate(intent, com.google.protobuf.ByteString.copyFromUtf8("quality-" + action.tag()),
                deadline, MetaCallDeadline.start(deadline, LIMIT));
        return assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Committed.class, result, result::toString).receipt();
    }

    private long requireHead(ManagedIcebergCatalogAuthorityClient client, org.apache.iceberg.TableMetadata table,
            long expectedTagRevision) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var uuid = java.util.UUID.fromString(table.uuid());
        var result = client.read("tenant-a", "lake-owner", "lake", "iceberg-inc", 1,
                new ManagedIcebergCatalogAuthorityClient.TableById(uuid), deadline, MetaCallDeadline.start(deadline, LIMIT));
        var rows = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Observation.class, result,
                result::toString).value().tables();
        assertEquals(1, rows.size());
        var row = rows.get(0);
        assertEquals(table.uuid(), row.tableUuid());
        assertEquals(table.location(), row.location());
        assertEquals(table.metadataFileLocation(), row.metadataLocation());
        assertEquals(table.previousFiles().get(0).file(), row.previousMetadataLocation());
        System.out.println("PASS quality managed Iceberg UUID " + uuid + " head=" + row.headRevision()
                + " matches exact MinIO metadata and previous revision");
        assertEquals(ORDERS_HEAD, row.headRevision());
        var target = new IcebergInputReader.Target("tenant-a", "lake-owner", 1, "lake", "iceberg-inc", 1,
                "sales", "orders");
        var selected = client.inputs().read(target, Optional.empty(), Optional.empty(), Optional.empty(), deadline,
                MetaCallDeadline.start(deadline, LIMIT));
        var input = assertInstanceOf(IcebergInputReader.Input.class, selected, selected::toString);
        var original = warehouse.orElseThrow();
        assertEquals(uuid, input.uuid());
        assertEquals(expectedTagRevision, input.tagRevision());
        System.out.println("PASS selected column tag revision " + expectedTagRevision);
        assertEquals(row.headRevision(), input.snapshot().headRevision());
        assertEquals(table.currentSnapshot().snapshotId(), input.snapshot().snapshotId());
        assertEquals(row.metadataLocation(), input.table().metadataLocation());
        assertEquals(original.metadataRevision(), input.metadata());
        assertEquals(original.metadataSha256(), input.metadataSha256());
        assertEquals(List.of(new IcebergInputReader.Column(1, "id", true, Optional.empty(), Map.of())), input.columns());
        assertTrue(input.rowFilter().isEmpty());
        assertTrue(input.membershipSha256().isEmpty());
        assertTrue(input.signedRosterSha256().isPresent());
        assertEquals(members(original), input.members());
        System.out.println("PASS managed read policy matches exact version, snapshot and complete column roster");
        return row.headRevision();
    }

    private static String path(CatalogDescriptor descriptor, byte[] bytes) {
        return Sha256Digests.sha256Hex(descriptor.name()) + "/" + Sha256Digests.sha256Hex(descriptor.incarnationId())
                + "/" + descriptor.revision() + "/" + Sha256Digests.sha256Hex(bytes) + ".json";
    }

    @Override
    public boolean restartAfterPublication() {
        return LiveStreamAppend.ENABLED;
    }

    @Override
    public void verifyRestart(CoordinatorMembershipSession reader, MetaClient coordinator, MetaRoute source,
            Runnable revokeReader) throws Exception {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        reader.register(end);
        var baseline = reader.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), end);
        assertEquals(1, baseline.records().size());
        var current = CatalogCellVerifier.verify(baseline.records().get(0));
        int lastRevision = alter ? 2 : 1;
        var expected = descriptor(lastRevision);
        assertEquals(expected.name(), current.name());
        assertEquals(expected.incarnationId(), current.incarnation());
        assertEquals(expected.revision(), current.descriptorRevision());
        var fingerprint = CatalogDeploymentFingerprint.checksum(expected.sourceDeclaration()).getDigest();
        assertEquals(HEX.formatHex(fingerprint.toByteArray()), current.configurationFingerprintSha256());
        var policy = reader.readCatalogConfigPolicy(baseline);
        reader.confirmCatalogConfigPolicy(baseline, policy);
        var versions = bucket.versions();
        assertEquals(lastRevision, versions.size());
        for (long revision = 1; revision <= lastRevision; revision++) {
            var descriptor = descriptor(revision);
            var bytes = CatalogInstallationFixtures.encode(descriptor);
            String key = bucket.location().baseKey() + "/" + path(descriptor, bytes);
            var exact = versions.stream().filter(version -> key.equals(version.objectKey())).findFirst().orElseThrow();
            assertArrayEquals(bytes, bucket.readExact(exact, LIMIT));
            if (revision == lastRevision) {
                assertEquals(exact, current.config().revision());
                assertEquals(Sha256Digests.sha256Hex(bytes), current.config().contentSha256());
            }
        }
        reader.markReady(baseline, end);
        if (stream.isPresent()) {
            stream.get().verifyRestored(SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(source)));
        }
        if (org.pangrova.server.coordinator.bootstrap.LiveStreamAppend.ENABLED) {
            reader.beginDrain(end);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, reader.retire(end).getLifecycle());
        } else if (write.enabled()) {
            verifyPublication(coordinator.managedIcebergCatalogAuthority(source));
            reader.beginDrain(end);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, reader.retire(end).getLifecycle());
        } else if (warehouse.isPresent() && !LiveMetaQueryHost.ICEBERG_CREATE) {
            verifyRevocation(reader, coordinator, source, revokeReader);
        } else {
            if (paimon.isPresent()) {
                var client = coordinator.paimonCatalog(source);
                var schema = client.read("tenant-a", "lake-owner", "lake", "paimon-inc", 1,
                        "sales", "orders", PaimonCatalogClient.SchemaPurpose.DESCRIBE, end,
                        MetaCallDeadline.start(end, LIMIT));
                assertTrue(schema.published().isEmpty());
                assertEquals(LiveMetaQueryHost.PAIMON_EVOLVE ? 1 : 0, schema.schemaId());
                if (!LiveMetaQueryHost.PAIMON_EVOLVE) {
                    assertEquals(LiveMetaQueryHost.paimonFingerprint(expected.properties().get("warehouse")),
                            schema.fingerprint());
                }
                org.junit.jupiter.api.Assertions.assertThrows(SecurityException.class, () -> client.read(
                        "tenant-a", "lake-owner", "lake", "paimon-inc", 1, "sales", "orders",
                        PaimonCatalogClient.SchemaPurpose.READ, end, MetaCallDeadline.start(end, LIMIT)));
            }
            if (LiveMetaQueryHost.ICEBERG_CREATE) {
                verifyInitialHead(coordinator.managedIcebergCatalogAuthority(source));
            }
            reader.beginDrain(end);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, reader.retire(end).getLifecycle());
        }
        System.out.println("PASS independent restart observed revision " + lastRevision + " and every exact MinIO version");
    }

    private void verifyInitialHead(ManagedIcebergCatalogAuthorityClient client) throws IOException {
        var original = warehouse.orElseThrow();
        boolean appended = LiveMetaQueryHost.GENERATED_APPEND;
        var table = appended ? original.reopenGeneratedAppend() : original.reopenCreate(LiveMetaQueryHost.GENERATED_CREATE);
        var expected = new ManagedIcebergCatalogAuthorityClient.Table("sales", "orders", table.uuid(),
                table.location(), table.metadataFileLocation(), appended ? table.previousFiles().get(0).file() : null,
                table.formatVersion(), appended ? 2 : 1);
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        for (var query : List.of(new ManagedIcebergCatalogAuthorityClient.LoadTable("sales", "orders"),
                new ManagedIcebergCatalogAuthorityClient.TableById(java.util.UUID.fromString(table.uuid())))) {
            var result = client.read("tenant-a", "lake-owner", "lake", "iceberg-inc", 1, query, end,
                    MetaCallDeadline.start(end, LIMIT));
            var view = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Observation.class, result,
                    result::toString).value();
            assertTrue(view.present());
            assertEquals(List.of(expected), view.tables());
        }
        System.out.println("PASS recovered Iceberg name and UUID both resolve to exact SDK metadata "
                + table.uuid() + " head=" + expected.headRevision());
    }

    private void verifyPublication(ManagedIcebergCatalogAuthorityClient client) throws IOException {
        boolean committed = write == QualityWrite.WARNING;
        var actual = warehouse.orElseThrow();
        var table = actual.verifyWrite(committed);
        if (!committed) {
            assertEquals(ORDERS_HEAD, requireHead(client, table, 0));
            return;
        }
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var read = client.read("tenant-a", "lake-owner", "lake", "iceberg-inc", 1,
                new ManagedIcebergCatalogAuthorityClient.TableById(java.util.UUID.fromString(table.uuid())),
                deadline, MetaCallDeadline.start(deadline, LIMIT));
        var rows = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Observation.class, read).value().tables();
        assertEquals(1, rows.size());
        var head = rows.get(0);
        assertEquals(table.uuid(), head.tableUuid());
        assertEquals(ORDERS_HEAD + 1, head.headRevision());
        assertEquals(table.metadataFileLocation(), head.previousMetadataLocation());
        assertTrue(!head.metadataLocation().equals(head.previousMetadataLocation()));
        actual.verifyAppend(head.metadataLocation());
    }

    private void verifyRevocation(CoordinatorMembershipSession reader, MetaClient coordinator, MetaRoute source,
            Runnable revokeReader) throws Exception {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        var metadata = LiveMetaQueryHost.MATERIALIZATION_REFRESH
                ? warehouse.orElseThrow().verifyRefreshSource() : warehouse.orElseThrow().verify();
        requireHead(coordinator.managedIcebergCatalogAuthority(source), metadata, columnTags ? 2 : 0);
        var acl = coordinator.sourceCatalogAuthority(source).readCatalogAcl("tenant-a", "lake-owner",
                Optional.empty(), java.util.OptionalLong.empty(), end, MetaCallDeadline.start(end, LIMIT));
        assertTrue(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl, acl::toString);
        var verified = (SourceCatalogAuthorityClient.VerifiedCatalogAcl) acl;
        if (LiveMetaQueryHost.MATERIALIZATION || LiveMetaQueryHost.MATERIALIZATION_REFRESH) {
            var target = new org.pangrova.metastore.client.MaterializationAuthorityClient.Scope(
                    "tenant-a", "lake-owner", verified.observation().authorizationRevision(), 0);
            verified.requireLive();
            var client = SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(source));
            var request = MetadataListRequest.materializationPublications(
                    MaterializationDeclaration.READ_SCHEMA, target);
            var result = client.readList(request, end, MetaCallDeadline.start(end, LIMIT));
            var seen = org.junit.jupiter.api.Assertions.assertInstanceOf(
                    org.pangrova.metastore.client.MaterializationAuthorityClient.Observation.class, result);
            assertTrue(seen.heads().isEmpty());
            assertEquals(1, seen.declarations().size());
            var current = seen.declarations().get(0);
            assertEquals(LiveMetaQueryHost.MATERIALIZATION_REFRESH ? "order_refresh" : "order_projection", current.name().table());
            assertEquals(1L, current.epoch());
            assertEquals(!LiveMetaQueryHost.MATERIALIZATION_REFRESH, current.suspended());
            assertEquals(!LiveMetaQueryHost.MATERIALIZATION_REFRESH, current.dynamicTable());
            assertEquals(LiveMetaQueryHost.MATERIALIZATION_REFRESH, current.active().isPresent());
            assertEquals(metadata.uuid(), current.sources().get(0).tableUuid().toString());
            revokeReader.run();
            end = MetaCallDeadline.absoluteAfter(LIMIT);
            assertEquals(new org.pangrova.metastore.client.MaterializationAuthorityClient.Unavailable(
                    org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED),
                    client.readList(request, end, MetaCallDeadline.start(end, LIMIT)));
            System.out.println("PASS materialization ownership and enrollment revocation");
            return;
        }
        if (org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.INDEX) {
            var target = new IndexAuthorityClient.Scope("tenant-a", "lake-owner",
                    verified.observation().authorizationRevision(), "lake", "iceberg-inc", 1, "sales", "orders");
            verified.requireLive();
            var index = coordinator.indexAuthority(source);
            var result = index.read(target, end, MetaCallDeadline.start(end, LIMIT));
            assertTrue(result instanceof IndexAuthorityClient.Directory, result::toString);
            var directory = (IndexAuthorityClient.Directory) result;
            assertEquals(metadata.uuid(), directory.tableUuid().toString());
            assertEquals(1, directory.rows().size());
            var rebuilt = directory.rows().get(0);
            assertEquals(1, rebuilt.generation());
            assertEquals("by_id", rebuilt.definition().name());
            assertEquals(metadata.currentSnapshot().snapshotId(), rebuilt.definition().snapshot().snapshotId());
            revokeReader.run();
            end = MetaCallDeadline.absoluteAfter(LIMIT);
            assertEquals(new IndexAuthorityClient.Refused(
                    org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED),
                    index.read(target, end, MetaCallDeadline.start(end, LIMIT)));
            System.out.println("PASS index read recovered generation 1 and rejected the revoked Coordinator");
            return;
        }
        var scope = new QualityRuleAuthorityClient.Scope("tenant-a", "lake-owner",
                verified.observation().authorizationRevision(), "lake", "iceberg-inc", "sales", "orders",
                java.util.UUID.fromString(metadata.uuid()));
        verified.requireLive();
        var client = coordinator.qualityRuleAuthority(source);
        var rulePageScope = SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(source));
        var result = rulePageScope.readPage(MetadataPageRequest.qualityRules(
                DataQualityRule.PAGE_SCHEMA, scope, 1, Optional.empty(), 2),
                end, MetaCallDeadline.start(end, LIMIT));
        assertTrue(result instanceof QualityRuleAuthorityClient.Page, result::toString);
        var rules = ((QualityRuleAuthorityClient.Page) result).rows();
        var work = schedule.orElseThrow();
        assertEquals(work.frames.isPresent() ? 2 : 1, rules.size());
        var ordinary = rules.stream().filter(r -> r.definition().name().equals("positive")).findFirst().orElseThrow();
        var active = work.verify(coordinator, reader, source, scope, ordinary.ruleId());
        revokeReader.run();
        Schedule.denied(active);
        end = MetaCallDeadline.absoluteAfter(LIMIT);
        var denied = client.read(scope, 1, Optional.empty(), 1, end, MetaCallDeadline.start(end, LIMIT));
        assertEquals(new QualityRuleAuthorityClient.Unavailable(
                org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED), denied);
        System.out.println("PASS Rust quality read rejected the same Ready Coordinator after enrollment revocation");
    }


    /** Only post-restart SDK work has access to these two additional query pairs. */
    static final class Schedule {
        private final VersionedTestBucket journal;
        private LiveQueryHostScenario.Deployment deployment;
        private MetaRoute registry;
        private MetaRoute execution;
        private List<ExactObjectRevision> original;
        private List<ExactObjectRevision> versions = List.of();

        private final Optional<VersionedTestBucket> frames;

        Schedule(VersionedTestBucket journal, Optional<VersionedTestBucket> frames) {
            this.frames = frames;
            this.journal = journal;
        }

        void observe(LiveQueryHostScenario.Deployment deployment, LiveQueryHostScenario.Observation observed,
                List<ExactObjectRevision> original) {
            this.original = List.copyOf(original);
            this.deployment = deployment;
            registry = observed.registry();
            execution = observed.execution();
        }

        List<ExactObjectRevision> versions() {
            assertEquals(frames.isPresent() ? 6 : 4, versions.size());
            return versions;
        }

        QualityScheduleReader verify(MetaClient coordinator, CoordinatorMembershipSession reader,
                MetaRoute source, QualityRuleAuthorityClient.Scope scope, long ordinaryId) throws Exception {
            var initial = journal.versions();
            assertEquals(original, initial);
            var fence = reader.expectedPrivatePeerFence();
            var owners = coordinator.executionOwner(execution, fence, 8);
            var authority = coordinator.qualityRuleAuthority(source);
            var term = owners.begin(LiveMaintenanceTerm.acquisition("schedule"), deadline())
                    .submit().getReceipt().getLeadership();
            assertEquals(fence, term.getHolder());
            var first = authority.schedules(fence, term.getEpoch());
            try (var oidc = new org.pangrova.coordinator.testinfra.SignedOidcIssuer();
                 var issuer = deployment.connect(deployment.issuer());
                 var provider = deployment.connect(deployment.provider());
                 var access = journal.newProvider()) {
                var writer = new LiveScheduledRule(
                        SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(registry)),
                        SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(source)),
                        SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(execution)),
                        reader, issuer, provider, journal.location(), access);
                var operations = new java.util.ArrayList<QualityRuleAuthorityClient.Action>();
                if (frames.isPresent()) {
                    var expected = java.nio.file.Files.readString(
                            deployment.directory().resolve("quality-measurement")).split("/");
                    long second = Long.parseLong(expected[4]);
                    assertEquals(ordinaryId, Long.parseLong(expected[1]));
                    var results = coordinator.qualityResultAuthority(source);
                    var saved = assertInstanceOf(QualityResultAuthorityClient.ReadResult.Committed.class,
                            measurement(results, scope, expected[0], ordinaryId));
                    assertEquals(List.of(ordinaryId, second), saved.ruleIds());
                    var other = assertInstanceOf(QualityResultAuthorityClient.ReadResult.Committed.class,
                            measurement(results, scope, expected[0], second));
                    assertEquals(saved.receipt(), other.receipt());
                    assertEquals(saved.original(), other.original());
                    assertEquals(saved.contentSha256(), other.contentSha256());
                    var stored = frames.orElseThrow();
                    assertEquals(stored.versions().stream().filter(v -> v.objectKey().contains("/governance/quality/"))
                            .findFirst().orElseThrow(), saved.original());
                    assertEquals(saved.contentSha256(), Sha256Digests.sha256Hex(stored.readExact(saved.original(), LIMIT)));
                    var drop = new QualityRuleAuthorityClient.Drop("above_two", second);
                    assertEquals(second, writer.mutate(scope, drop, "DROP DATA QUALITY RULE above_two ON lake.sales.orders", oidc));
                    operations.add(drop);
                    var denied = new QualityResultAuthorityClient.ReadResult.Unavailable(
                            org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                    assertEquals(denied, measurement(results, scope, expected[0], ordinaryId));
                    assertEquals(denied, measurement(results, scope, expected[0], second));
                    System.out.println("PASS restart read by either rule matched the original, DROP blocked both lookups");
                }
                var create = new QualityRuleAuthorityClient.Create("nightly", "id > 0",
                        QualityRuleAuthorityClient.Severity.WARNING, Optional.empty(), Optional.of("0 0 * * *"));
                long id = writer.mutate(scope, create,
                        "CREATE DATA QUALITY RULE nightly ON lake.sales.orders CHECK (id > 0)"
                                + " SEVERITY WARNING SCHEDULE '0 0 * * *'", oidc);
                assertTrue(id > ordinaryId);
                var cut = horizon(first);
                assertTrue(cut.horizon() >= id);
                var ordinary = page(first, 0, cut.horizon());
                assertEquals(List.of(ordinaryId), ordinary.observedIds());
                assertTrue(ordinary.rows().isEmpty());
                var scheduled = page(first, ordinary.lastVisited(), cut.horizon());
                assertEquals(List.of(id), scheduled.observedIds());
                assertEquals(1, scheduled.rows().size());
                var selected = scheduled.rows().get(0);
                assertEquals(scope, selected.scope());
                assertEquals(1, selected.catalogRevision());
                assertEquals(id, selected.rule().ruleId());
                assertEquals(create, selected.rule().definition());
                assertTrue(owners.begin(LiveMaintenanceTerm.release("handoff", term), deadline())
                        .submit().getReceipt().getLeadership().getReleased());
                var next = owners.begin(LiveMaintenanceTerm.acquisition("successor"), deadline())
                        .submit().getReceipt().getLeadership();
                assertTrue(next.getEpoch() > term.getEpoch());
                denied(first);
                var current = authority.schedules(fence, next.getEpoch());
                assertEquals(scheduled.rows(), page(current, id - 1, id).rows());
                assertEquals(id, writer.mutate(scope, new QualityRuleAuthorityClient.Drop("nightly", id),
                        "DROP DATA QUALITY RULE nightly ON lake.sales.orders", oidc));
                var after = page(current, id - 1, id);
                assertTrue(after.rows().isEmpty() && after.observedIds().isEmpty());
                assertEquals(id, after.lastVisited());
                var retained = journal.versions();
                assertTrue(retained.containsAll(initial));
                versions = retained.stream().filter(item -> !initial.contains(item)).toList();
                var recorded = new java.util.HashSet<ExactObjectRevision>();
                operations.add(create);
                operations.add(new QualityRuleAuthorityClient.Drop("nightly", id));
                for (var action : operations) {
                    var end = deadline();
                    var guard = MetaCallDeadline.start(end, LIMIT);
                    var signer = issuer.sourceIssuerAuthority(source);
                    var custody = provider.queryJournalAuthority(execution);
                    var history = issuer.queryJournalAuthority(execution).readQueryHistory(signer,
                            new SourceIssuerIntentCodec.Owner(scope.tenant(), scope.principal()), LiveScheduledRule.operation(action),
                            signer.currentIssuerActor(end, guard), custody, custody.currentProviderActor(end, guard),
                            end, guard);
                    var proof = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptance.class, history);
                    assertEquals(Optional.of(true), proof.executionRetired(guard));
                    var record = proof.record();
                    var last = record.terminal().orElseThrow();
                    assertEquals(QueryJournalIntentCodec.TerminalState.FINISHED.tag(), last.state());
                    for (var ref : List.of(record.accepted().reference(), last.reference())) {
                        assertTrue(recorded.add(ref.revision()));
                        assertEquals(ref.contentSha256(), Sha256Digests.sha256Hex(journal.readExact(ref.revision(), LIMIT)));
                    }
                    proof.requireLive(guard);
                }
                assertEquals(Set.copyOf(versions()), recorded);
                System.out.println("PASS scheduled rule horizon=" + cut.horizon() + " id=" + id
                        + " epoch=" + term.getEpoch() + "->" + next.getEpoch()
                        + " old epoch rejected, exact lookup and DROP, exact MinIO journal versions=" + versions.size());
                return current;
            }
        }

        private static QualityResultAuthorityClient.ReadResult measurement(QualityResultAuthorityClient results,
                QualityRuleAuthorityClient.Scope scope, String executionId, long id) {
            var end = deadline();
            return results.read(scope, 1, executionId, id, end, MetaCallDeadline.start(end, LIMIT));
        }

        static void denied(QualityScheduleReader scan) {
            var end = deadline();
            assertEquals(new QualityScheduleReader.Unavailable(
                    org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED),
                    scan.horizon(end, MetaCallDeadline.start(end, LIMIT)));
        }

        private static QualityScheduleReader.Page horizon(QualityScheduleReader scan) {
            var end = deadline();
            return assertInstanceOf(QualityScheduleReader.Page.class,
                    scan.horizon(end, MetaCallDeadline.start(end, LIMIT)));
        }

        private static QualityScheduleReader.Page page(QualityScheduleReader scan, long after, long through) {
            var end = deadline();
            return assertInstanceOf(QualityScheduleReader.Page.class,
                    scan.page(after, through, 1, end, MetaCallDeadline.start(end, LIMIT)));
        }

        private static java.time.Instant deadline() {
            return MetaCallDeadline.absoluteAfter(LIMIT);
        }
    }

    static MetaDeploymentSettings.CoordinatorIdentity selectWriter(LiveQueryHostScenario.Deployment deployment) {
        var tls = deployment.coordinator();
        var root = deployment.root();
        var settings = new java.util.HashMap<>(Map.ofEntries(
                Map.entry("meta.client.host", tls.hostname()),
                Map.entry("meta.client.tls-server-name", tls.tlsServerName()),
                Map.entry("meta.client.port", Integer.toString(tls.port())),
                Map.entry("meta.client.cluster-incarnation", HEX.formatHex(root.clusterIncarnation())),
                Map.entry("meta.client.group-id", HEX.formatHex(root.groupId())),
                Map.entry("meta.client.scope-id", HEX.formatHex(root.scopeId())),
                Map.entry("meta.client.owner-epoch", Long.toString(root.ownerEpoch())),
                Map.entry("meta.client.directory-revision", Long.toString(root.directoryRevision())),
                Map.entry("meta.client.authority-epoch", Long.toString(root.authorityEpoch())),
                Map.entry("meta.client.root-ca", tls.rootCa().toString()),
                Map.entry("meta.client.certificate-chain", tls.certificateChain().toString()),
                Map.entry("meta.client.private-key", tls.privateKey().toString()),
                Map.entry("meta.client.peer-certificate-sha256", tls.peerCertificateSha256()),
                Map.entry("meta.client.coordinator.enrollment-ready-directory", deployment.directory().toString()),
                Map.entry("meta.client.authentication-issuer.certificate-chain",
                        deployment.issuer().certificateChain().toString()),
                Map.entry("meta.client.authentication-issuer.private-key", deployment.issuer().privateKey().toString()),
                Map.entry("meta.client.query-journal-provider.certificate-chain",
                        deployment.provider().certificateChain().toString()),
                Map.entry("meta.client.query-journal-provider.private-key",
                        deployment.provider().privateKey().toString()),
                Map.entry("meta.client.task-window.certificate-chain",
                        deployment.taskWindow().certificateChain().toString()),
                Map.entry("meta.client.task-window.private-key",
                        deployment.taskWindow().privateKey().toString())));
        deployment.catalogProvider().ifPresent(provider -> {
            settings.put("meta.client.catalog-config-provider.certificate-chain", provider.certificateChain().toString());
            settings.put("meta.client.catalog-config-provider.private-key", provider.privateKey().toString());
        });
        deployment.semanticProvider().ifPresent(definition -> {
            settings.put("meta.client.semantic-definition-provider.certificate-chain",
                    definition.certificateChain().toString());
            settings.put("meta.client.semantic-definition-provider.private-key", definition.privateKey().toString());
        });
        deployment.qualityProvider().ifPresent(result -> {
            settings.put("meta.client.quality-result-provider.certificate-chain", result.certificateChain().toString());
            settings.put("meta.client.quality-result-provider.private-key", result.privateKey().toString());
        });
        return MetaDeploymentSettings.selectCoordinator(PangrovaConfiguration.fromYaml(settings)).orElseThrow();
    }
}
