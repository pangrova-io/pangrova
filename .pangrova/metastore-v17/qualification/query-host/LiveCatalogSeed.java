package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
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
record LiveCatalogSeed(VersionedTestBucket bucket, boolean alter, Optional<VersionedTestBucket> warehouse,
        Optional<Schedule> schedule) implements LiveQueryHostScenario.CatalogSeed {
    private static final String QUERY = "catalog-create";
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final HexFormat HEX = HexFormat.of();

    private String warehouseUri() {
        var location = warehouse.orElseThrow().location();
        return "s3://" + location.profile().bucket() + "/" + location.baseKey();
    }

    private CatalogDescriptor descriptor(long revision) {
        if (warehouse.isPresent()) {
            return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("type", "meta", "warehouse", warehouseUri()), "original",
                    Set.of("tenant-a"), "iceberg-inc", revision, CatalogDeploymentUse.SERVING);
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
        var projection = new CatalogProjection(original.name(), original.provider(), original.incarnationId(),
                CatalogCellVerifier.CatalogType.CONNECTOR, CatalogCellVerifier.CatalogState.ACTIVE,
                CatalogCellVerifier.CatalogUse.SERVING, 1, List.of("tenant-a"), Optional.empty(),
                warehouse.map(ignored -> new CatalogCellVerifier.NativeFormatOwner(true,
                        com.google.protobuf.ByteString.copyFromUtf8("managed-iceberg"))));
        var fingerprint = CatalogDeploymentFingerprint.checksum(original.sourceDeclaration()).getDigest();
        try (var access = bucket.newProvider()) {
            var accessor = access.accessor(location.profile());
            var intent = ReservedObjectTransfer.preflight(accessor, location, path, bytes.length,
                    Sha256Digests.sha256Hex(bytes));
            var target = new TransferTarget(intent.target(), intent.sha256());
            var draft = new DraftIntent(QUERY, "tenant-a", "lake-owner", owner, Optional.empty(),
                    new CatalogDraft(projection, target, HEX.formatHex(fingerprint.toByteArray())));
            var subject = LiveCatalogChange.attest(issuer.sourceIssuerAuthority(source), draft,
                    warehouse.isPresent() ? "CREATE CATALOG lake WITH (connector = 'iceberg', type = 'meta', warehouse = '"
                            + warehouseUri() + "')" : "CREATE CATALOG lake WITH (connector = 'lance', warehouse = 's3://bucket/lake')",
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
        if (warehouse.isPresent()) createQualityTable(coordinator.managedIcebergCatalogAuthority(source));
        session.beginDrain(end);
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, session.retire(end).getLifecycle());
        System.out.println("PASS initial catalog revision published through authenticated SDK and MinIO");
    }

    private void createQualityTable(ManagedIcebergCatalogAuthorityClient client) throws IOException {
        var location = warehouse.orElseThrow().location();
        String root = warehouseUri() + "/sales/orders";
        var schema = new org.apache.iceberg.Schema(org.apache.iceberg.types.Types.NestedField.required(
                1, "id", org.apache.iceberg.types.Types.LongType.get()));
        var table = org.apache.iceberg.TableMetadata.newTableMetadata(schema,
                org.apache.iceberg.PartitionSpec.unpartitioned(), root, Map.of("format-version", "2"));
        var bytes = org.apache.iceberg.TableMetadataParser.toJson(table).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String path = "sales/orders/metadata/00000-" + table.uuid() + ".metadata.json";
        try (var access = warehouse.orElseThrow().newProvider()) {
            var store = access.accessor(location.profile());
            var planned = ReservedObjectTransfer.preflight(store, location, path, bytes.length,
                    Sha256Digests.sha256Hex(bytes));
            var actual = ReservedObjectTransfer.putOriginal(store, location, path, planned.target(),
                    new ByteArrayInputStream(bytes), "application/json", LIMIT);
            assertArrayEquals(bytes, warehouse.orElseThrow().readExact(actual, LIMIT));
        }
        var uuid = java.util.UUID.fromString(table.uuid());
        for (var action : List.<ManagedIcebergCatalogIntentCodec.Action>of(
                new ManagedIcebergCatalogIntentCodec.CreateNamespace("sales", Map.of()),
                new ManagedIcebergCatalogIntentCodec.CreateTable("sales", "orders", uuid,
                        root, warehouseUri() + "/" + path, 2))) {
            var intent = client.intent("tenant-a", "lake-owner", "lake", "iceberg-inc", 1, action);
            var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
            var result = client.mutate(intent, com.google.protobuf.ByteString.copyFromUtf8("quality-" + action.tag()),
                    deadline, MetaCallDeadline.start(deadline, LIMIT));
            assertTrue(result instanceof ManagedIcebergCatalogAuthorityClient.Committed, result::toString);
        }
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var result = client.read("tenant-a", "lake-owner", "lake", "iceberg-inc", 1,
                new ManagedIcebergCatalogAuthorityClient.TableById(uuid), deadline, MetaCallDeadline.start(deadline, LIMIT));
        assertTrue(result instanceof ManagedIcebergCatalogAuthorityClient.Observation, result::toString);
        var row = ((ManagedIcebergCatalogAuthorityClient.Observation) result).value().tables().get(0);
        assertEquals(table.uuid(), row.tableUuid());
        assertEquals(warehouseUri() + "/" + path, row.metadataLocation());
        System.out.println("PASS quality managed Iceberg UUID " + uuid + " matches exact MinIO metadata");
    }

    private static String path(CatalogDescriptor descriptor, byte[] bytes) {
        return Sha256Digests.sha256Hex(descriptor.name()) + "/" + Sha256Digests.sha256Hex(descriptor.incarnationId())
                + "/" + descriptor.revision() + "/" + Sha256Digests.sha256Hex(bytes) + ".json";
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
        if (warehouse.isPresent()) {
            verifyRevocation(reader, coordinator, source, revokeReader);
        } else {
            reader.beginDrain(end);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, reader.retire(end).getLifecycle());
        }
        System.out.println("PASS independent restart observed revision " + lastRevision + " and every exact MinIO version");
    }

    private void verifyRevocation(CoordinatorMembershipSession reader, MetaClient coordinator, MetaRoute source,
            Runnable revokeReader) throws Exception {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        var acl = coordinator.sourceCatalogAuthority(source).readCatalogAcl("tenant-a", "lake-owner",
                Optional.empty(), java.util.OptionalLong.empty(), end, MetaCallDeadline.start(end, LIMIT));
        assertTrue(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl, acl::toString);
        var verified = (SourceCatalogAuthorityClient.VerifiedCatalogAcl) acl;
        var store = warehouse.orElseThrow();
        var bytes = store.readExact(store.versions().get(0), LIMIT);
        var metadata = org.apache.iceberg.TableMetadataParser.fromJson(new String(bytes,
                java.nio.charset.StandardCharsets.UTF_8));
        var scope = new QualityRuleAuthorityClient.Scope("tenant-a", "lake-owner",
                verified.observation().authorizationRevision(), "lake", "iceberg-inc", "sales", "orders",
                java.util.UUID.fromString(metadata.uuid()));
        verified.requireLive();
        var client = coordinator.qualityRuleAuthority(source);
        var result = client.read(scope, 1, Optional.empty(), 1, end, MetaCallDeadline.start(end, LIMIT));
        assertTrue(result instanceof QualityRuleAuthorityClient.Page, result::toString);
        var rules = ((QualityRuleAuthorityClient.Page) result).rows();
        assertEquals(1, rules.size());
        assertEquals("positive", rules.get(0).definition().name());
        var active = schedule.orElseThrow().verify(coordinator, reader, source, scope, rules.get(0).ruleId());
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
        private List<ExactObjectRevision> versions = List.of();

        Schedule(VersionedTestBucket journal) {
            this.journal = journal;
        }

        void observe(LiveQueryHostScenario.Deployment deployment, LiveQueryHostScenario.Observation observed) {
            this.deployment = deployment;
            registry = observed.registry();
            execution = observed.execution();
        }

        List<ExactObjectRevision> versions() {
            assertEquals(4, versions.size());
            return versions;
        }

        QualityScheduleReader verify(MetaClient coordinator, CoordinatorMembershipSession reader,
                MetaRoute source, QualityRuleAuthorityClient.Scope scope, long ordinaryId) throws Exception {
            var initial = journal.versions();
            assertEquals(18, initial.size());
            var fence = reader.expectedPrivatePeerFence();
            var owners = coordinator.executionOwner(execution, fence, 8);
            var authority = coordinator.qualityRuleAuthority(source);
            var term = owners.begin(LiveMaintenanceTerm.acquisition("schedule"), deadline())
                    .submit().getReceipt().getMaintenance();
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
                        .submit().getReceipt().getMaintenance().getReleased());
                var next = owners.begin(LiveMaintenanceTerm.acquisition("successor"), deadline())
                        .submit().getReceipt().getMaintenance();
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
                for (var tag : List.of(create.tag(), new QualityRuleAuthorityClient.Drop("nightly", id).tag())) {
                    var end = deadline();
                    var guard = MetaCallDeadline.start(end, LIMIT);
                    var signer = issuer.sourceIssuerAuthority(source);
                    var custody = provider.queryJournalAuthority(execution);
                    var history = issuer.queryJournalAuthority(execution).readQueryHistory(signer,
                            new SourceIssuerIntentCodec.Owner(scope.tenant(), scope.principal()), "schedule-rule-" + tag,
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
                        + " old epoch rejected, exact lookup and DROP, four exact MinIO journal versions");
                return current;
            }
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
        var provider = deployment.catalogProvider().orElseThrow();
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
                Map.entry("meta.client.catalog-config-provider.certificate-chain",
                        provider.certificateChain().toString()),
                Map.entry("meta.client.catalog-config-provider.private-key", provider.privateKey().toString())));
        deployment.semanticProvider().ifPresent(definition -> {
            settings.put("meta.client.semantic-definition-provider.certificate-chain",
                    definition.certificateChain().toString());
            settings.put("meta.client.semantic-definition-provider.private-key", definition.privateKey().toString());
        });
        return MetaDeploymentSettings.selectCoordinator(PangrovaConfiguration.fromYaml(settings)).orElseThrow();
    }
}
