package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Paimon serving picks up the live session, original Meta owner and exact retained membership. */
class MetaPaimonServingCatalogTest {
    private static final Map<String, String> PROPERTIES = Map.of(
            "warehouse", "s3://bucket/warehouse", "type", "meta");
    private static final CatalogDescriptor DESCRIPTOR = new CatalogDescriptor("lake", CatalogType.CONNECTOR,
            "paimon", CatalogState.ACTIVE, PROPERTIES, "", Set.of("tenant"), "paimon-inc", 2);

    @Test
    void noReadOrHoldMayUseAnAbsentSession() {
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible(), new FakeAuthority());
        var wired = new MetaNativeSourceCatalog(DESCRIPTOR, eligible(), new MetaStageFileAuthority(), host);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
        var fixture = new Fixture();
        var serving = wired.paimonServingCatalog();
        for (var absent : java.util.Arrays.asList(null, sessionWithoutAuthority())) {
            assertThatThrownBy(() -> serving.select(absent, key, OptionalLong.empty()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.initial(absent, key)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.tables(absent, "tenant")).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.pin(absent, fixture.publication, datasetOwner()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.validate(absent, fixture.publication, datasetOwner()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.revoke(absent, fixture.publication, datasetOwner()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.acceptedRequest(absent, fixture.publication, datasetOwner()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.members(absent, fixture.publication, datasetOwner(), 0, 1))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> serving.requireFiles(absent, fixture.publication, datasetOwner(), List.of()))
                    .isInstanceOf(AccessDeniedException.class);
        }
    }

    @Test
    void tenantOfTheRequestedKeyMustMatchBeforeAnyObservationOrPin() {
        var authority = new FakeAuthority();
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible(), authority);
        var serving = new MetaNativeSourceCatalog(DESCRIPTOR, eligible(), new MetaStageFileAuthority(), host)
                .paimonServingCatalog();
        var foreign = new SourceTableKey("other", new SchemaTableName("db", "events"));
        assertThatThrownBy(() -> serving.select(session(), foreign, OptionalLong.of(1)))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> serving.initial(session(), foreign)).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> serving.tables(session(), null)).isInstanceOf(AccessDeniedException.class);
        assertThat(authority.observations).isZero();
    }

    @Test
    void authorizationRejectsForeignTenantPrincipalCatalogDeploymentAndRevision() {
        var fixture = new Fixture();
        var observation = new FakeObservation();
        var authority = new FakeAuthority(observation);
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible(), authority);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "events"));

        assertThatThrownBy(() -> host.select(session("other", "alice", "lake", false), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> host.select(session("tenant", "alice", "other", false), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> host.select(session("tenant", "alice", "lake", true), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> host.select(sessionWithoutAuthority(), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class);

        observation.principal = "other";
        assertThatThrownBy(() -> host.select(session(), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("ACL identity");
        observation.principal = "alice";

        observation.snapshot =
                new CatalogSnapshot("lake", "paimon-inc", 1, "", "paimon", "CONNECTOR", "ACTIVE",
                        "SERVING", Set.of("tenant"));
        assertThatThrownBy(() -> host.select(session(), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("deployment or revision");
        observation.snapshot =
                new CatalogSnapshot("lake", "other-inc", DESCRIPTOR.revision(), "", "paimon", "CONNECTOR",
                        "ACTIVE", "SERVING", Set.of("tenant"));
        assertThatThrownBy(() -> host.select(session(), key, OptionalLong.empty()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("deployment or revision");
    }

    @Test
    void historyRechecksTheOriginalBoundaryAndCurrentAuthorityOnEveryPage() {
        var fixture = new Fixture();
        var authority = new FakeAuthority();
        var reads = new FakeReads(fixture);
        authority.reads = reads;
        var eligible = new MetaNativeDatasetAuthorities.EligibleReads(ignored -> false, ignored -> true,
                ignored -> false, ignored -> false);
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible, authority);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
        var caller = session();
        var boundary = fixture.publication;
        assertThat(host.historyPage(caller, key, boundary, 0, 64)).containsExactly(boundary);
        assertThat(host.historyPage(caller, key, boundary, 1, 1)).isEmpty();
        assertThatThrownBy(() -> host.historyPage(caller, key, boundary, 0, 65))
                .isInstanceOf(IllegalArgumentException.class);
        var renamed = new SourceTableKey("tenant", new SchemaTableName("db", "renamed"));
        assertThatThrownBy(() -> host.historyPage(caller, renamed, boundary, 0, 1))
                .isInstanceOf(AccessDeniedException.class);
        var different = new PaimonRetainedPublication(boundary.root(), UUID.randomUUID(), boundary.snapshot(),
                boundary.fingerprint(), boundary.requestSha256(), boundary.membershipSha256(), boundary.memberCount());
        assertThatThrownBy(() -> host.historyPage(caller, key, different, 0, 1))
                .isInstanceOf(AccessDeniedException.class);
        var unqualified = new MetaPaimonServingHost(DESCRIPTOR, eligible(), authority);
        assertThatThrownBy(() -> unqualified.historyPage(caller, key, boundary, 0, 1))
                .isInstanceOf(AccessDeniedException.class);
        authority.observation.principal = "revoked";
        assertThatThrownBy(() -> host.historyPage(caller, key, boundary, 1, 1))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void selectTablesAndDatasetHoldsDelegateToTheOriginalOwners() {
        var fixture = new Fixture();
        var observation = new FakeObservation();
        var authority = new FakeAuthority(observation);
        var reads = new FakeReads(fixture);
        var pins = new FakePins();
        authority.reads = reads;
        authority.pins = pins;
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible(), authority);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
        var session = session();

        assertThat(host.select(session, key, OptionalLong.empty()))
                .contains(fixture.selected);
        assertThat(reads.owner).isSameAs(session.getQueryAuthority().orElseThrow());
        assertThat(reads.observation).isSameAs(observation);

        observation.schemas = List.of("db", "empty");
        observation.tables.put("db", List.of("events"));
        observation.tables.put("empty", List.of("hidden"));
        observation.showTables.put("empty", false);
        assertThat(host.tables(session, "tenant")).containsExactly(new SchemaTableName("db", "events"));

        var before = fixture.publication;
        var owner = datasetOwner();
        host.pin(session, before, owner);
        host.validate(session, before, owner);
        assertThat(pins.pins).containsExactly(Map.entry(owner, before));
        assertThat(pins.validations).containsExactly(Map.entry(owner, before));

        pins.requireClaim = false;
        host.revoke(sessionForCleanup(), before, owner);
        assertThat(pins.revocations).containsExactly(Map.entry(owner, before));
    }

    @Test
    void queryHoldRequiresItsExactPublicationAndOriginalOwner() {
        var fixture = new Fixture();
        var observation = new FakeObservation();
        var authority = new FakeAuthority(observation);
        var reads = new FakeReads(fixture);
        var pins = new FakePins();
        authority.reads = reads;
        authority.pins = pins;
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible(), authority);
        var owner = new SnapshotPinOwner("hold-owner", 0, "q");

        assertThatThrownBy(() -> host.validate(session(), fixture.publication, owner))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("exact held publication owner");
        assertThatThrownBy(() -> host.revoke(sessionForCleanup(), fixture.publication, owner))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("exact held publication owner");

        reads.empty = true;
        assertThatThrownBy(() -> host.pin(session(), fixture.publication, owner))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("original accepted publication");
        reads.empty = false;
        host.pin(session(), fixture.publication, owner);
        assertThat(host.acceptedRequest(session(), fixture.publication, owner))
                .isEqualTo(fixture.parent.accepted());
        assertThat(host.members(session(), fixture.publication, owner, 0, 10))
                .containsExactlyElementsOf(fixture.receipts);
        assertThat(host.requireFiles(session(), fixture.publication, owner, List.of(fixture.candidate)))
                .extracting(PaimonRetainedFileRead::member)
                .containsExactly(fixture.receipts.get(0));
        host.validate(session(), fixture.publication, owner);
        host.revoke(sessionForCleanup(), fixture.publication, owner);
        assertThatThrownBy(() -> host.validate(session(), fixture.publication, owner))
                .isInstanceOf(SecurityException.class);
        assertThat(pins.pins).isEmpty();

        // A foreign publication deployment is refused before any authority lookup.
        var foreign = new Fixture(new SourceCatalogDeployment("lake", "other-inc", 2));
        assertThatThrownBy(() -> host.pin(session(), foreign.publication, owner))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("serving deployment");
    }

    @Test
    void releaseRefusesMissingClaimAndPositiveDatasetPinIsRequired() {
        var fixture = new Fixture();
        var authority = new FakeAuthority(new FakeObservation());
        var pins = new FakePins();
        pins.requireClaim = true;
        authority.pins = pins;
        var host = new MetaPaimonServingHost(DESCRIPTOR, eligible(), authority);
        var owner = datasetOwner();
        assertThatThrownBy(() -> host.revoke(sessionForCleanup(), fixture.publication, owner))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("release claim");
        pins.requireClaim = false;
        host.pin(session(), fixture.publication, owner);
        host.revoke(sessionForCleanup(), fixture.publication, owner);
    }

    @Test
    void fileCandidatesMustMatchTheExactRetainedMembershipAndDeclaration() {
        var fixture = new Fixture();
        assertThat(MetaPaimonServingHost.resolveFiles(fixture.publication, fixture.declaration,
                fixture.receipts, List.of(fixture.candidate)))
                .hasSize(1)
                .allSatisfy(file -> {
                    assertThat(file.publication()).isEqualTo(fixture.publication);
                    assertThat(file.candidate()).isEqualTo(fixture.candidate);
                    assertThat(file.member()).isEqualTo(fixture.receipts.get(0));
                });

        var duplicate = new PaimonRetainedFileRead.Candidate(List.of(0L),
                fixture.candidate.descriptor());
        assertThatThrownBy(() -> MetaPaimonServingHost.resolveFiles(fixture.publication,
                fixture.declaration, fixture.receipts, List.of(fixture.candidate, duplicate)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("repeats");
        assertThatThrownBy(() -> MetaPaimonServingHost.resolveFiles(fixture.publication,
                fixture.declaration, fixture.receipts, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaPaimonServingHost.resolveFiles(fixture.publication,
                fixture.declaration, List.of(fixture.receipts.get(0)), List.of(fixture.candidate)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("membership");

        var altered = new SourceCatalogDeclaration(fixture.declaration.deployment(), "paimon",
                Map.of("warehouse", "s3://other/warehouse", "type", "meta"),
                fixture.declaration.allowedTenants());
        assertThatThrownBy(() -> MetaPaimonServingHost.resolveFiles(fixture.publication,
                altered, fixture.receipts, List.of(fixture.candidate)))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("declaration");

        var oversized = new Fixture(1);
        var foreignOrdinal = new PaimonRetainedFileRead.Candidate(List.of(1L),
                oversized.candidate.descriptor());
        assertThatThrownBy(() -> MetaPaimonServingHost.resolveFiles(oversized.publication,
                oversized.declaration, oversized.receipts, List.of(foreignOrdinal)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static MetaNativeDatasetAuthorities.EligibleReads eligible() {
        return new MetaNativeDatasetAuthorities.EligibleReads(ignored -> false, ignored -> false,
                ignored -> false, ignored -> false);
    }

    private static SnapshotPinOwner datasetOwner() {
        return SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("dataset-version"));
    }

    private static ConnectorSession session() {
        return session("tenant", "alice", "lake", false);
    }

    private static ConnectorSession sessionForCleanup() {
        return session("tenant", "alice", "lake", true);
    }

    private static ConnectorSession session(String tenant, String user, String catalog, boolean closed) {
        var owner = new Owner("q", closed);
        return new ConnectorSession() {
            @Override public String getUser() { return user; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() {
                return Map.of("tenant_id", tenant, "queryId", owner.queryId());
            }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
    }

    private static ConnectorSession sessionWithoutAuthority() {
        return new ConnectorSession() {
            @Override public String getUser() { return "alice"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }

    private static final class Owner implements ConnectorQueryAuthority {
        private final String queryId;
        private final boolean closed;

        Owner(String queryId, boolean closed) {
            this.queryId = queryId;
            this.closed = closed;
        }

        @Override public String queryId() { return queryId; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() {}
        @Override public ConnectorQueryOperation enterOperation() {
            if (closed) throw new IllegalStateException("closed");
            return () -> { };
        }
    }

    private static final class FakeObservation implements MetaPaimonServingHost.Observation {
        String tenant = "tenant";
        String principal = "alice";
        CatalogSnapshot snapshot = new CatalogSnapshot("lake", DESCRIPTOR.incarnationId(), DESCRIPTOR.revision(),
                "", "paimon", "CONNECTOR", "ACTIVE", "SERVING", Set.of("tenant"));
        List<String> schemas = List.of();
        Map<String, List<String>> tables = new java.util.HashMap<>();
        Map<String, Boolean> showTables = new java.util.HashMap<>();

        @Override public String tenant() { return tenant; }
        @Override public String principal() { return principal; }
        @Override public Optional<CatalogSnapshot> catalog(String name) {
            return "lake".equals(name) ? Optional.of(snapshot) : Optional.empty();
        }
        @Override public boolean canShowSchemas(String catalog) { return true; }
        @Override public boolean canAccessSchema(String catalog, String schema) { return true; }
        @Override public boolean canShowTables(String catalog, String schema) {
            return showTables.getOrDefault(schema, true);
        }
        @Override public List<String> visibleNames(CatalogSnapshot snapshot, Optional<String> schema) {
            return schema.isEmpty() ? schemas : tables.getOrDefault(schema.orElseThrow(), List.of());
        }
        @Override public void requireDeployment(CatalogSnapshot snapshot) {
            if (!snapshot.name().equals("lake") || !snapshot.incarnationId().equals(DESCRIPTOR.incarnationId())
                    || snapshot.revision() != DESCRIPTOR.revision()) {
                throw new AccessDeniedException("Paimon catalog deployment is no longer current");
            }
        }
        @Override public void requireLive() {}
    }

    private static final class FakeAuthority implements MetaPaimonServingHost.Authority {
        final FakeObservation observation;
        int observations;
        MetaPaimonServingHost.ServingReads reads;
        FakePins pins;

        FakeAuthority() {
            this(new FakeObservation());
        }

        FakeAuthority(FakeObservation observation) {
            this.observation = observation;
        }

        @Override public MetaPaimonServingHost.Observation observe(String tenant, String principal) {
            observations++;
            return observation;
        }
        @Override public Optional<MetaPaimonServingHost.ServingReads> reads() {
            return Optional.ofNullable(reads);
        }
        @Override public MetaPaimonServingHost.DatasetPins datasets() {
            if (pins == null) throw new UnsupportedOperationException("No Dataset owner installed");
            return pins;
        }
    }

    private static final class FakeReads implements MetaPaimonServingHost.ServingReads {
        private final Fixture fixture;
        boolean empty;
        ConnectorQueryAuthority owner;
        MetaPaimonServingHost.Observation observation;

        FakeReads(Fixture fixture) {
            this.fixture = fixture;
        }

        @Override public Optional<MetaPaimonServingHost.ServingView> select(
                MetaPaimonServingHost.Observation observation, QualifiedTableName key,
                OptionalLong snapshot, ConnectorQueryAuthority owner, ConnectorSession session) {
            this.owner = owner;
            this.observation = observation;
            if (empty) return Optional.empty();
            if (!key.catalog().equals("lake") || !key.schema().equals("db") || !key.table().equals("events")
                    || snapshot.isPresent() && snapshot.getAsLong() != fixture.publication.snapshot()) {
                throw new SecurityException("Unexpected Paimon selection");
            }
            return Optional.of(new MetaPaimonServingHost.ServingView(fixture.selected, fixture.parent));
        }

        @Override public Optional<PaimonServingCatalog.Initial> initial(
                MetaPaimonServingHost.Observation observation, QualifiedTableName key,
                ConnectorQueryAuthority owner, ConnectorSession session) {
            return Optional.empty();
        }
    }

    private static final class FakePins implements MetaPaimonServingHost.DatasetPins {
        final List<Map.Entry<SnapshotPinOwner, PaimonRetainedPublication>> pins = new ArrayList<>();
        final List<Map.Entry<SnapshotPinOwner, PaimonRetainedPublication>> validations = new ArrayList<>();
        final List<Map.Entry<SnapshotPinOwner, PaimonRetainedPublication>> revocations = new ArrayList<>();
        boolean requireClaim;

        @Override public void pin(String tenant, String principal, PaimonRetainedPublication publication,
                SnapshotPinOwner owner) {
            pins.add(Map.entry(owner, publication));
        }
        @Override public void validate(String tenant, String principal, PaimonRetainedPublication publication,
                SnapshotPinOwner owner) {
            validations.add(Map.entry(owner, publication));
        }
        @Override public void revoke(String tenant, String principal, PaimonRetainedPublication publication,
                SnapshotPinOwner owner) {
            if (requireClaim) throw new SecurityException("Missing Paimon release claim");
            revocations.add(Map.entry(owner, publication));
        }
    }

    /** One exact accepted publication, parents, declaration and selected physical candidate. */
    private static final class Fixture {
        final SourceCatalogDeployment deployment;
        final CatalogObjectMembership.Scope scope;
        final List<CatalogObjectMembership.Receipt> receipts;
        final PaimonRetainedPublication publication;
        final MetaPaimonParent parent;
        final SourceCatalogDeclaration declaration;
        final PaimonServingCatalog.Selected selected;
        final PaimonRetainedFileRead.Candidate candidate;

        Fixture() {
            this(null, 2);
        }

        Fixture(int memberCount) {
            this(null, memberCount);
        }

        Fixture(SourceCatalogDeployment deployment) {
            this(deployment, 2);
        }

        Fixture(SourceCatalogDeployment deployment, int memberCount) {
            this.deployment = deployment == null ? new SourceCatalogDeployment("lake", "paimon-inc", 2) : deployment;
            var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                    StorageType.S3, "s3://bucket/warehouse/pg-table", "", "us-east-1", Map.of(), Map.of());
            scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(),
                    "s3://bucket/warehouse/pg-table");
            var tableUuid = UUID.fromString("11111111-1111-1111-1111-111111111111");
            var allReceipts = new ArrayList<CatalogObjectMembership.Receipt>();
            for (int index = 0; index < 2; index++) {
                var key = "data-" + index + ".parquet";
                allReceipts.add(new CatalogObjectMembership.Receipt(scope.namespaceId(),
                        scope.tableRoot() + "/" + key, "version-" + index, 200, "e".repeat(64)));
            }
            receipts = List.copyOf(allReceipts.subList(0, memberCount));
            var membership = CatalogObjectMembership.retained(scope, receipts.iterator()).digest(scope);
            byte[] wire = "paimon-request".getBytes(StandardCharsets.UTF_8);
            var requestDigest = HexFormat.of().formatHex(PaimonCatalogProposal.newRequestDigest().digest(wire));
            var schemaFingerprint = Sha256Digests.sha256Hex("schema");
            var root = new PaimonRetainedPublication.Root(this.deployment, "tenant", tableUuid, "main",
                    "db", "events", scope, 1, schemaFingerprint);
            var proposal = new PaimonCatalogProposal(tableUuid, "main", scope, UUID.randomUUID(), 0,
                    "b".repeat(64), requestDigest, wire, membership);
            publication = new PaimonRetainedPublication(root, UUID.fromString("22222222-2222-2222-2222-222222222222"),
                    1, "b".repeat(64), requestDigest, membership, memberCount);
            var accepted = new PaimonAcceptedRequest(publication, proposal, PaimonAcceptedRequestKind.APPEND);
            parent = new MetaPaimonParent(accepted, receipts);
            declaration = new SourceCatalogDeclaration(this.deployment, "paimon", PROPERTIES,
                    Set.of("tenant"), null);
            var seedJson = "{}";
            var seed = new PaimonInitialSchema(schemaFingerprint,
                    PaimonInitialSchema.expectedUri(scope.tableRoot(), root.schemaId()), seedJson,
                    Sha256Digests.sha256Hex(seedJson));
            selected = new PaimonServingCatalog.Selected(publication, seed, declaration);
            candidate = candidate(new FileSplitBuilder(location, declaration).split(0, 0));
        }

        private PaimonRetainedFileRead.Candidate candidate(org.pangrova.protocol.v2.DataSplit descriptor) {
            return new PaimonRetainedFileRead.Candidate(List.of(0L), descriptor);
        }
    }

    private record FileSplitBuilder(ObjectLocation location, SourceCatalogDeclaration declaration) {
        org.pangrova.protocol.v2.DataSplit split(int index, int snapshot) {
            var key = "data-" + index + ".parquet";
            var uri = "s3://bucket/warehouse/pg-table/" + key;
            var scan = PhysicalFileScanDetail.newBuilder().setFileSchemaId(1).setPhysicalRows(2).setRowEnd(2)
                    .setSchemaEvolution(SchemaEvolution.getDefaultInstance());
            var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                    .setPhysicalFileScan(scan).setPaimon(PaimonSplitDetail.newBuilder()
                            .setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND).setSnapshotId(snapshot + 1)
                            .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                            .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                            .setMergePolicy(PaimonMergePolicy.getDefaultInstance())
                            .addLsmLevels(LsmLevelDetail.newBuilder().setTotalRecordCount(2)
                                    .addFiles(PhysicalFileReference.newBuilder().setOpaqueLocation(uri)
                                            .setFileSize(200).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                            .setScan(scan)))).build();
            var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                    "paimon", "lake.db.events", "1", uri, uri, 0, 200, Map.of(), detail)).toBuilder()
                    .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                            .setCatalogIncarnationId(declaration.deployment().incarnation())
                            .setCatalogRevision(declaration.deployment().revision())
                            .setConnectorProvider("paimon")
                            .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)))
                    .build();
            return ExactSourceReadContract.attach(raw, location.exactRevision(key, "version-" + index, 200));
        }
    }
}
