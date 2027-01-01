package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.metastore.client.IcebergInputReader.Column;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.PaimonPublicationReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Snapshot;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.security.api.authorization.TableReadPolicySource.MetadataScope;
import org.pangrova.security.api.authorization.TableReadPolicySource.Target;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaTableReadAuthorizationTest {
    private final UUID uuid = UUID.randomUUID();
    private final String root = "s3://bucket/orders";
    private final String digest = "ab".repeat(32);
    private final MetadataReceipt receipt = new MetadataReceipt(root + "/metadata/v2.json",
            new ExactObjectRevision(StorageType.S3, "44".repeat(32), "orders/metadata/v2.json", "v1", 200), digest);
    private final SelectedTableRead selected = new SelectedTableRead("tenant", "alice", 7,
            new SourceCatalogDeployment("lake", "inc", 1), new QualifiedTableName("lake", "sales", "orders"),
            new TableIdentity(ConnectorFormat.ICEBERG.formatName(), uuid.toString(), root, "schema"), 2, 3, digest, receipt);

    private Input input(UUID id, long snapshot, boolean readable) {
        var table = new Table("sales", "orders", id.toString(), root, receipt.uri(), null, 2, 2);
        return new Input(id, table, new Snapshot(2, snapshot, digest), receipt.revision(), receipt.sha256(),
                Optional.empty(), Optional.empty(), List.of(), Optional.of("id > 0"),
                List.of(new Column(1, "id", readable, Optional.empty(), java.util.Map.of()),
                        new Column(2, "amount", true, Optional.of("0"), java.util.Map.of())), 0, Instant.now().plusSeconds(1));
    }

    private Input unfilteredInput(List<Column> columns) {
        var table = new Table("sales", "orders", uuid.toString(), root, receipt.uri(), null, 2, 2);
        return new Input(uuid, table, new Snapshot(2, 3, digest), receipt.revision(), receipt.sha256(),
                Optional.empty(), Optional.empty(), List.of(), Optional.empty(), columns, 0,
                Instant.now().plusSeconds(1));
    }

    @Test
    void consumesCapturedFilterAndMasksAndRejectsMissingFields() {
        var policy = MetaTableReadAuthorization.Policy.require(selected, input(uuid, 3, true));
        assertThat(policy.rowFilter()).contains("id > 0");
        assertThat(policy.mask("id")).isEmpty();
        assertThat(policy.mask("amount")).contains("0");
        assertThatThrownBy(() -> policy.mask("other")).isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(policy::requireUnfilteredMetadata)
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void unfilteredMetadataRequiresFullSelectWithoutFilterOrApplicableMask() {
        var plain = new Column(1, "id", true, Optional.empty(), java.util.Map.of());
        var unfiltered = MetaTableReadAuthorization.Policy.require(selected, unfilteredInput(List.of(plain)));
        assertThatCode(unfiltered::requireUnfilteredMetadata).doesNotThrowAnyException();

        var filtered = new Input(uuid,
                new Table("sales", "orders", uuid.toString(), root, receipt.uri(), null, 2, 2),
                new Snapshot(2, 3, digest), receipt.revision(), receipt.sha256(), Optional.empty(),
                Optional.empty(), List.of(), Optional.of("id > 0"), List.of(plain), 0,
                Instant.now().plusSeconds(1));
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.require(selected, filtered)
                .requireUnfilteredMetadata()).isInstanceOf(AuthorizationDeniedException.class);

        for (var blocked : List.of(
                new Column(1, "id", true, Optional.of("NULL"), java.util.Map.of()),
                new Column(1, "id", true, Optional.empty(), java.util.Map.of("pii_type", "PII_EMAIL")),
                new Column(1, "id", true, Optional.of("NULL"), java.util.Map.of("pii_type", "PII_EMAIL")),
                new Column(1, "id", false, Optional.empty(), java.util.Map.of()))) {
            assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.require(selected,
                    unfilteredInput(List.of(blocked))).requireUnfilteredMetadata())
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void rejectsRecreationSnapshotDriftAndPartialPermissions() {
        for (var changed : List.of(input(UUID.randomUUID(), 3, true), input(uuid, 4, true), input(uuid, 3, false))) {
            assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.require(selected, changed))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void exactMetadataReadChecksDeploymentTenantUuidAndSchemaBeforeExposingPolicies() {
        var scope = new MetadataScope(selected.deployment(), selected.tenant(), selected.identity());
        var policy = MetaReadPolicyScopes.requireExact(scope, selected, input(uuid, 3, true));
        assertThat(policy.rowFilter()).contains("id > 0");
        assertThat(policy.mask("amount")).contains("0");
        for (var altered : List.of(
                new MetadataScope(selected.deployment(), "other", selected.identity()),
                new MetadataScope(new SourceCatalogDeployment("lake", "other", 1), "tenant", selected.identity()),
                new MetadataScope(new SourceCatalogDeployment("lake", "inc", 2), "tenant", selected.identity()),
                new MetadataScope(selected.deployment(), "tenant", new TableIdentity(
                        ConnectorFormat.ICEBERG.formatName(), uuid.toString(), root, "altered")),
                new MetadataScope(selected.deployment(), "tenant", new TableIdentity(
                        ConnectorFormat.ICEBERG.formatName(), UUID.randomUUID().toString(), root, "schema")))) {
            assertThatThrownBy(() -> MetaReadPolicyScopes.requireExact(altered, selected, input(uuid, 3, true)))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
        assertThatThrownBy(() -> MetaReadPolicyScopes.requireExact(scope, selected, input(uuid, 3, false)))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void onePlanCannotUseTwoPhysicalTablesBehindTheSameNameOrMixSelectionKinds() {
        var first = new Target("lake", "sales", "orders",
                Optional.of(new MetadataScope(selected.deployment(), "tenant", selected.identity())));
        var other = new Target("lake", "sales", "orders",
                Optional.of(new MetadataScope(selected.deployment(), "other", selected.identity())));
        var reader = new MetaIcebergPlanningRead(null, null);
        assertThatThrownBy(() -> MetaReadPolicyScopes.bind(Set.of(first, other), reader))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> MetaReadPolicyScopes.bind(Set.of(new Target("lake", "sales", "orders")), reader))
                .isInstanceOf(AuthorizationDeniedException.class);
        var scopes = MetaReadPolicyScopes.bind(Set.of(first), reader);
        var bound = new MetaTableReadAuthorization(null, null, scopes);
        assertThatThrownBy(() -> bound.requireSelected(selected)).isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> bound.rowFilter("lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void namesDoNotBindAPolicy() {
        var unbound = new MetaTableReadAuthorization(null, null);
        assertThatThrownBy(() -> unbound.requireSelect("lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> unbound.rowFilter("lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void piiUsesTheAuthenticatedFieldAndCannotDisplaceAnExistingPolicy() {
        var tags = java.util.Map.of("pii_type", "PII_EMAIL");
        var field = new Column(1, "email", true, Optional.empty(), tags);
        assertThat(MetaColumnTags.field(List.of(field), "EMAIL")).isSameAs(field);
        assertThatThrownBy(() -> MetaColumnTags.field(List.of(field, field), "email"))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        var policy = new MetaTableReadAuthorization.Policy(selected, Optional.empty(), java.util.Map.of("email", field),
                MetaTableReadAuthorization.Owner.ICEBERG_INPUT);
        assertThat(policy.mask("email")).hasValueSatisfying(mask -> assertThat(mask).contains("***@***"));
        var conflicting = new Column(1, "email", true, Optional.of("NULL"), tags);
        var denied = new MetaTableReadAuthorization.Policy(selected, Optional.empty(),
                java.util.Map.of("email", conflicting), MetaTableReadAuthorization.Owner.ICEBERG_INPUT);
        assertThatThrownBy(() -> denied.mask("email")).isInstanceOf(AuthorizationDeniedException.class);
    }

    private SelectedTableRead managed(String format) {
        return new SelectedTableRead("tenant", "alice", 7,
                new SourceCatalogDeployment("lake", "inc", 1), new QualifiedTableName("lake", "sales", "orders"),
                new TableIdentity(format, uuid.toString(), root, "schema"), 2, 3, digest, receipt);
    }

    @Test
    void wholeTableOwnersPropagateTheirExactUnfilteredRoster() {
        for (var owner : List.of(MetaTableReadAuthorization.Owner.PAIMON,
                MetaTableReadAuthorization.Owner.ORDINARY_LANCE,
                MetaTableReadAuthorization.Owner.EXTERNAL_LANCE)) {
            var format = owner == MetaTableReadAuthorization.Owner.PAIMON
                    ? ConnectorFormat.PAIMON.formatName() : ConnectorFormat.LANCE.formatName();
            var policy = MetaTableReadAuthorization.Policy.wholeTable(managed(format), owner, format,
                    List.of(new Column(1, "id", true, Optional.empty(), java.util.Map.of()),
                            new Column(2, "email", true, Optional.empty(), java.util.Map.of())));
            assertThat(policy.rowFilter()).isEmpty();
            assertThat(policy.mask("id")).isEmpty();
            assertThat(policy.mask("email")).isEmpty();
            assertThatThrownBy(() -> policy.mask("other")).isInstanceOf(AuthorizationDeniedException.class);
            assertThatCode(policy::requireUnfilteredMetadata).doesNotThrowAnyException();
            assertThat(policy.owner()).isEqualTo(owner);
        }
    }

    @Test
    void wholeTableDeclarationFailsClosedOnAnyRestrictionOrForeignShape() {
        var format = ConnectorFormat.LANCE.formatName();
        var owner = MetaTableReadAuthorization.Owner.ORDINARY_LANCE;
        var read = managed(format);
        for (var blocked : List.of(
                new Column(1, "id", false, Optional.empty(), java.util.Map.of()),
                new Column(1, "id", true, Optional.of("NULL"), java.util.Map.of()),
                new Column(1, "id", true, Optional.empty(), java.util.Map.of("pii_type", "PII_EMAIL")),
                new Column(-1, "id", true, Optional.empty(), java.util.Map.of()),
                new Column(1, " ", true, Optional.empty(), java.util.Map.of()))) {
            assertThatThrownBy(() -> MetaTableReadAuthorization.Policy
                    .wholeTable(read, owner, format, List.of(blocked)))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
        var id = new Column(1, "id", true, Optional.empty(), java.util.Map.of());
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.wholeTable(read, owner, format, List.of()))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.wholeTable(read, owner, format, List.of(id, id)))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.wholeTable(read, owner, format, List.of(id,
                new Column(2, "id", true, Optional.empty(), java.util.Map.of()))))
                .isInstanceOf(AuthorizationDeniedException.class);
        // Only the typed Iceberg input states a row filter or a mask.
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.wholeTable(read,
                MetaTableReadAuthorization.Owner.ICEBERG_INPUT, format, List.of(id)))
                .isInstanceOf(AuthorizationDeniedException.class);
        // A foreign format, a missing table UUID or a missing schema fingerprint cannot select a policy.
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.wholeTable(read, owner,
                ConnectorFormat.PAIMON.formatName(), List.of(id)))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> new SelectedTableRead("tenant", "alice", 7,
                new SourceCatalogDeployment("lake", "inc", 1), new QualifiedTableName("lake", "sales", "orders"),
                new TableIdentity(format, "", root, "schema"), 2, 3, digest, receipt))
                .isInstanceOf(IllegalArgumentException.class);
        var missingFingerprint = new SelectedTableRead("tenant", "alice", 7,
                new SourceCatalogDeployment("lake", "inc", 1), new QualifiedTableName("lake", "sales", "orders"),
                new TableIdentity(format, uuid.toString(), root, ""), 2, 3, digest, receipt);
        assertThatThrownBy(() ->
                MetaTableReadAuthorization.Policy.wholeTable(missingFingerprint, owner, format, List.of(id)))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void wholeTableOwnerCanNeverStateARowFilterOrAnEmptyRoster() {
        var format = ConnectorFormat.PAIMON.formatName();
        var columns = java.util.Map.of("id", new Column(1, "id", true, Optional.empty(), java.util.Map.of()));
        assertThatThrownBy(() -> new MetaTableReadAuthorization.Policy(managed(format),
                Optional.of("id > 0"), columns, MetaTableReadAuthorization.Owner.PAIMON))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> new MetaTableReadAuthorization.Policy(managed(format),
                Optional.empty(), java.util.Map.of(), MetaTableReadAuthorization.Owner.PAIMON))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    private static final class Paimon {
        String tenant = "tenant", actor = "alice", catalog = "lake", incarnation = "inc";
        String schema = "sales", table = "orders";
        long authRevision = 7, catalogRevision = 2, headRevision = 6, snapshot = 3;
        UUID uuid = UUID.randomUUID();
        String root = "s3://bucket/pg-" + uuid;
        String fingerprint = "77".repeat(32);
        byte[] schemaJson = "{\"version\":0}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String schemaSha = Sha256Digests.sha256Hex(schemaJson);
        String requestDigest = "22".repeat(32);
        UUID reference = UUID.fromString("50414e47-524f-8000-8000-000000000009");
        UUID parent = UUID.fromString("50414e47-524f-8000-8000-00000000000b");
        PaimonCatalogClient.ReadPolicy policy = new PaimonCatalogClient.ReadPolicy(Optional.of("id > 0"),
                List.of(new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.empty()),
                        new PaimonCatalogClient.ReadColumn(1, "email", true, Optional.of("NULL"))));
        String sTenant = tenant, sActor = actor, sIncarnation = incarnation, sCatalog = catalog;
        String oIncarnation = incarnation;
        String sSchema = schema, sTable = table, sRoot = root, sFingerprint = fingerprint, sSha = schemaSha;
        long sAuth = authRevision, sCatalogRev = catalogRevision;
        UUID sUuid = uuid;
        String rTenant = tenant, rActor = actor, rFormat = ConnectorFormat.PAIMON.formatName();
        String rUuid = uuid.toString(), rRoot = root, rFingerprint = fingerprint, rSha = schemaSha;
        String rHeadSha = requestDigest;
        long rAuth = authRevision, rCatalogRev = catalogRevision, rHead = headRevision, rSnapshot = snapshot;
        String rSchema = schema, rTable = table;

        List<ConnectorTableMetadata.Column> fields() {
            return List.of(
                    new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT,
                            java.util.OptionalInt.of(0), null),
                    new ConnectorTableMetadata.Column("email", PangrovaType.VARCHAR,
                            java.util.OptionalInt.of(1), null));
        }

        PaimonCatalogClient.Schema schema() {
            var head = new PaimonPublicationReader.Head(parent, reference, snapshot, headRevision,
                    "11".repeat(32), requestDigest, "33".repeat(32), 1, 1, false);
            return schema(Optional.of(head));
        }

        PaimonCatalogClient.Schema schema(Optional<PaimonPublicationReader.Head> head) {
            return new PaimonCatalogClient.Schema(sTenant, sActor, sCatalog, oIncarnation, sCatalogRev,
                    sSchema, sTable, sUuid, sRoot, "66".repeat(32), ByteString.copyFromUtf8("ns"), 0,
                    sFingerprint, sSha, schemaJson, "88".repeat(32), sAuth, reference, 5,
                    head, Optional.of(policy));
        }

        SelectedTableRead read() {
            var receipt = new MetadataReceipt(rRoot + "/schema/schema-0",
                    new ExactObjectRevision(StorageType.S3, "55".repeat(32),
                            rRoot.substring("s3://bucket/".length()) + "/schema/schema-0", "v1", 100), rSha);
            return new SelectedTableRead(rTenant, rActor, rAuth,
                    new SourceCatalogDeployment(sCatalog, sIncarnation, rCatalogRev),
                    new QualifiedTableName(sCatalog, rSchema, rTable),
                    new TableIdentity(rFormat, rUuid, rRoot, rFingerprint),
                    rHead, rSnapshot, rHeadSha, receipt);
        }

        MetaTableReadAuthorization.Policy validate() {
            return MetaTableReadAuthorization.Policy.paimonRestricted(read(), schema(), fields());
        }
    }

    @Test
    void restrictedPaimonPolicyCarriesFilterAndMasksAndFailsClosedForWrites() {
        var p = new Paimon();
        var policy = p.validate();
        assertThat(policy.owner()).isEqualTo(MetaTableReadAuthorization.Owner.PAIMON);
        assertThat(policy.rowFilter()).contains("id > 0");
        assertThat(policy.mask("id")).isEmpty();
        assertThat(policy.mask("email")).contains("NULL");
        assertThatThrownBy(policy::requireUnfilteredMetadata)
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> policy.mask("other")).isInstanceOf(AuthorizationDeniedException.class);
        // A mask or unreadable column alone still blocks unfiltered metadata and write gates.
        p.policy = new PaimonCatalogClient.ReadPolicy(Optional.empty(),
                List.of(new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.empty()),
                        new PaimonCatalogClient.ReadColumn(1, "email", true, Optional.of("***"))));
        var masked = p.validate();
        assertThat(masked.rowFilter()).isEmpty();
        assertThat(masked.mask("email")).contains("***");
        assertThatThrownBy(masked::requireUnfilteredMetadata)
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void restrictedPaimonPolicyRejectsForeignBindingAndMalformedRoster() {
        for (int change = 0; change < 14; change++) {
            var p = new Paimon();
            switch (change) {
                case 0 -> p.rTenant = "other";
                case 1 -> p.rActor = "bob";
                case 2 -> p.rAuth = 6;
                case 3 -> p.oIncarnation = "other-inc";
                case 4 -> p.rCatalogRev = 3;
                case 5 -> p.rSchema = "other";
                case 6 -> p.rTable = "other";
                case 7 -> p.rUuid = UUID.randomUUID().toString();
                case 8 -> p.rRoot = "s3://bucket/other/pg-" + p.uuid;
                case 9 -> p.rFingerprint = "99".repeat(32);
                case 10 -> p.rHeadSha = "44".repeat(32);
                case 11 -> p.rFormat = ConnectorFormat.LANCE.formatName();
                case 12 -> {
                    p.schemaJson = "{\"version\":1}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    p.sSha = Sha256Digests.sha256Hex(p.schemaJson);
                }
                default -> p.sAuth = 8;
            }
            assertThatThrownBy(p::validate).as("change %d", change)
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
        var p = new Paimon();
        p.policy = new PaimonCatalogClient.ReadPolicy(Optional.empty(),
                List.of(new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.of("NULL")),
                        new PaimonCatalogClient.ReadColumn(1, "wrong", true, Optional.empty())));
        assertThatThrownBy(p::validate).isInstanceOf(AuthorizationDeniedException.class);
        // Malformed expressions and unreadable columns are refused before any policy exists.
        assertThatThrownBy(() -> new PaimonCatalogClient.ReadPolicy(Optional.of(" "),
                List.of(new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.empty()))))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> new PaimonCatalogClient.ReadPolicy(Optional.empty(), List.of()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> new PaimonCatalogClient.ReadPolicy(Optional.empty(),
                List.of(new PaimonCatalogClient.ReadColumn(1, "id", true, Optional.empty()),
                        new PaimonCatalogClient.ReadColumn(0, "email", true, Optional.empty()))))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> new PaimonCatalogClient.ReadColumn(0, "*", true, Optional.empty()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> new PaimonCatalogClient.ReadColumn(0, "id", true, Optional.of(" ")))
                .isInstanceOf(RuntimeException.class);
        p.policy = new PaimonCatalogClient.ReadPolicy(Optional.empty(),
                List.of(new PaimonCatalogClient.ReadColumn(0, "id", false, Optional.empty()),
                        new PaimonCatalogClient.ReadColumn(1, "email", true, Optional.empty())));
        assertThatThrownBy(p::validate).isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void unpublishedPaimonPoliciesRetainTheExactColumnsWithoutBecomingPublishedReadGrants() {
        var table = new Paimon();
        var empty = table.schema(Optional.empty());
        assertThat(empty.parentSnapshot()).isZero();
        var policy = empty.readPolicy().orElseThrow();
        var columns = MetaTableReadAuthorization.Policy.paimonColumns(policy, table.fields());
        assertThat(policy.rowFilter()).contains("id > 0");
        assertThat(columns.get("email").mask()).contains("NULL");
        assertThat(columns.get("id").mask()).isEmpty();
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.paimonColumns(
                policy, table.fields().subList(0, 1))).isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> MetaTableReadAuthorization.Policy.paimonRestricted(
                table.read(), empty, table.fields())).isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> MetaPaimonRead.requireSameDeclaration(empty, empty))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
    }

    @Test
    void restrictedOrdinaryOrExternalLancePoliciesRemainDenied() {
        var format = ConnectorFormat.LANCE.formatName();
        var read = managed(format);
        var columns = Map.of("id", new Column(1, "id", true, Optional.empty(), Map.of()));
        for (var owner : List.of(MetaTableReadAuthorization.Owner.ORDINARY_LANCE,
                MetaTableReadAuthorization.Owner.EXTERNAL_LANCE)) {
            assertThatThrownBy(() -> new MetaTableReadAuthorization.Policy(read,
                    Optional.of("id > 0"), columns, owner))
                    .isInstanceOf(AuthorizationDeniedException.class);
            var masked = Map.of("id", new Column(1, "id", true, Optional.of("NULL"), Map.of()));
            assertThatThrownBy(() -> new MetaTableReadAuthorization.Policy(read,
                    Optional.empty(), masked, owner))
                    .isInstanceOf(AuthorizationDeniedException.class);
            var tagged = Map.of("id", new Column(1, "id", true, Optional.empty(),
                    Map.of("pii_type", "PII_EMAIL")));
            assertThatThrownBy(() -> new MetaTableReadAuthorization.Policy(read,
                    Optional.empty(), tagged, owner))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void restrictedPaimonReadIsRejectedByTheFixedPrimaryKeyWriteGate() {
        var target = new QualifiedTableName("lake", "sales", "orders");
        var columns = Set.of("id", "email");
        var raw = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(
                target, columns, org.pangrova.security.api.enums.Privilege.SELECT,
                org.pangrova.security.api.enums.AuthorizedReadMode.SECURITY_TRANSFORMED,
                new org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot(
                        Optional.empty(), Map.of("id", Optional.empty(), "email", Optional.empty())));
        assertThatCode(() -> MetaPaimonMutationPolicy.requireUnmaskedRead(raw)).doesNotThrowAnyException();
        var filtered = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(
                target, columns, org.pangrova.security.api.enums.Privilege.SELECT,
                org.pangrova.security.api.enums.AuthorizedReadMode.SECURITY_TRANSFORMED,
                new org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot(
                        Optional.of("id > 0"), Map.of("id", Optional.empty(), "email", Optional.empty())));
        assertThatThrownBy(() -> MetaPaimonMutationPolicy.requireUnmaskedRead(filtered))
                .isInstanceOf(SecurityException.class);
        var masked = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(
                target, columns, org.pangrova.security.api.enums.Privilege.SELECT,
                org.pangrova.security.api.enums.AuthorizedReadMode.SECURITY_TRANSFORMED,
                new org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot(
                        Optional.empty(), Map.of("id", Optional.empty(), "email", Optional.of("NULL"))));
        assertThatThrownBy(() -> MetaPaimonMutationPolicy.requireUnmaskedRead(masked))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void metadataScopeCannotBecomeAPaimonOrLanceDataRead() {
        var target = new Target("lake", "sales", "orders",
                Optional.of(new MetadataScope(selected.deployment(), "tenant", selected.identity())));
        var scopes = MetaReadPolicyScopes.bind(Set.of(target), new MetaIcebergPlanningRead(null, null));
        for (var format : List.of(ConnectorFormat.PAIMON.formatName(), ConnectorFormat.LANCE.formatName())) {
            var bound = new MetaTableReadAuthorization(null, null, scopes);
            assertThatThrownBy(() -> bound.requireSelected(managed(format)))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> bound.requireUnfilteredMetadata("lake", "sales", "orders"))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }
}
