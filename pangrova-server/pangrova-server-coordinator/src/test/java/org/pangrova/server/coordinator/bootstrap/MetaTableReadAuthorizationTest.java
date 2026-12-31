package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metastore.client.IcebergInputReader.Column;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Snapshot;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.security.api.authorization.TableReadPolicySource.MetadataScope;
import org.pangrova.security.api.authorization.TableReadPolicySource.Target;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Instant;
import java.util.List;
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
