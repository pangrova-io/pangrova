package org.pangrova.testing.integration.catalog;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.paimon.PaimonRetainedFileScan;
import org.pangrova.coordinator.feature.DatasetSelectedSourceEvidence;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.planner.substrait.CompiledScanSchemas;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual retained SDK declaration -> Calcite protected plan -> same V193 per-member metadata checks. */
final class PaimonRetainedSelectionTests {
    private PaimonRetainedSelectionTests() {}

    static ConnectorReadSelection verify(DataSource db, PaimonRetainedFileScan reader,
            PaimonRetainedPublication proof, DatasetSourceHold hold, List<DataSplit> splits) throws Exception {
        var selection = reader.readSelection();
        assertThat(reader.readSelection()).isEqualTo(selection);
        return verifySelected(db, selection, proof, hold, splits);
    }

    static ConnectorReadSelection verifySelected(DataSource db, ConnectorReadSelection selection,
            PaimonRetainedPublication proof, DatasetSourceHold hold, List<DataSplit> splits) throws Exception {
        var schema = selection.schemaIdentity().orElseThrow();
        assertThat(schema.tableIdentity().formatTableUuid()).isEqualTo(proof.root().tableUuid().toString());
        assertThat(schema.tableIdentity().location()).isEqualTo(proof.root().scope().tableRoot());
        assertThat(schema.tableIdentity().schemaFingerprint()).isEqualTo(proof.root().schemaFingerprint());
        assertThat(schema.stability()).isEqualTo(FieldIdStability.SELECTED_SOURCE);
        assertThat(selection.sourceIdentity()).isEqualTo(hold.readIdentity());
        assertThat(selection.declaration().metadata().columns()).containsExactly("id", "region");
        assertThat(schema.fields()).allMatch(field -> field.fieldId().isPresent());
        assertThat(schema.fields().stream().map(field -> field.fieldId().orElseThrow()).toList())
                .doesNotHaveDuplicates();
        assertThat(selection.declaration().metadata().properties()).containsEntry("file.format", "parquet");
        assertThat(selection.handle().partitionKeys()).containsExactly("region");
        assertThat(selection.statistics().sourceWorkUnits()).isEqualTo(splits.size());
        assertThat(selection.handle().withTimeTravelSnapshot(Long.toString(proof.snapshot()))).isSameAs(selection.handle());
        assertThatThrownBy(() -> selection.handle().withTimeTravelSnapshot(Long.toString(proof.snapshot() + 1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("immutable");
        assertThat(selection.handle().capabilities()).isEqualTo(
                org.pangrova.connector.api.metadata.table.TableCapabilities.UNSUPPORTED);
        verifyOrdinaryAdapterRejects(selection);

        var root = proof.root();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table());
        var relation = compileSelected(db, source, selection);
        assertThat(relation.sources()).hasSize(1);
        var scan = relation.sources().get(0);
        assertThat(scan.readBinding()).contains(selection);
        assertThat(relation.sourceSchemas()).containsOnlyKeys(source.toString());
        assertThat(relation.observedPolicies().get(source.toString()).rowFilter())
                .hasValueSatisfying(filter -> assertThat(filter).contains("retained-region"));
        var expected = relation.sourceSchemas().get(source.toString());
        DatasetSelectedSourceEvidence.requireSelection(hold, scan, expected);
        splits.forEach(split -> DatasetSelectedSourceEvidence.requireSplit(hold, split));
        return selection;
    }

    private static void verifyOrdinaryAdapterRejects(ConnectorReadSelection selection) throws Exception {
        var path = java.nio.file.Files.createTempDirectory("paimon-ordinary-selector");
        try (var catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                new org.apache.paimon.fs.local.LocalFileIO(), new org.apache.paimon.fs.Path(path.toString()));
                var registry = new org.pangrova.connector.paimon.PaimonSplitRegistry()) {
            var ordinary = new org.pangrova.connector.paimon.PaimonMetadata(catalog, "lake", registry);
            assertThatThrownBy(() -> ordinary.validateReadBinding(null, selection))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("catalog-selected SDK handle");
        } finally {
            try (var paths = java.nio.file.Files.walk(path)) {
                for (var item : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    java.nio.file.Files.deleteIfExists(item);
                }
            }
        }
    }

    static AuthorizedRelation compileSelected(DataSource db, QualifiedTableName source,
            ConnectorReadSelection selection)
            throws Exception {
        var root = CalciteSchema.createRootSchema(false);
        root.add(source.catalog(), new AbstractSchema()).add(source.schema(), new AbstractSchema())
                .add(source.table(), MetadataResolvedTable.fromReadBinding(() -> selection));
        var compiler = new SqlCompiler(new PangrovaPlanner(root, List.of(source.catalog(), source.schema())),
                new SubstraitConverter(), new SubstraitPlanSerializer());

        var grants = new JdbcGrantStore(db);
        var policies = new JdbcRowPolicyStore(db);
        if (grants.listGrantsForRoles(Set.of("writer")).stream().noneMatch(grant ->
                grant.privilege() == Privilege.SELECT && source.catalog().equals(grant.catalog())
                        && source.schema().equals(grant.schema()) && source.table().equals(grant.table()))) {
            grants.addGrant(PrivilegeGrant.of("writer", Privilege.SELECT, "TABLE", source.catalog(),
                    source.schema(), source.table(), null));
        }
        if (policies.getPolicies(source.catalog(), source.schema(), source.table()).stream()
                .noneMatch(policy -> policy.policyName().equals("retained-selection-test"))) {
            policies.savePolicy(new RowPolicy(0, "retained-selection-test", source.catalog(), source.schema(),
                    source.table(), "region <> 'retained-region'", List.of("writer"), true, 1, null));
        }
        var authority = new DynamicRbacAccessControl(grants, new JdbcRoleStore(db),
                new RowLevelSecurityFilter(policies), new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        var security = new SecurityPolicyApplier(compiler, new AccessControlEnforcer(authority),
                new ColumnMaskApplier(authority), new RowFilterApplier(authority));
        var actor = new QuerySession("paimon-retained-selection", Map.of("catalog", source.catalog(),
                "schema", source.schema()), new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH),
                "tenant", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var observed = security.applyPoliciesObserved(
                compiler.compileForPolicyApplication("SELECT id, region FROM " + source).toPlannedQuery(), actor);
        var protectedPlan = compiler.optimizeProtectedQuery(observed.plan());
        byte[] bytes = protectedPlan.serializeValidated(compiler);
        var relation = new AuthorizedRelation(bytes, protectedPlan.splitSources(), protectedPlan.columnNames(),
                protectedPlan.queryOutputColumnTypeNames(), protectedPlan.effectivePlanDigest(),
                protectedPlan.isSplitIndependent(), CompiledScanSchemas.extract(bytes), observed.policies(),
                protectedPlan.serializeAuthorizedStageGraph(compiler, 0));
        assertThat(relation.requireReadPermissions()).singleElement().satisfies(permission -> {
            assertThat(permission.table()).isEqualTo(source);
            assertThat(permission.columns()).containsExactlyInAnyOrder("id", "region");
        });
        return relation;
    }
}
