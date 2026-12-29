package org.pangrova.testing.integration.e2e;

import java.util.Objects;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.coordinator.materialization.KernelDynamicTableService;
import org.pangrova.coordinator.materialization.KernelMaterializationObservabilityService;
import org.pangrova.coordinator.materialization.KernelMaterializedViewService;
import org.pangrova.coordinator.materialization.MaterializationKernelFactory;
import javax.sql.DataSource;
import org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.task.CtasTask;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.parser.api.ast.CreateContinuousQueryStatement;
import org.pangrova.parser.api.ast.CreateDynamicTableStatement;
import org.pangrova.parser.api.ast.CreateMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.DescribeDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DescribeMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.DropDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DropMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.ShowDynamicTablesStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationDependenciesStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationGcHistoryStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationRefreshHistoryStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationsStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializedViewsStatement;
import org.pangrova.security.api.authorization.AccessControl;

/** Binds the existing kernel tests to their test-owned repository and generation catalog. */
final class MaterializationKernelFixture {

    private MaterializationKernelFixture() {
    }

    static void register(MetadataExecutionFactory factory,
            JdbcMaterializationRepository repository,
            JdbcMaterializationCatalog catalog,
            CatalogRegistry catalogs,
            HighAvailabilityCoordinationService coordination,
            CtasTask ctas,
            java.util.function.Supplier<org.pangrova.planner.analysis.SqlCompiler> compiler,
            DataSource metadataDataSource,
            AccessControl accessControl) {
        Objects.requireNonNull(factory, "factory");
        MaterializationKernelFactory kernels = new MaterializationKernelFactory(
                Objects.requireNonNull(repository, "repository"),
                Objects.requireNonNull(catalog, "catalog"),
                Objects.requireNonNull(catalogs, "catalogs"),
                Objects.requireNonNull(coordination, "coordination"),
                Objects.requireNonNull(ctas, "ctas"),
                new JdbcNativeMaterializationCommits(metadataDataSource),
                accessControl,
                compiler,
                MaterializationExtensionRegistry.discover(MaterializationKernelFixture.class.getClassLoader()),
                new MaterializationKernelFactory.RetainedAuthorityStores(
                        new org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions(
                                metadataDataSource),
                        new org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds(
                                metadataDataSource),
                        new org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases(
                                metadataDataSource)));
        KernelDynamicTableService dynamicTables = new KernelDynamicTableService(kernels);
        factory.registerTask(CreateDynamicTableStatement.class, dynamicTables::create);
        factory.registerTask(AlterDynamicTableStatement.class, dynamicTables::alter);
        factory.registerTask(DropDynamicTableStatement.class, dynamicTables::drop);
        factory.registerTask(ShowDynamicTablesStatement.class, dynamicTables::show);
        factory.registerTask(DescribeDynamicTableStatement.class, dynamicTables::describe);
        KernelMaterializedViewService materializedViews =
                new KernelMaterializedViewService(kernels);
        factory.registerTask(CreateMaterializedViewStatement.class, materializedViews::create);
        factory.registerTask(AlterMaterializedViewStatement.class, materializedViews::alter);
        factory.registerTask(RefreshMaterializedViewStatement.class, materializedViews::refresh);
        factory.registerTask(DropMaterializedViewStatement.class, materializedViews::drop);
        factory.registerTask(ShowMaterializedViewsStatement.class, materializedViews::show);
        factory.registerTask(DescribeMaterializedViewStatement.class, materializedViews::describe);
        KernelMaterializationObservabilityService observability =
                new KernelMaterializationObservabilityService(repository, accessControl);
        factory.registerTask(ShowMaterializationsStatement.class, observability::listObjects);
        factory.registerTask(ShowMaterializationRefreshHistoryStatement.class,
                observability::listRefreshHistory);
        factory.registerTask(ShowMaterializationDependenciesStatement.class,
                observability::listDependencies);
        factory.registerTask(ShowMaterializationGcHistoryStatement.class,
                observability::listGcHistory);
        factory.registerTask(CreateContinuousQueryStatement.class,
                (statement, context) -> dynamicTables.create(statement.asDynamicTable(), context));
    }
}
