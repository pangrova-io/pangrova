package org.pangrova.coordinator.materialization;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseMetastoreCatalog;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.Map;

/** Opens the true local Hadoop test catalog or qualified PostgreSQL metadata pointer authority. */
final class RetainedMaterializationCatalogFixture {
    private RetainedMaterializationCatalogFixture() {}

    static Map<String, String> properties(DataSource db, Path warehouse, MaterializationRuntimeQualification mode)
            throws java.sql.SQLException {
        String location = warehouse.toUri().toString();
        if (!mode.releaseRuntime()) return Map.of("warehouse", location, "type", "hadoop");
        var source = db.unwrap(PGSimpleDataSource.class);
        return Map.of("type", "jdbc", "warehouse", location, "uri", source.getURL(),
                "jdbc.user", source.getUser(), "jdbc.password", java.util.Objects.toString(source.getPassword(), ""),
                "jdbc.schema-version", "V1");
    }

    static BaseMetastoreCatalog open(Map<String, String> properties) {
        var configuration = new Configuration();
        if ("hadoop".equals(properties.get("type"))) {
            return new HadoopCatalog(configuration, properties.get("warehouse"));
        }
        return (BaseMetastoreCatalog) CatalogUtil.buildIcebergCatalog("retained-release-fixture", properties,
                configuration);
    }

    static void createNamespaces(BaseMetastoreCatalog catalog) {
        var namespaces = (SupportsNamespaces) catalog;
        namespaces.createNamespace(Namespace.of("raw"));
        namespaces.createNamespace(Namespace.of(InternalNamespace.SCHEMA_NAME));
    }
}
