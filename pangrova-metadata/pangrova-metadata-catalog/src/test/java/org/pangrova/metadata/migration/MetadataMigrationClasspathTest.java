package org.pangrova.metadata.migration;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** A clean metadata class path must not start an internal schema or load its driver. */
class MetadataMigrationClasspathTest {
    @Test
    void noInternalMigrationResourcesOrDriverRemain() throws Exception {
        ClassLoader loader = getClass().getClassLoader();
        for (var path : java.util.List.of("META-INF/pangrova/schema-migrations.tsv", "db/migration",
                "org/postgresql/Driver.class", "org/flywaydb/core/Flyway.class")) {
            assertThat(Collections.list(loader.getResources(path))).as(path).isEmpty();
        }
    }
}
