package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StartupCatalogsTest {
    @TempDir Path root;

    @Test
    void parsesAllExplicitPoliciesAndKeepsSecretReferences() throws Exception {
        Files.writeString(root.resolve("z.yml"), """
                connector: iceberg
                allowed-tenants: [alpha, bravo]
                properties:
                  jdbc.password: "${ENV:SECRET}"
                """);
        Files.writeString(root.resolve("a.yml"), "connector: paimon\nallow-all-tenants: true\nproperties: {}");
        var seeds = StartupCatalogs.read(root);
        assertThat(seeds).extracting(d -> d.name()).containsExactly("a", "z");
        assertThat(seeds.get(0).allowedTenants()).isEmpty();
        assertThat(seeds.get(1).allowedTenants()).containsExactlyInAnyOrder("alpha", "bravo");
        assertThat(seeds.get(1).properties()).containsEntry("jdbc.password", "${ENV:SECRET}");
    }

    @Test
    void distinguishesSeedNamesFromOtherDirectoryEntries() throws Exception {
        Files.writeString(root.resolve("README.txt"), "not a seed");
        assertThatThrownBy(() -> StartupCatalogs.read(root)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Catalog seed directory must contain");
        Files.writeString(root.resolve("local.yml"), "connector: iceberg\nallow-all-tenants: true\nproperties: {}");
        assertThat(StartupCatalogs.read(root)).extracting(d -> d.name()).containsExactly("local");
        Files.writeString(root.resolve(".yml"), "connector: iceberg\nallow-all-tenants: true\nproperties: {}");
        assertThatThrownBy(() -> StartupCatalogs.read(root)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid catalog seed name");
    }

    @Test
    void rejectsDuplicateKeysInlineSecretsAndAmbiguousTenancy() throws Exception {
        var file = root.resolve("bad.yml");
        for (String bad : java.util.List.of("connector: iceberg\nproperties: {}",
                "connector: iceberg\nallowed-tenants: []\nproperties: {}",
                "connector: iceberg\nallow-all-tenants: false\nproperties: {}",
                "connector: iceberg\nallowed-tenants: [a,a]\nproperties: {}",
                "connector: iceberg\nallow-all-tenants: true\nallowed-tenants: [a]\nproperties: {}",
                "connector: iceberg\nconnector: paimon\nallow-all-tenants: true\nproperties: {}",
                "connector: iceberg\nallow-all-tenants: true\nproperties: {k: a, k: b}",
                "connector: iceberg\nallow-all-tenants: true\nproperties: {jdbc.password: secret-value}",
                "connector: iceberg\nallow-all-tenants: true\nproperties: {port: 5}",
                "connector: iceberg\nallow-all-tenants: true\nproperties: {}\nunknown: true",
                "connector: [secret-value")) {
            Files.writeString(file, bad);
            assertThatThrownBy(() -> StartupCatalogs.read(root)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageNotContaining("secret-value");
        }
    }

    @Test
    void resolvesProjectedVolumeLinksOnlyWithinTheSelectedDirectory() throws Exception {
        Path hidden = Files.createDirectory(root.resolve("..volume"));
        Path mounted = hidden.resolve("data");
        Files.writeString(mounted, "connector: iceberg\nallow-all-tenants: true\nproperties: {}");
        Files.createSymbolicLink(root.resolve("local.yml"), root.relativize(mounted));
        assertThat(StartupCatalogs.read(root)).hasSize(1);
        Files.createSymbolicLink(root.resolve("outside.yml"), root.resolve("..").toRealPath());
        assertThatThrownBy(() -> StartupCatalogs.read(root)).hasMessageContaining("Invalid catalog seed");
    }
}
