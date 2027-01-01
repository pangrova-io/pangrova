package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.coordinator.feature.FeatureSourceCompiler;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.security.api.authorization.AccessControl;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Paimon-only Dataset assembly keeps an installed model owner but never invents one. */
class QueryMaterializationFactoryModelIdentityTest {
    @TempDir
    Path directory;

    @Test
    void paimonOnlyDatasetFallbackCarriesTheInstalledModelOwnerAndStaysClosedWithoutOne() throws Exception {
        String previous = System.getProperty("pangrova.index.basePath");
        System.setProperty("pangrova.index.basePath", directory.resolve("index").toString());
        try {
            var config = CoordinatorBootstrapConfig.withDefaults("dataset-model-owner", 0);
            var features = proxy(FeatureCatalogStore.class);
            var exports = proxy(CatalogExportBuildStore.class);
            // The one-argument owner cannot read generated objects and has no GenerationServices,
            // exactly selecting the Paimon-only Dataset catalogExports fallback.
            var training = new MetaTrainingDatasets(() -> null);
            var access = proxy(AccessControl.class);
            var stores = new CoordinatorDataCatalog.Stores(features, exports, training);
            var dependencies = new QueryMaterializationFactory.Dependencies(
                    config, new ModuleIntegrationBootstrap(), null, null, null, null,
                    stores, access, null,
                    proxy(org.pangrova.security.api.secret.SecretResolver.class), Optional.empty(),
                    CoordinatorQueryReleasePolicies.unavailable(), trainingFiles());
            var catalog = new CatalogRegistry(memoryTableStores(), null);
            FeatureSourceCompiler compiler = (sql, actor, selected, metadata) -> {
                throw new AssertionError("Compilation is not part of export assembly");
            };

            var installed = new QueryMaterializationFactory(dependencies);
            installed.configureModelIdentities((tenant, user, kind, name, deadline) -> {
                throw new AssertionError("Model identity is only read by a governed model stage");
            });
            assertThat(modelBindings(installed.createTrainingDataset(catalog, null, job -> {})
                    .apply(compiler))).isPresent();

            var absent = new QueryMaterializationFactory(dependencies);
            assertThat(modelBindings(absent.createTrainingDataset(catalog, null, job -> {})
                    .apply(compiler))).isEmpty();
        } finally {
            if (previous == null) {
                System.clearProperty("pangrova.index.basePath");
            } else {
                System.setProperty("pangrova.index.basePath", previous);
            }
        }
    }

    private static Optional<?> modelBindings(TrainingDatasetStatementService service) throws Exception {
        var field = TrainingDatasetStatementService.class.getDeclaredField("modelBindings");
        field.setAccessible(true);
        return (Optional<?>) field.get(service);
    }

    private static QueryMaterializationFactory.TrainingFiles trainingFiles() {
        return new QueryMaterializationFactory.TrainingFiles(
                proxy(FileSpaceLookup.class), proxy(CurrentStorageProfile.class), proxy(FileSpaceAuthority.class));
    }

    private static <T> T proxy(Class<T> type) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("toString")) return type.getSimpleName() + "Proxy";
                    throw new UnsupportedOperationException(type.getSimpleName() + "." + method.getName());
                }));
    }
}
