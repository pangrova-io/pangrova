package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the actual public description service over real persisted SDK source versions. */
final class DatasetVersionDescriptionFixture {
    private DatasetVersionDescriptionFixture() {}

    static void verify(DataSource db, JdbcTrainingDatasetLifecycleStore store, CatalogRegistry catalogs,
            QuerySession caller, Key key, State expectedState, List<Source> sources) {
        var checked = new ArrayList<String>();
        var service = service(db, store, catalogs, access(caller.userIdentity(), checked, null));
        var description = service.describeVersion(key, caller);
        var expected = sources.stream().map(source ->
                new TrainingDatasetStatementService.SourceVersion(source.id(), source.format(), source.snapshot())).toList();
        assertThat(description.version().state()).isEqualTo(expectedState);
        assertThat(description.sourceVersions()).containsExactlyElementsOf(expected);
        assertThatThrownBy(() -> description.sourceVersions().clear()).isInstanceOf(UnsupportedOperationException.class);
        var checks = new ArrayList<>(sources.stream().map(source -> "SELECT " + source.id()).toList());
        String target = "ALTER " + key.id().catalogName() + "." + key.id().schemaName() + "." + key.id().datasetName();
        checks.add(target);
        assertThat(checked).containsExactlyElementsOf(checks);
        // Every source, including a secondary one, and the target must be
        // authorized before any public lineage record can escape the service.
        checkDenial(db, store, catalogs, caller, key, "SELECT " + sources.get(sources.size() - 1).id());
        checkDenial(db, store, catalogs, caller, key, target);
        checked.clear();
        var other = caller.withUserIdentity(new UserIdentity("other", Set.of(), Map.of(), Instant.EPOCH));
        assertThatThrownBy(() -> service.describeVersion(key, other)).hasMessageContaining("authenticated owner");
        assertThat(checked).isEmpty();
    }

    private static void checkDenial(DataSource db, JdbcTrainingDatasetLifecycleStore store, CatalogRegistry catalogs,
            QuerySession caller, Key key, String denied) {
        var checks = new ArrayList<String>();
        var service = service(db, store, catalogs, access(caller.userIdentity(), checks, denied));
        assertThatThrownBy(() -> service.describeVersion(key, caller))
                .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("current permission denied");
        assertThat(checks.get(checks.size() - 1)).isEqualTo(denied);
    }

    private static TrainingDatasetStatementService service(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            CatalogRegistry catalogs, AccessControl access) {
        var jobs = GenerationJobStore.class.cast(Proxy.newProxyInstance(GenerationJobStore.class.getClassLoader(),
                new Class<?>[] {GenerationJobStore.class}, (proxy, method, args) -> {
                    throw new AssertionError("Reference version description must not create or refresh an export");
                }));
        return new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(db), store, jobs, access,
                (sql, actor, selected, metadataOnlyDeployments) -> { throw new AssertionError("Version metadata must not execute source SQL"); },
                new SnapshotGenerationSplitPlanner(catalogs), "file:/unused-export", catalogs,
                reference -> { throw new AssertionError("Version metadata must not resolve storage credentials"); },
                java.util.Optional.empty());
    }

    private static AccessControl access(UserIdentity actor, List<String> checks, String denied) {
        return AccessControl.class.cast(Proxy.newProxyInstance(AccessControl.class.getClassLoader(),
                new Class<?>[] {AccessControl.class}, (proxy, method, args) -> {
                    String operation = switch (method.getName()) {
                        case "checkCanSelectFromTable" -> "SELECT";
                        case "checkCanAlterTable" -> "ALTER";
                        default -> throw new AssertionError("Unexpected metadata privilege: " + method.getName());
                    };
                    assertThat(args[0]).isEqualTo(actor);
                    String check = operation + " " + args[1] + "." + args[2] + "." + args[3];
                    checks.add(check);
                    if (check.equals(denied)) throw new AuthorizationDeniedException("current permission denied");
                    return null;
                }));
    }
}
