package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metastore.client.MaterializationGcOperation;
import org.pangrova.metastore.client.MaterializationScheduleReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.MetaMaterializationScheduler.Leadership;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** The cursor controls scan fairness only. Exact progress and the original issue survive in Meta. */
final class MetaMaterializationCleanup {
    private static final Duration BUDGET = Duration.ofSeconds(10);
    private final CoordinatorMetaRuntime runtime;
    private final MetaCatalogDeploymentProjection catalogs;
    private final SecretResolver secrets;
    private final Supplier<Optional<Leadership>> leadership;
    private Leadership prior;
    private Optional<ByteString> cursor = Optional.empty();

    MetaMaterializationCleanup(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection catalogs,
            SecretResolver secrets, Supplier<Optional<Leadership>> leadership) {
        this.runtime = Objects.requireNonNull(runtime);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.secrets = Objects.requireNonNull(secrets);
        this.leadership = Objects.requireNonNull(leadership);
    }

    synchronized void tick() throws IOException {
        var selected = leadership.get();
        if (selected.isEmpty()) {
            prior = null;
            cursor = Optional.empty();
            return;
        }
        var term = selected.orElseThrow();
        if (!term.equals(prior)) {
            prior = term;
            cursor = Optional.empty();
        }
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var result = runtime.materializationAuthority().schedules(term.holder(), term.epoch())
                .readCleanup(cursor, deadline, workflow);
        if (!(result instanceof MaterializationScheduleReader.CleanupPage page)) return;
        // A pending version must not block later generations. It will be observed on the next scan.
        cursor = page.complete() ? Optional.empty() : page.lastVisited();
        if (page.candidate().isEmpty()) return;
        var candidate = page.candidate().orElseThrow();
        var properties = deployment(term, candidate);
        var enrollment = runtime.readCoordinatorEnrollment(candidate.expiresAt());
        var original = new MetadataReceipt(candidate.uri(), candidate.version(), candidate.checksum());
        workflow.requireLive();
        try (var objects = MetaMaterializationReclaim.open(properties, secrets, candidate.tenant(),
                candidate.execution(), original)) {
            candidate.execute(enrollment, () -> {
                if (!properties.equals(deployment(term, candidate))) {
                    throw new SecurityException("Materialization deployment changed during metadata retirement");
                }
            }, objects::reclaim, objects::observe);
        }
    }

    private Map<String, String> deployment(Leadership term, MaterializationGcOperation candidate) {
        if (leadership.get().filter(term::equals).isEmpty()) {
            throw new SecurityException("Materialization maintenance authority changed");
        }
        var descriptor = catalogs.requireManagedDeployment(new SourceCatalogDeployment(candidate.catalog(),
                candidate.deployment(), candidate.revision()));
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)
                || !descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(candidate.tenant())
                || !candidate.root().equals(MetaRefreshStorage.root(descriptor.properties(), candidate.tenant(),
                        candidate.execution()))) {
            throw new SecurityException("Materialization retirement has no matching private root");
        }
        return descriptor.properties();
    }
}
