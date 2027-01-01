package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.exception.AiControlException;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.metastore.client.FeatureCatalogClient;
import org.pangrova.metastore.client.FeatureCatalogClient.Definition;
import org.pangrova.metastore.client.FeatureCatalogClient.Export;
import org.pangrova.metastore.client.FeatureCatalogClient.Head;
import org.pangrova.metastore.client.FeatureCatalogClient.Key;
import org.pangrova.metastore.client.FeatureCatalogClient.Row;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** The catalog owns version identity. Only the Generation owner encodes the submitted build. */
final class MetaFeatureCatalog implements FeatureCatalogStore, CatalogExportBuildStore {
    private static final Duration BUDGET = Duration.ofSeconds(10);
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final MetaTrainingDatasets training;
    private final MetaGenerationJobs jobs;

    MetaFeatureCatalog(Supplier<CoordinatorMetaRuntime> runtime, MetaTrainingDatasets training) {
        this.runtime = Objects.requireNonNull(runtime);
        this.training = Objects.requireNonNull(training);
        this.jobs = new MetaGenerationJobs(runtime);
    }

    private static Key key(FeatureViewId id, long version) {
        return new Key(id.tenantId(), id.catalogName(), id.schemaName(), id.viewName(), version, Optional.empty());
    }

    private Optional<Row> read(Key key) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        return active.sourcePublicationAuthority().featureCatalog()
                .find(key, deadline, MetaCallDeadline.start(deadline, BUDGET))
                .map(FeatureCatalogClient.Observed::row);
    }

    private void submit(Row row, Optional<GenerationClient.Submission> build) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        active.sourcePublicationAuthority().featureCatalog()
                .apply(active.sourceActor(deadline), row, build, deadline, workflow);
        build.ifPresent(original -> jobs.requireSubmitted(original, deadline, workflow));
    }

    static Row definition(FeatureViewVersion version) {
        if (!Sha256Digests.matchesSha256(version.sourcePlan(), version.sourcePlanSha256())
                || !Sha256Digests.matchesSha256(version.definitionJson().getBytes(StandardCharsets.UTF_8),
                        version.definitionSha256())) {
            throw new AiControlException("Feature View definition or plan digest mismatch");
        }
        try {
            var document = ByteString.copyFrom(CanonicalJsonMapper.writeValueAsBytes(version));
            return new Row(key(version.id(), version.version()), version.ownerPrincipal(), version.createdAt(),
                    new Definition(version.sourceTable(), document));
        } catch (IOException failure) {
            throw new AiControlException("Cannot encode Feature View version", failure);
        }
    }

    static FeatureViewVersion from(Row row) {
        try {
            var payload = (Definition) row.value();
            var version = CanonicalJsonMapper.readValue(payload.document().toByteArray(), FeatureViewVersion.class);
            if (!row.equals(definition(version))) throw new AiControlException("Feature version identity mismatch");
            return version;
        } catch (IOException failure) {
            throw new AiControlException("Invalid Feature View definition", failure);
        }
    }

    @Override
    public void createFeatureView(FeatureViewVersion version) {
        try {
            submit(definition(version), Optional.empty());
        } catch (FeatureCatalogClient.Conflict conflict) {
            throw new AiControlException("Feature View version already exists", conflict);
        }
    }

    @Override
    public Optional<FeatureViewVersion> findFeatureView(FeatureViewId id, long version) {
        if (version <= 0) throw new IllegalArgumentException("Expected positive Feature version");
        return read(key(id, version)).map(MetaFeatureCatalog::from);
    }

    @Override
    public Optional<FeaturePublication> publishFeatureView(FeatureViewId id, long version,
            OptionalLong expectedPublicationEpoch, String publishedBy, Instant publishedAt) {
        if (expectedPublicationEpoch.isPresent() && expectedPublicationEpoch.getAsLong() <= 0) {
            throw new IllegalArgumentException("Expected positive publication epoch");
        }
        long epoch = Math.incrementExact(expectedPublicationEpoch.orElse(0));
        var result = new FeaturePublication(id, version, epoch, publishedBy, publishedAt);
        try {
            submit(new Row(key(id, 0), publishedBy, publishedAt, new Head(version, epoch)), Optional.empty());
            return Optional.of(result);
        } catch (FeatureCatalogClient.Conflict conflict) {
            return Optional.empty();
        }
    }

    @Override
    public void createTrainingDataset(TrainingDatasetVersion version) {
        training.createTrainingDataset(version);
    }

    @Override
    public Optional<TrainingDatasetVersion> findTrainingDataset(TrainingDatasetId id, long version) {
        return training.findTrainingDataset(id, version);
    }

    @Override
    public void createCatalogExportJob(CatalogExportRequest request, GenerationJob job,
            GenerationDispatchSpec dispatchSpec, List<GenerationPage> pages) {
        if (request.objectKind() != CatalogExportKind.FEATURE_VIEW) {
            throw new IllegalArgumentException("Training Dataset exports require source hold ownership");
        }
        var build = MetaGenerationJobs.submission(job, dispatchSpec, pages);
        var id = new Key(request.tenantId(), request.catalogName(), request.schemaName(), request.objectName(),
                request.objectVersion(), Optional.of(request.generation()));
        var link = new Export(request.jobId(), request.artifactId(),
                ByteString.copyFrom(HexFormat.of().parseHex(request.dependencySha256())),
                ByteString.copyFrom(Sha256Digests.sha256().digest(build.canonical())));
        submit(new Row(id, request.requestedBy(), request.requestedAt(), link), Optional.of(build));
    }

    @Override
    public Optional<CatalogExportRequest> findExport(String tenantId, CatalogExportKind kind, String catalogName,
            String schemaName, String objectName, long version, String generation) {
        if (kind != CatalogExportKind.FEATURE_VIEW) {
            throw new IllegalArgumentException("Training Dataset exports belong to the source hold lifecycle");
        }
        return read(new Key(tenantId, catalogName, schemaName, objectName, version, Optional.of(generation)))
                .map(row -> {
                    var export = (Export) row.value();
                    return new CatalogExportRequest(tenantId, kind, catalogName, schemaName, objectName,
                            version, generation, export.artifact(), export.job(),
                            HexFormat.of().formatHex(export.dependency().toByteArray()), row.principal(), row.at());
                });
    }
}
