package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.protocol.catalog.CanonicalTaskRequests;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Consumer;

/** Reopens existing retained metadata only after the original claim has committed, before task issuance. */
@Internal
public final class DurableSourceReadPreparation {
    private final Consumer<GenerationJob> snapshotValidator;
    private final Clock clock;
    private final CandidatePlanner receiptPlanner;
    private final Function<GenerationJob, Optional<String>> terminalQualification;
    private final Function<GenerationJob, java.util.Set<String>> typedOssWorkers;
    private final Function<GenerationJob, Optional<String>> computeQualification;

    /** Exact metadata only, not the independent Native task admission. */
    @FunctionalInterface
    public interface CandidatePlanner {
        List<DataSplit> plan(GenerationJob job, List<ReadCandidate> candidates);
    }

    /** Only an ordinary S3 Lance export may request the page-bound evidence. */
    public static boolean ordinaryS3Lance(DataSplit split) {
        return split.getOpaqueLocation().startsWith("s3://")
                && split.getFileDetail().getFileFormat() == org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE
                && split.getFileDetail().getScanPartition().hasAcceptedSnapshot();
    }

    /** Present only for a terminal Generation page. A compute stage cannot borrow its reader. */
    public record ExportPage(String workUnitId, long fence) {
        public ExportPage {
            if (workUnitId.isBlank() || fence <= 0) throw new IllegalArgumentException("Missing export lease");
        }
    }

    /** A bound stage projection and the original immutable scan, within its actual attempt deadline. */
    public record ReadCandidate(DataSplit split, NativeDatasetReadPlanCodec.PhysicalProjection projection,
            long deadline, Optional<ExportPage> page) {
        public ReadCandidate {
            split = DataSplit.newBuilder(Objects.requireNonNull(split, "split")).build();
            Objects.requireNonNull(projection, "projection");
            Objects.requireNonNull(page, "page");
            if (deadline <= 0) throw new IllegalArgumentException("Missing original task deadline");
        }

        @Override public DataSplit split() { return DataSplit.newBuilder(split).build(); }
    }

    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock,
            CandidatePlanner receiptPlanner) {
        this(snapshotValidator, clock, receiptPlanner, job -> Optional.empty());
    }

    /** Original receipt planning plus independent release qualification, absent by default. */
    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock,
            CandidatePlanner receiptPlanner, Function<GenerationJob, Optional<String>> terminalQualification) {
        this(snapshotValidator, clock, receiptPlanner, terminalQualification, job -> Optional.empty());
    }

    /** Both qualifications are supplied by the same existing deployment release owner. */
    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock,
            CandidatePlanner receiptPlanner, Function<GenerationJob, Optional<String>> terminalQualification,
            Function<GenerationJob, Optional<String>> computeQualification) {
        this(snapshotValidator, clock, receiptPlanner, terminalQualification, computeQualification,
                job -> java.util.Set.of());
    }

    /** All three qualifications originate at the same durable Dataset release owner. */
    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock,
            CandidatePlanner receiptPlanner, Function<GenerationJob, Optional<String>> terminalQualification,
            Function<GenerationJob, Optional<String>> computeQualification,
            Function<GenerationJob, java.util.Set<String>> typedOssWorkers) {
        this.typedOssWorkers = Objects.requireNonNull(typedOssWorkers);
        this.terminalQualification = Objects.requireNonNull(terminalQualification, "terminal qualification");
        this.computeQualification = Objects.requireNonNull(computeQualification, "compute qualification");
        this.snapshotValidator = Objects.requireNonNull(snapshotValidator, "snapshotValidator");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.receiptPlanner = Objects.requireNonNull(receiptPlanner, "receiptPlanner");
    }

    /** The original bounded task deadline is not renewed during metadata preparation. */
    public List<SubmitTaskRequest> revalidate(GenerationJob job, List<SubmitTaskRequest> requests) {
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                || job.dependencySet().tabularInputs().isEmpty()
                || requests.stream().noneMatch(request -> request.taskRequest().getSplitsCount() != 0)) {
            return requests;
        }
        requireCurrentDeadlines(requests);
        // The existing lifecycle rechecks the original retained source vector,
        // exact catalog deployment and current deferred authorization. One check
        // serves all newly claimed partitions in this same bounded window.
        snapshotValidator.accept(job);
        requireCurrentDeadlines(requests);
        var exactTasks = requests.stream().filter(this::requiresRetainedReader).toList();
        if (exactTasks.isEmpty()) return requests;
        var kind = exactTasks.get(0).taskRequest().getTaskKind();
        if (exactTasks.stream().anyMatch(task -> task.taskRequest().getTaskKind() != kind)) {
            throw new IllegalStateException("Retained source dispatch window crosses original stage kinds");
        }
        var candidates = new ArrayList<ReadCandidate>();
        var pages = new HashSet<String>();
        for (var request : exactTasks) collectReceiptCandidates(job, request, pages, candidates);
        var qualified = retainedInventory(job, kind);
        if (qualified.isEmpty()) {
            // Preserve the original private metadata-only qualification until the independent release is admitted.
            throw new GenerationSourceUnsupportedException("Durable export of exact retained receipts has no"
                    + " qualified Native materialized reader; the job cannot dispatch until one is admitted");
        }
        // Validate the exact frozen task grant before materializing selected source receipts.
        for (var request : exactTasks) NativeDatasetReadPlanCodec.retainedExportProjection(request.taskRequest());
        var selected = candidates.isEmpty() ? List.<DataSplit>of() : receiptPlanner.plan(job, List.copyOf(candidates));
        requireOriginalSelections(candidates, selected);
        requireCurrentDeadlines(requests);
        var updated = new ArrayList<SubmitTaskRequest>(requests.size());
        int cursor = 0;
        for (var request : requests) {
            if (!requiresRetainedReader(request)) {
                updated.add(request);
                continue;
            }
            var task = request.taskRequest().toBuilder();
            var projection = NativeDatasetReadPlanCodec.retainedExportProjection(request.taskRequest());
            for (int index = 0; index < task.getSplitsCount(); index++) {
                if (needsExactManifest(task.getSplits(index))) task.setSplits(index, selected.get(cursor++));
            }
            var hydrated = task.build();
            NativeDatasetReadPlanCodec.requireRetainedReadBudget(hydrated, projection);
            CanonicalTaskRequests.requireTaskReadersSupported(hydrated);
            updated.add(request.withBoundTask(hydrated));
        }
        if (cursor != selected.size() || !qualified.equals(retainedInventory(job, kind))) {
            throw new IllegalStateException("Retained export changed its original qualification cohort");
        }
        requireCurrentDeadlines(updated);
        return List.copyOf(updated);
    }

    private final org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement generatedReads =
            new org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement();

    /** Use the same original dispatch filter for separately enrolled generated overlay readers. */
    public void installGeneratedValuesReader(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment enrollment) {
        generatedReads.install(enrollment);
    }

    private final org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement generatedPlacement =
            new org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement();

    /** Keep the generated-output placement in the same original dispatch candidate evaluation. */
    public void installGeneratedValuesWorker(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment enrollment) {
        generatedPlacement.install(enrollment);
    }

    private final org.pangrova.coordinator.scheduler.placement.NativeIndexWorkerPlacement nativeIndexPlacement =
            new org.pangrova.coordinator.scheduler.placement.NativeIndexWorkerPlacement();

    public void installNativeIndexWorkers(String tenant, java.util.Set<
            org.pangrova.coordinator.scheduler.placement.NativeIndexWorkerPlacement.Enrollment> enrolled) {
        nativeIndexPlacement.install(tenant, enrolled);
    }

    private volatile IcebergOssGeneratedSourceQualification icebergOssGeneratedSource;

    public synchronized void installIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        if (icebergOssGeneratedSource != null) throw new IllegalStateException("Generated source already set");
        icebergOssGeneratedSource = Objects.requireNonNull(installed);
    }

    private boolean originalGeneratedSourceMatches(org.pangrova.protocol.v2.TaskRequest request,
            org.pangrova.coordinator.worker.WorkerInfo candidate) {
        boolean sourceMap = request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_BUILD;
        boolean generatedExport = request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                && request.getOperatorBindingsList().stream().anyMatch(binding -> binding.getCapability().equals(
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                                .generatedValuesBackgroundOverlayPlanRef()));
        if ((!sourceMap && !generatedExport) || request.getSplitsList().stream()
                .noneMatch(ExactSourceReadContract::isManagedOssParquetRead)) {
            return true;
        }
        var installed = icebergOssGeneratedSource;
        if (installed == null || candidate.workerExecutionIdentity() == null
                || !installed.matches(candidate.workerId(), candidate.capabilityInventory().toByteArray())) {
            return false;
        }
        if (sourceMap) {
            installed.requireLocalOutput(request);
        } else {
            installed.requireLocalInputs(request);
        }
        return true;
    }

    /** Select the same registered Worker with its separate exact artifact/source proof. */
    public boolean artifactOutputWorkerMatches(String tenant, org.pangrova.protocol.v2.TaskRequest request,
            org.pangrova.coordinator.worker.WorkerInfo candidate) {
        return originalGeneratedSourceMatches(request, candidate)
                && nativeIndexPlacement.matches(tenant, request, candidate)
                && generatedPlacement.matches(tenant, request, candidate)
                && generatedReads.matches(tenant, request.getOperatorBindingsList(), candidate);
    }

    /** Preserve the signed provider-pair Worker cohort in the original job placement predicate. */
    public java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> typedOssWorkerSupport(
            GenerationJob job, org.pangrova.protocol.v2.TaskRequest request) {
        boolean oss = request.getOperatorBindingsList().stream().anyMatch(binding -> {
            var output = binding.getOutputArtifact();
            return output.hasStorageAuthority() && output.getArtifactType().equals("TABULAR_EXPORT")
                    && output.getTabularOutputLogicalTypesCount() != 0
                    && (org.pangrova.protocol.storage.ArtifactStorageAuthorityContract
                            .isOssCandidate(output.getStorageAuthority()) || request.getSplitsList().stream().anyMatch(
                                    org.pangrova.protocol.source.ExactSourceReadContract::isManagedOssParquetRead));
        });
        if (!oss) return worker -> true;
        var ids = java.util.Set.copyOf(typedOssWorkers.apply(job));
        if (ids.isEmpty()) throw new GenerationSourceUnsupportedException(
                "Typed OSS export has no independently enrolled Worker cohort");
        return worker -> worker.workerExecutionIdentity() != null && ids.contains(worker.workerId());
    }

    /** Resolve the release proof after the original database claim; actual candidate filtering is purely local. */
    public java.util.function.Predicate<CapabilityInventory> workerSupport(GenerationJob job,
            SubmitTaskRequest request) {
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())) return inventory -> true;
        var tabular = job.dependencySet().tabularInputs();
        boolean typed = tabular.flatMap(inputs -> inputs.logicalTypesSha256()).isPresent();
        if (tabular.isEmpty() || (!typed && !requiresRetainedReader(request))) {
            return inventory -> true;
        }
        var digest = retainedInventory(job, request.taskRequest().getTaskKind())
                .orElseThrow(() -> new GenerationSourceUnsupportedException(
                        "Retained export no longer has its original same-release Native owner"));
        return inventory -> Sha256Digests.matchesSha256(inventory.toByteArray(), digest);
    }

    public boolean requiresRetainedReader(SubmitTaskRequest request) {
        return request.taskRequest().getSplitsList().stream().anyMatch(split -> needsExactManifest(split)
                || ExactSourceReadContract.requiresExactFileReader(split));
    }

    private Optional<String> retainedInventory(GenerationJob job, TaskKind kind) {
        Optional<String> qualification = switch (kind) {
            case TASK_KIND_BACKGROUND_EXPORT -> terminalQualification.apply(job);
            case TASK_KIND_SHUFFLE_WRITE -> computeQualification.apply(job);
            default -> Optional.empty();
        };
        return qualification.filter(Sha256Digests::isSha256Hex);
    }

    private static boolean needsExactManifest(DataSplit split) {
        if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()) return false;
        var partition = split.getFileDetail().getScanPartition();
        return partition.hasAcceptedSnapshot()
                && !partition.getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty();
    }

    private static void collectReceiptCandidates(GenerationJob job, SubmitTaskRequest request,
            Set<String> pages, List<ReadCandidate> candidates) {
        var task = request.taskRequest();
        var retained = task.getSplitsList().stream().filter(DurableSourceReadPreparation::needsExactManifest).toList();
        if (retained.isEmpty()) return;
        try {
            var plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(task.getSubstraitPlan());
            var projection = task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                    ? NativeDatasetReadPlanCodec.physicalExportProjection(plan, task.getOperatorBindingsList())
                    : NativeDatasetReadPlanCodec.physicalProjection(plan);
            Optional<ExportPage> page = Optional.empty();
            if (task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                    && retained.stream().anyMatch(DurableSourceReadPreparation::ordinaryS3Lance)) {
                var output = org.pangrova.protocol.catalog.GenerationTaskContract.output(task);
                var key = new GenerationJobKey(job.tenantId(), job.jobId());
                // A page may own many splits, but only one task may present it in this window.
                if (!key.executionId().equals(task.getAttempt().getQueryOrJobId())
                        || !job.artifactId().equals(output.getArtifactId())
                        || !job.stagingGeneration().equals(output.getGeneration())
                        || !pages.add(output.getWorkUnitId())) {
                    throw new GenerationSourceUnqualifiedException(
                            "Foreign or repeated retained export page");
                }
                page = Optional.of(new ExportPage(output.getWorkUnitId(), task.getAttempt().getFencingToken()));
            }
            for (var split : retained) {
                projection.requireSplit(split);
                candidates.add(new ReadCandidate(split, projection, task.getDeadlineEpochMs(), page));
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException | IllegalArgumentException invalid) {
            throw new GenerationSourceUnqualifiedException(
                    "Retained export lacks its exact source projection", invalid);
        }
    }

    static void requireOriginalSelections(List<ReadCandidate> candidates, List<DataSplit> selected) {
        if (candidates.size() != selected.size()) {
            throw new IllegalArgumentException("Retained materialization receipt cohort changed");
        }
        for (int i = 0; i < candidates.size(); i++) {
            var original = candidates.get(i).split();
            var actual = selected.get(i);
            var detail = actual.getFileDetail();
            var partition = detail.getScanPartition();
            if (!partition.hasExactReadReceipts()
                    || !actual.toBuilder().setFileDetail(detail.toBuilder().setScanPartition(
                            partition.toBuilder().clearExactReadReceipts())).build().equals(original)
                    || !candidates.get(i).projection().requireSplit(original)
                            .equals(partition.getExactReadReceipts().getPhysicalProjectionList())) {
                throw new IllegalArgumentException("Retained materialization receipt differs from its original scan");
            }
            NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        }
    }

    private void requireCurrentDeadlines(List<SubmitTaskRequest> requests) {
        long now = clock.millis();
        for (var request : requests) {
            if (request.taskRequest().getDeadlineEpochMs() <= now) {
                throw new IllegalStateException("Retained export deadline expired during metadata preparation");
            }
        }
    }
}
