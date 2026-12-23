package org.pangrova.coordinator.query.task.report;

import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.storage.NativeIndexOutputStorageContract;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

/** Validates fenced artifact publication evidence in a canonical task report. */
final class GenerationTaskReportValidator {

    private GenerationTaskReportValidator() {}

    static void validate(
            TaskReport status, TaskStatusReport report,
            SubmitTaskRequest expected) {
        if (!status.hasArtifactWork()) {
            requireArtifactReportForSuccessfulBackgroundTask(status, expected);
            return;
        }
        if (!isExpectedFinishedArtifactTask(status, report, expected)) {
            throw invalid("artifact report is not attached to a known finished artifact task");
        }
        ArtifactWriteBinding output = outputBinding(
                expected.taskRequest().getOperatorBindingsList());
        ArtifactWorkReport work = status.getArtifactWork();
        validateTargetProvenance(output);
        validateReportIdentity(work, expected, output);
        GenerationArtifactReportEvidence.requireWorkChecksum(work);
        validateGeneratedAnnConsumption(work, output, expected.taskRequest().getOperatorBindingsList());
        var cohort = TabularOutputCohortContract.fromBinding(output);
        if (cohort.isPresent()) {
            TabularOutputCohortContract.requireReportBytes(status.getSerializedSize());
            cohort.orElseThrow().requireReportSchema(work);
        }
        validateOutputs(work, output, cohort, expected.taskRequest().getSecurity().getTenantId());
        validateUsage(work, expected.taskRequest().hasResourceGrant()
                ? expected.taskRequest().getResourceGrant() : null, cohort.isPresent());
    }

    private static void requireArtifactReportForSuccessfulBackgroundTask(
            TaskReport status, SubmitTaskRequest expected) {
        if (expected != null && status.getState() == TaskState.TASK_STATE_FINISHED
                && isBackgroundTask(expected.taskRequest())) {
            throw invalid("finished background artifact task is missing its artifact report");
        }
    }

    private static boolean isExpectedFinishedArtifactTask(
            TaskReport status, TaskStatusReport report, SubmitTaskRequest expected) {
        return expected != null
                && CanonicalTaskReportValidator.taskType(expected.taskRequest())
                        .equals(report.taskType())
                && status.getState() == TaskState.TASK_STATE_FINISHED
                && isBackgroundTask(expected.taskRequest());
    }

    private static boolean isBackgroundTask(TaskRequest request) {
        return request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_BUILD
                || request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT;
    }

    private static void validateTargetProvenance(ArtifactWriteBinding output) {
        if (output.getDependenciesCount() == 0
                || !output.hasDependencySetChecksum()
                || !isSha256(output.getDependencySetChecksum())
                || output.getEmptyPartitionPolicy()
                        == org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                .ARTIFACT_EMPTY_PARTITION_POLICY_UNSPECIFIED) {
            throw invalid("artifact target has incomplete dependency or empty-partition policy");
        }
        var dependencies = output.getDependenciesList().stream()
                .map(dependency -> new org.pangrova.generation.api.dependency.GenerationDependency(
                        dependency.getKind(), dependency.getId(), dependency.getVersion()))
                .toList();
        String checksum = java.util.HexFormat.of().formatHex(
                output.getDependencySetChecksum().getDigest().toByteArray());
        new org.pangrova.generation.api.dependency.GenerationDependencySet(dependencies, checksum);
    }

    private static ArtifactWriteBinding outputBinding(List<OperatorBinding> bindings) {
        List<ArtifactWriteBinding> outputs = bindings.stream()
                .filter(OperatorBinding::hasOutputArtifact)
                .map(OperatorBinding::getOutputArtifact)
                .toList();
        if (outputs.size() != 1) {
            throw invalid("background build must have exactly one artifact target");
        }
        return outputs.get(0);
    }

    private static void validateReportIdentity(
            ArtifactWorkReport work, SubmitTaskRequest expected,
            ArtifactWriteBinding output) {
        var attempt = expected.taskRequest().getAttempt();
        if (!matchesAttemptIdentity(work, attempt, output)
                || !matchesSourceIdentity(work, output)
                || !executionKindMatches(expected.taskRequest(), output)
                || work.hasError()) {
            throw invalid("artifact report identity or fence differs from its binding");
        }
    }

    private static boolean matchesAttemptIdentity(
            ArtifactWorkReport work, org.pangrova.protocol.v2.TaskAttemptId attempt,
            ArtifactWriteBinding output) {
        return work.getJobId().equals(attempt.getQueryOrJobId())
                && !output.getWorkUnitId().isBlank()
                && work.getPageId().equals(output.getWorkUnitId())
                && work.getFencingToken() == attempt.getFencingToken()
                && work.getFencingToken() == output.getPublicationFencingToken();
    }

    private static boolean matchesSourceIdentity(
            ArtifactWorkReport work, ArtifactWriteBinding output) {
        return work.getSourceId().equals(output.getSourceId())
                && work.getSourceSnapshot().equals(output.getSourceSnapshot())
                && work.getStagingGeneration().equals(output.getGeneration());
    }

    private static boolean executionKindMatches(
            org.pangrova.protocol.v2.TaskRequest request,
            ArtifactWriteBinding output) {
        return switch (output.getExecutionKind()) {
            case ARTIFACT_EXECUTION_KIND_BUILD -> request.getTaskKind()
                    == org.pangrova.protocol.v2.TaskKind.TASK_KIND_BACKGROUND_BUILD;
            case ARTIFACT_EXECUTION_KIND_EXPORT -> request.getTaskKind()
                    == org.pangrova.protocol.v2.TaskKind.TASK_KIND_BACKGROUND_EXPORT;
            case ARTIFACT_EXECUTION_KIND_UNSPECIFIED, UNRECOGNIZED -> false;
        };
    }

    private static void validateGeneratedAnnConsumption(ArtifactWorkReport work, ArtifactWriteBinding output,
            List<OperatorBinding> bindings) {
        var generated = org.pangrova.generation.codec.format.GeneratedAnnReportEvidence.publication(output);
        if (generated.isEmpty()) {
            if (work.hasGeneratedAnnConsumption()) throw invalid("Physical artifact report has generated ANN proof");
            return;
        }
        var publication = generated.orElseThrow();
        var original = bindings.stream().flatMap(binding -> binding.getArtifactsList().stream())
                .filter(value -> value.getArtifactId().equals(publication.artifactId())
                        && value.getGeneration().equals(publication.generation())
                        && org.pangrova.common.crypto.Sha256Digests.equalSha256(
                                value.getReadEpoch(), publication.manifestSha256())
                        && value.getSourceId().equals(output.getSourceId())
                        && value.getSourceSnapshot().equals(output.getSourceSnapshot())).toList();
        var proof = work.getGeneratedAnnConsumption();
        if (original.size() != 1 || !original.get(0).hasBindingChecksum()
                || !java.security.MessageDigest.isEqual(original.get(0).getBindingChecksum().getDigest().toByteArray(),
                        proof.getInputBindingSha256().toByteArray())
                || output.getExpectedSourceObjectIdsCount() != 1) {
            throw invalid("Generated ANN proof lacks its exact original admitted overlay binding");
        }
        org.pangrova.generation.codec.format.GeneratedAnnReportEvidence.require(work, publication,
                output.getExpectedSourceObjectIds(0));
    }

    private static void validateOutputs(
            ArtifactWorkReport work, ArtifactWriteBinding target,
            java.util.Optional<TabularOutputCohortContract> cohort, String tenantId) {
        if (work.getOutputsCount() == 0) {
            throw invalid("artifact report has no immutable outputs");
        }
        validateOutputTargetScope(target);
        if (GeneratedValueOutputStorageContract.requiresVersionedOutput(target)) {
            GeneratedValueOutputStorageContract.requireOriginalReceipts(
                    tenantId, target, tenantId, target, work.getOutputsList());
        }
        Set<String> expectedSources = Set.copyOf(
                target.getExpectedSourceObjectIdsList());
        Set<String> actualSources = new HashSet<>();
        Set<String> objectIds = new HashSet<>();
        Set<String> locations = new HashSet<>();
        Set<Integer> ordinals = new HashSet<>();
        for (ArtifactObject object : work.getOutputsList()) {
            validateOutput(object, target, objectIds, locations, ordinals, cohort.isPresent(), tenantId);
            if (object.getScope()
                    == ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT) {
                actualSources.add(object.getSourceObjectId());
            }
        }
        cohort.ifPresent(contract -> contract.requireOutputs(target.getWorkUnitId(),
                work.getOutputsList().stream().map(contract::projectReportOutput).toList()));
        if (!actualSources.equals(expectedSources)) {
            throw invalid("artifact report source coverage differs from its work page");
        }
    }

    private static void validateOutputTargetScope(ArtifactWriteBinding target) {
        boolean valid = switch (target.getWorkKind()) {
            case ARTIFACT_WORK_KIND_SOURCE_MAP -> target.getOutputScopeId().isEmpty()
                    && target.getExpectedSourceObjectIdsCount() > 0;
            case ARTIFACT_WORK_KIND_DEPENDENCY_REDUCE ->
                target.getExpectedSourceObjectIdsCount() == 0
                    && target.getOutputScopeId().equals(target.getWorkUnitId());
            case ARTIFACT_WORK_KIND_GENERATION_FINALIZE ->
                target.getExpectedSourceObjectIdsCount() == 0
                    && target.getOutputScopeId().equals(target.getGeneration());
            case ARTIFACT_WORK_KIND_RELATIONAL_PARTITION ->
                target.getExpectedSourceObjectIdsCount() == 0
                    && target.getOutputScopeId().equals(target.getWorkUnitId())
                    && !target.getWorkUnitId().isBlank()
                    && !target.hasRowLocator()
                    && target.getArtifactType().equals("TABULAR_EXPORT")
                    && target.getFormat().getFormatId().equals("pangrova.tabular-export.arrow-stream")
                    && target.getExecutionKind() == org.pangrova.protocol.v2.ArtifactExecutionKind
                            .ARTIFACT_EXECUTION_KIND_EXPORT;
            case ARTIFACT_WORK_KIND_UNSPECIFIED, UNRECOGNIZED -> false;
        };
        if (!valid) {
            throw invalid("artifact target has an invalid work-kind scope identity");
        }
    }

    private static void validateOutput(
            ArtifactObject object, ArtifactWriteBinding target,
            Set<String> objectIds, Set<String> locations, Set<Integer> ordinals, boolean ordered, String tenantId) {
        boolean index = target.getArtifactType().equals("TEXT_INDEX")
                || target.getArtifactType().equals("VECTOR_INDEX");
        if (index) {
            // The target comes from the retained original SubmitTaskRequest, not the Worker report.
            NativeIndexOutputStorageContract.requireOriginalReceipt(tenantId, target, tenantId, target, object);
        }
        boolean versioned = index || GeneratedValueOutputStorageContract.requiresVersionedOutput(target);
        String prefix = target.getStagingUri().endsWith("/")
                ? target.getStagingUri() : target.getStagingUri() + "/";
        if (!hasValidOutputIdentity(object, prefix)
                || (object.hasExactRevision() && !ordered && !versioned)
                || !hasValidOutputContent(object, target)
                || (!versioned && !validStorageVersion(object, target))
                || !objectIds.add(object.getObjectId())
                || !locations.add(object.getOpaqueUri())
                || !ordinals.add(object.getOrdinal())) {
            throw invalid("artifact report contains an invalid immutable output");
        }
        validateOutputScopeIdentity(object, target);
        if (target.getWorkKind() == ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION
                && (!object.getObjectRole().equals("TABULAR_DATA") || (!ordered && object.getOrdinal() != 0)
                        || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)) {
            throw invalid("relational partition must publish the exact terminal TABULAR_DATA work-unit role");
        }
    }

    private static boolean hasValidOutputIdentity(
            ArtifactObject object, String stagingPrefix) {
        return !object.getObjectId().isBlank()
                && !object.getOpaqueUri().isBlank()
                && object.getOpaqueUri().startsWith(stagingPrefix)
                && !object.getObjectRole().isBlank()
                && !object.getSourceObjectId().isBlank();
    }

    private static boolean hasValidOutputContent(
            ArtifactObject object, ArtifactWriteBinding target) {
        return object.getSizeBytes() != 0
                && (object.getRowCount() != 0
                        || target.getEmptyPartitionPolicy()
                        == org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS)
                && isSha256(object.getChecksum())
                && object.getEncryptionKeyRef().equals(target.getEncryptionKeyRef());
    }

    private static boolean validStorageVersion(ArtifactObject object, ArtifactWriteBinding target) {
        if (target.hasStorageAuthority()
                && ArtifactStorageAuthorityContract.isOssCandidate(target.getStorageAuthority())) {
            return target.getTabularOutputCohort()
                    == org.pangrova.protocol.v2.TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1
                    && ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(
                    target.getStorageAuthority(), object).isPresent()
                    && object.getSizeBytes() <= ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES;
        }
        String version = object.getS3VersionId();
        ArtifactStorageAuthorityContract.requireTypedRevision(target.getStorageAuthority(), object);
        if (target.hasStorageAuthority()) {
            var authority = target.getStorageAuthority();
            ArtifactStorageAuthorityContract.validate(authority);
            if (!ArtifactStorageAuthorityContract.contains(
                    authority, object.getOpaqueUri(), false)) {
                return false;
            }
        }
        if (version.isEmpty()) {
            return !target.hasStorageAuthority() || !target.getStorageAuthority().getRequireS3Version();
        }
        return target.hasStorageAuthority() && target.getStorageAuthority().getRequireS3Version()
                && object.getOpaqueUri().startsWith("s3://") && !version.isBlank()
                && object.getSizeBytes() <= ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES
                && !version.equals("null") && object.getS3VersionIdBytes().size() <= 1024
                && version.chars().noneMatch(Character::isISOControl);
    }

    private static void validateOutputScopeIdentity(
            ArtifactObject object, ArtifactWriteBinding target) {
        boolean valid = switch (object.getScope()) {
            case ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT ->
                target.getWorkKind() == ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP
                    && target.getExpectedSourceObjectIdsList()
                            .contains(object.getSourceObjectId());
            case ARTIFACT_OBJECT_SCOPE_WORK_UNIT ->
                (target.getWorkKind() == ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP
                    || target.getWorkKind()
                    == ArtifactWorkKind.ARTIFACT_WORK_KIND_DEPENDENCY_REDUCE
                    || target.getWorkKind()
                    == ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION)
                    && object.getSourceObjectId().equals(target.getWorkUnitId());
            case ARTIFACT_OBJECT_SCOPE_GENERATION ->
                target.getWorkKind()
                    == ArtifactWorkKind.ARTIFACT_WORK_KIND_GENERATION_FINALIZE
                    && object.getSourceObjectId().equals(target.getGeneration());
            case ARTIFACT_OBJECT_SCOPE_UNSPECIFIED, UNRECOGNIZED -> false;
        };
        if (!valid) {
            throw invalid("artifact output scope identity differs from its work page");
        }
    }

    private static void validateUsage(
            ArtifactWorkReport work, StageResourceGrant grant, boolean ordered) {
        if (grant == null) {
            throw invalid("artifact report has no matching resource grant");
        }
        var usage = work.getUsage();
        if (!CanonicalTaskRequests.usageWithinGrant(usage, grant)) {
            throw invalid("artifact report exceeds its dispatched resource grant");
        }
        if (ordered) {
            long bytes = work.getOutputsList().stream().mapToLong(ArtifactObject::getSizeBytes)
                    .reduce(0L, Math::addExact);
            if (bytes > grant.getSpillBytes() || bytes > grant.getObjectStoreWriteBytes()
                    || bytes > usage.getSpillBytes() || bytes > usage.getObjectStoreWriteBytes()) {
                throw invalid("Ordered tabular artifact receipts exceed actual bounded transfer/spill evidence");
            }
        }
    }

    private static boolean isSha256(Checksum checksum) {
        return checksum.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256
                && checksum.getDigest().size() == 32;
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
