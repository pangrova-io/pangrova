package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.indexing.lifecycle.gc.NativeIndexRetirementSweep.OriginalRetirementRoute;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.execution.validation.GenerationDispatchProtocolValidator;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Binds a deployment-provided retirement credential to the original published generation. */
final class TrustedNativeIndexRetirement implements OriginalRetirementRoute {
    private final GenerationJobStore jobs;
    private final NativeIndexOutputConfiguration geometry;
    private final String credentialRef;
    private final Function<String, Map<String, String>> credentials;

    TrustedNativeIndexRetirement(GenerationJobStore jobs, TrustedReleaseEvidence.VerifiedRole release,
            NativeIndexOutputConfiguration geometry, String credentialRef,
            Function<String, Map<String, String>> credentials) {
        this.jobs = Objects.requireNonNull(jobs);
        this.geometry = Objects.requireNonNull(geometry);
        this.credentialRef = Objects.requireNonNull(credentialRef);
        this.credentials = Objects.requireNonNull(credentials);
        release.requireNativeIndexRetirement(configurationSha256(geometry, credentialRef));
    }

    static String configurationSha256(NativeIndexOutputConfiguration geometry, String credentialRef) {
        if (!credentialRef.matches("[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}")) {
            throw new IllegalArgumentException("Expected explicit Native index retirement credential reference");
        }
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.native-index.retirement-configuration.v1");
        Sha256Digests.updateUtf8Frame(digest, geometry.sha256());
        Sha256Digests.updateUtf8Frame(digest, credentialRef);
        return HexFormat.of().formatHex(digest.digest());
    }

    @Override
    public String tenantId() {
        return geometry.tenant();
    }

    @Override
    public ObjectLocation requireOriginal(NativeRetiredPublication publication) {
        if (!geometry.tenant().equals(publication.tenantId())) throw invalid();
        var job = jobs.findJob(publication.tenantId(), publication.jobId())
                .orElseThrow(TrustedNativeIndexRetirement::invalid);
        if (!job.tenantId().equals(publication.tenantId()) || !job.jobId().equals(publication.jobId())
                || !job.artifactId().equals(publication.indexId())
                || !job.stagingGeneration().equals(Integer.toString(publication.generation()))
                || !job.sourceId().equals(publication.sourceId())
                || !job.sourceSnapshot().equals(publication.snapshot())
                || job.state() != GenerationJobState.PUBLISHED
                || !(GenerationOutputTypeIds.TEXT_INDEX.equals(job.artifactType())
                        || GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType()))) {
            throw invalid();
        }
        if (!job.jobId().equals(NativeIndexDeploymentInputs.requireOriginalJobId(geometry.root(), job.tenantId(),
                job.artifactId(), job.stagingGeneration(), job.stagingUri()))) {
            throw invalid();
        }
        var dispatch = jobs.findDispatchSpec(job.tenantId(), job.jobId())
                .orElseThrow(TrustedNativeIndexRetirement::invalid);
        var stages = dispatch.stageGraph().stages().stream()
                .filter(stage -> stage.pageKind() == GenerationPageKind.SOURCE_MAP).toList();
        if (!dispatch.tenantId().equals(job.tenantId()) || !dispatch.jobId().equals(job.jobId())
                || stages.size() != 1) throw invalid();
        try {
            var bindings = OperatorBindingSet.parseFrom(stages.get(0).bindingSetBytes());
            var outputs = bindings.getBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
            if (!bindings.getUnknownFields().asMap().isEmpty() || outputs.size() != 1) throw invalid();
            var output = outputs.get(0).getOutputArtifact();
            GenerationDispatchProtocolValidator.validateTemplateIdentity(job, output);
            if (!output.hasStorageAuthority()
                    || !geometry.authorityFor(job.stagingUri()).equals(output.getStorageAuthority())) {
                throw invalid();
            }
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Original Native index dispatch is malformed", failure);
        }
        Map<String, String> resolved = Map.copyOf(credentials.apply(credentialRef));
        if (resolved.isEmpty()) throw invalid();
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                geometry.provider(), job.stagingUri(), geometry.endpoint(), geometry.region(),
                resolved, geometry.routingOptions());
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException(
                "Exact Native index retirement lacks its original qualified publication route");
    }
}
