package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode;
import org.pangrova.protocol.v2.LanceScalarIndexKind;
import org.pangrova.protocol.v2.LanceScalarIndexSdkFragment;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.RuntimeCommandType;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceScalarIndexWorkerQualificationTest {
    private static final String DIGEST = "1".repeat(64);

    @Test
    void producerKeepsItsWriteCommandsWithoutObservingItsOwnResult() {
        var producer = qualification(LanceIndexQualificationRole.BUILD);
        producer.requireCommand(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX);
        producer.requireCommand(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER);
        producer.requireCommand(RuntimeCommandType.RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX);
        assertThatThrownBy(() -> producer.requireCommand(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void observerCanOnlyObserveAndRankedReadCannotSupplyScalarPublicationAuthority() {
        var observer = qualification(LanceIndexQualificationRole.INDEPENDENT_OBSERVE);
        observer.requireCommand(RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX);
        assertThatThrownBy(() -> observer.requireCommand(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> qualification(LanceIndexQualificationRole.SELECTED_READ))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void signedPublicationCannotCrossProvidersOrUseUnqualifiedOssSegments() {
        var build = LanceIndexQualificationRole.BUILD;
        var oss = new LanceScalarIndexWorkerQualification(build, DIGEST, DIGEST, 1,
                LanceScalarIndexIdentityMode.RESERVED, StorageType.OSS);
        var source = AcceptedSourceSnapshotRef.newBuilder().setDatasetUri("oss://bucket/docs");
        var request = LanceScalarIndexPrepareRequest.newBuilder().setAcceptedSource(source).build();
        oss.requireOriginalProfile(request);
        assertThatThrownBy(() -> qualification(build).requireOriginalProfile(request))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> oss.requireOriginalProfile(request.toBuilder()
                .setAcceptedSource(source.setDatasetUri("s3://bucket/docs")).build()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new LanceScalarIndexWorkerQualification(build, DIGEST, DIGEST, 2,
                LanceScalarIndexIdentityMode.RESERVED, StorageType.OSS)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalPublicationSegmentCountRequiresItsExactSignedCohort() {
        var single = qualification(LanceIndexQualificationRole.BUILD);
        var dual = new LanceScalarIndexWorkerQualification(LanceIndexQualificationRole.BUILD, DIGEST, DIGEST, 2);
        var original = LanceScalarIndexPrepareRequest.newBuilder()
                .setAcceptedSource(AcceptedSourceSnapshotRef.newBuilder().setDatasetUri("s3://bucket/docs")).build();
        var two = original.toBuilder().setSecondSegmentUuid("00000000-0000-4000-8000-000000000001").build();
        single.requireOriginalProfile(original);
        dual.requireOriginalProfile(two);
        assertThatThrownBy(() -> single.requireOriginalProfile(two)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> dual.requireOriginalProfile(original)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sdkGeneratedRosterRequiresItsOwnSignedExactThreeProfile() {
        var build = LanceIndexQualificationRole.BUILD;
        var sdk = new LanceScalarIndexWorkerQualification(build, DIGEST, DIGEST, 3,
                LanceScalarIndexIdentityMode.SDK_ASSIGNED, StorageType.S3);
        var legacy = new LanceScalarIndexWorkerQualification(build, DIGEST, DIGEST, 2);
        var request = LanceScalarIndexPrepareRequest.newBuilder()
                .setAcceptedSource(AcceptedSourceSnapshotRef.newBuilder().setDatasetUri("s3://bucket/docs"))
                .setKind(LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE)
                .setExpectedRows(3).setMaximumIndexMembers(3);
        for (int fragment : new int[] {2, 4, 8}) {
            request.addSdkFragments(LanceScalarIndexSdkFragment.newBuilder().setFragmentId(fragment).setVisibleRows(1));
        }
        sdk.requireOriginalProfile(request.build());
        assertThatThrownBy(() -> legacy.requireOriginalProfile(request.build())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> sdk.requireOriginalProfile(request.build().toBuilder().clearSdkFragments().build()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> sdk.requireOriginalProfile(request.build().toBuilder()
                .setSecondSegmentUuid("00000000-0000-4000-8000-000000000001").build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceScalarIndexWorkerQualification(build, DIGEST, DIGEST, 3))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static LanceScalarIndexWorkerQualification qualification(LanceIndexQualificationRole role) {
        return new LanceScalarIndexWorkerQualification(role, DIGEST, DIGEST);
    }
}
