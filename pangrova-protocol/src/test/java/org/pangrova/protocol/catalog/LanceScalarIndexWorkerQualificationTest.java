package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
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
    void originalPublicationSegmentCountRequiresItsExactSignedCohort() {
        var single = qualification(LanceIndexQualificationRole.BUILD);
        var dual = new LanceScalarIndexWorkerQualification(LanceIndexQualificationRole.BUILD, DIGEST, DIGEST, 2);
        var original = LanceScalarIndexPrepareRequest.getDefaultInstance();
        var two = original.toBuilder().setSecondSegmentUuid("00000000-0000-4000-8000-000000000001").build();
        single.requireOriginalProfile(original);
        dual.requireOriginalProfile(two);
        assertThatThrownBy(() -> single.requireOriginalProfile(two)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> dual.requireOriginalProfile(original)).isInstanceOf(IllegalStateException.class);
    }

    private static LanceScalarIndexWorkerQualification qualification(LanceIndexQualificationRole role) {
        return new LanceScalarIndexWorkerQualification(role, DIGEST, DIGEST);
    }
}
