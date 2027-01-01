package org.pangrova.testing.integration.control.ai;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SubmittedModelDeploymentTest {
    @Test
    void unchangedNameNeverAuthorizesRecreatedUpgradedOrReplacedModel() {
        var id = UUID.fromString("dcd48245-3582-458b-85a8-462cdac9dc32");
        String signature = "0b".repeat(32);
        var original = new SubmittedModelDeployment("embedding", id, 0, "deployed", signature);
        assertEquals(signature, original.requireCurrent(new SubmittedModelDeployment("embedding", id, 0, "deployed", signature)));
        for (var changed : java.util.List.of(
                new SubmittedModelDeployment("other", id, 0, "deployed", signature),
                new SubmittedModelDeployment("embedding", UUID.fromString("2a3af4cd-779d-43c5-83aa-30982239dab8"), 0, "deployed", signature),
                new SubmittedModelDeployment("embedding", id, 1, "deployed", signature),
                new SubmittedModelDeployment("embedding", id, 0, "changed", signature),
                new SubmittedModelDeployment("embedding", id, 0, "deployed", "f1".repeat(32)))) {
            assertThrows(AssertionError.class, () -> original.requireCurrent(changed));
        }
    }
}
