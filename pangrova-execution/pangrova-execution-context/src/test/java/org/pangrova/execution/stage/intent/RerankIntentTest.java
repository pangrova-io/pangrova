package org.pangrova.execution.stage.intent;

import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.resource.ModelResourceEnvelopes;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.LogicalType;

import static org.assertj.core.api.Assertions.assertThat;

class RerankIntentTest {
    @Test
    void ordinaryRerankRetainsExactImmutableModelOutputAndResourceValues() {
        LogicalType output = LogicalType.newBuilder().setCanonicalSql("DOUBLE")
                .setSubstraitType(Type.newBuilder().setFp64(Type.FP64.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE))).build();
        CapabilityLimits limits = CapabilityLimits.newBuilder().setMaxBatchItems(4).setMaxConcurrency(2)
                .setMaxInputTokens(8192).setMaxRequestBytes(4096).setMaxResponseBytes(2048)
                .setMaxProviderItemsPerTask(10).setMaxProviderAttemptsPerTask(7).build();
        var signature = new byte[32];
        var binding = new byte[32];
        signature[0] = 1;
        binding[0] = 2;
        var intent = new RerankIntent(10, 5, "example-model", "1", signature, binding, output, limits,
                "example query", "document");

        assertThat(intent.modelOutputType()).isEqualTo(output);
        assertThat(intent.modelOutputType().toByteArray()).isEqualTo(output.toByteArray());
        assertThat(intent.modelLimits()).isEqualTo(limits);
        assertThat(intent.modelLimits().toByteArray()).isEqualTo(limits.toByteArray());
        assertThat(ModelResourceEnvelopes.resources(intent.modelLimits(), intent.inputLimit(), false))
                .isEqualTo(ModelResourceEnvelopes.resources(limits, 10, false));
        assertThat(intent.modelSignature()).containsExactly(signature);
        assertThat(intent.modelBindingContract()).containsExactly(binding);
        assertThat(intent.inputLimit()).isEqualTo(10);
        assertThat(intent.outputLimit()).isEqualTo(5);
    }
}
