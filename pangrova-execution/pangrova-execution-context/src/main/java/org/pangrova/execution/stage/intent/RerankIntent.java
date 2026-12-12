package org.pangrova.execution.stage.intent;

/** Query-scoped control-plane metadata for one bounded Native rerank stage. */
public record RerankIntent(
        int inputLimit,
        int outputLimit,
        String modelId,
        String modelVersion,
        byte[] modelSignature,
        byte[] modelBindingContract,
        org.pangrova.protocol.v2.LogicalType modelOutputType,
        org.pangrova.protocol.v2.CapabilityLimits modelLimits,
        String query,
        String documentField) {

    public RerankIntent {
        if (inputLimit <= 0
                || inputLimit > org.pangrova.protocol.retrieval.RerankSpec.MAX_INPUT_ROWS
                || outputLimit <= 0 || outputLimit > inputLimit
                || blank(modelId) || blank(modelVersion)
                || modelSignature == null || modelSignature.length != 32
                || modelBindingContract == null || modelBindingContract.length != 32
                || java.util.Arrays.equals(modelSignature, modelBindingContract)
                || modelOutputType == null || !modelOutputType.hasSubstraitType()
                || blank(query) || blank(documentField)) {
            throw new IllegalArgumentException("rerank intent is invalid");
        }
        org.pangrova.protocol.resource.ModelResourceEnvelopes.validate(modelLimits);
        org.pangrova.protocol.resource.ModelResourceEnvelopes.resources(modelLimits, inputLimit, false);
        modelSignature = modelSignature.clone();
        modelBindingContract = modelBindingContract.clone();
        // Retain independent immutable protobuf values alongside the copied digests.
        modelOutputType = modelOutputType.toBuilder().build();
        modelLimits = modelLimits.toBuilder().build();
    }

    @Override
    public byte[] modelSignature() {
        return modelSignature.clone();
    }

    @Override
    public byte[] modelBindingContract() {
        return modelBindingContract.clone();
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }
}
