package org.pangrova.ai.worker.function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.api.enums.AiFailureCategory;
import org.pangrova.ai.api.enums.Modality;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.inference.InferenceProvider;
import org.pangrova.ai.api.invocation.ContentPart;
import org.pangrova.ai.api.invocation.GenerationParameters;
import org.pangrova.ai.api.invocation.InferenceResult;
import org.pangrova.ai.api.invocation.MultimodalPrompt;
import org.pangrova.ai.worker.blob.BlobTestStores;
import org.pangrova.ai.worker.blob.GovernedBlobStore;
import org.pangrova.ai.worker.context.AiTestTaskAuthority;
import org.pangrova.ai.worker.function.file.FileFromBytesFunction;
import org.pangrova.function.api.scalar.ScalarFunction;
import org.pangrova.types.value.ColumnValue;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MediaFileFunctionTest {

    @TempDir
    Path root;

    @Test
    void imageAndDocumentCallbacksPreserveTheRealManagedContentIdentity() {
        try (var store = store()) {
            var provider = new RecordingProvider(store, Set.of(Modality.TEXT, Modality.IMAGE, Modality.DOCUMENT));
            var image = publish(store, "image/png");
            var pdf = publish(store, "application/pdf");
            var text = publish(store, "text/plain");
            assertDelivered(new AiDescribeImageFunction(ignored -> provider), image, provider);
            assertDelivered(new AiOcrFunction(ignored -> provider), image, provider);
            assertDelivered(new AiParseDocumentFunction(ignored -> provider), pdf, provider);
            assertDelivered(new AiParseDocumentFunction(ignored -> provider), text, provider);
            assertThat(provider.calls).isEqualTo(4);
        }
    }

    @Test
    void aMultiCapabilityProviderDoesNotMakeUnrelatedMediaAValidFunctionInput() {
        try (var store = store()) {
            var provider = new RecordingProvider(store,
                    Set.of(Modality.TEXT, Modality.IMAGE, Modality.DOCUMENT, Modality.AUDIO));
            var image = publish(store, "image/png");
            var pdf = publish(store, "application/pdf");
            var text = publish(store, "text/plain");
            rejectMedia(new AiDescribeImageFunction(ignored -> provider), pdf);
            rejectMedia(new AiOcrFunction(ignored -> provider), text);
            rejectMedia(new AiParseDocumentFunction(ignored -> provider), image);
            rejectMedia(new AiTranscribeFunction(ignored -> provider), image);
            assertThat(provider.calls).isZero();
        }
    }

    @Test
    void parsingTextFilesStillRequiresARegisteredDocumentCapability() {
        try (var store = store()) {
            var provider = new RecordingProvider(store, Set.of(Modality.TEXT, Modality.IMAGE));
            var text = publish(store, "text/plain");
            var function = new AiParseDocumentFunction(ignored -> provider);
            assertThatThrownBy(() -> invoke(function, text))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("does not support document parsing");
            assertThat(provider.calls).isZero();
        }
    }

    @Test
    void nullFilesDoNotResolveOrInvokeAProvider() {
        List<ScalarFunction> functions = List.of(
                new AiDescribeImageFunction(ignored -> { throw new AssertionError("unexpected provider"); }),
                new AiOcrFunction(ignored -> { throw new AssertionError("unexpected provider"); }),
                new AiParseDocumentFunction(ignored -> { throw new AssertionError("unexpected provider"); }),
                new AiTranscribeFunction(ignored -> { throw new AssertionError("unexpected provider"); }));
        for (var function : functions) {
            assertThat(invoke(function, new ColumnValue.NullValue())).isInstanceOf(ColumnValue.NullValue.class);
        }
    }

    private GovernedBlobStore store() {
        return BlobTestStores.create(root, 1024, Set.of("image/png", "application/pdf", "text/plain"));
    }

    private static ColumnValue publish(GovernedBlobStore store, String mimeType) {
        return governed(() -> new FileFromBytesFunction(store).invoke(List.of(
                new ColumnValue.BytesValue(new byte[]{1, 2, 3}), new ColumnValue.StringValue(mimeType))));
    }

    private static void assertDelivered(ScalarFunction function, ColumnValue file, RecordingProvider provider) {
        assertThat(invoke(function, file)).isEqualTo(new ColumnValue.StringValue("fixture-response"));
        assertThat(provider.reference.bytes()).containsExactly(1, 2, 3);
        assertThat(provider.reference.uri()).isEqualTo(
                ((ColumnValue.RowValue) file).fields().get(0));
    }

    private static void rejectMedia(ScalarFunction function, ColumnValue file) {
        assertThatThrownBy(() -> invoke(function, file))
                .isInstanceOfSatisfying(AiInvocationException.class, failure ->
                        assertThat(failure.category()).isEqualTo(AiFailureCategory.CAPABILITY_MISMATCH));
    }

    private static ColumnValue invoke(ScalarFunction function, ColumnValue file) {
        return governed(() -> function.invoke(List.of(new ColumnValue.StringValue("media"), file)));
    }

    private static <T> T governed(Supplier<T> action) {
        return AiTestTaskAuthority.callWithRegisteredTask("tenant-a", "alice",
                Instant.now().plusSeconds(60).toEpochMilli(), 1024, action);
    }

    private record ReceivedFile(String uri, byte[] bytes) {}

    /** Captures the callback boundary and reads the actual managed bytes, not a model simulation. */
    private static final class RecordingProvider implements InferenceProvider {
        private final GovernedBlobStore store;
        private final Set<Modality> modalities;
        private ReceivedFile reference;
        private int calls;

        private RecordingProvider(GovernedBlobStore store, Set<Modality> modalities) {
            this.store = store;
            this.modalities = modalities;
        }

        @Override
        public InferenceResult completeMultimodal(MultimodalPrompt prompt, GenerationParameters parameters) {
            calls++;
            assertThat(prompt.parts()).hasSize(2);
            var content = (ContentPart.FileRef) prompt.parts().get(1);
            reference = new ReceivedFile(content.reference().uri(), store.read(content.reference()));
            return InferenceResult.of("fixture-response");
        }

        @Override
        public InferenceResult complete(String prompt, GenerationParameters parameters) {
            throw new AssertionError("FILE callbacks must not fall back to text-only inference");
        }

        @Override
        public List<InferenceResult> completeBatch(List<String> prompts, GenerationParameters parameters) {
            throw new AssertionError("Unexpected text-only batch");
        }

        @Override
        public String modelName() {
            return "media";
        }

        @Override
        public int maxBatchSize() {
            return 1;
        }

        @Override
        public Set<Modality> supportedModalities() {
            return modalities;
        }
    }
}
