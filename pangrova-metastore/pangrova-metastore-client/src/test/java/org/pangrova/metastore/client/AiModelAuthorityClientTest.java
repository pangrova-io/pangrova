package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.AiModelRevision;
import org.pangrova.protocol.meta.v1.ModelKind;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiModelAuthorityClientTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});
    private static final ByteString SIGNATURE = ByteString.copyFrom(filled(32, (byte) 8));
    private static final ByteString DEPLOYMENT = ByteString.copyFrom(filled(32, (byte) 7));

    private static byte[] filled(int size, byte value) {
        byte[] bytes = new byte[size];
        java.util.Arrays.fill(bytes, value);
        return bytes;
    }

    private static AiModelRevision.Builder base(ModelKind kind) {
        return AiModelRevision.newBuilder()
                .setTenant("tenant-a").setName("chat").setKind(kind)
                .setIncarnation(INCARNATION).setVersion(3)
                .setProvider("test-provider").setModel("test-model")
                .setEndpoint("https://models.invalid").setCredentialReference("env://AI_KEY")
                .addCapabilities("json-output").addCapabilities("text-generation")
                .setMaxOutputTokens(1024)
                .setMaxMediaBytes(kind == ModelKind.MODEL_KIND_MULTIMODAL ? 4096L : 0L)
                .setMaxBatch(8).setMaxRps(20)
                .setDeploymentVersion("v1").setDeploymentSignature(DEPLOYMENT);
    }

    @Test
    void digestCommitsKindTenantVersionIncarnationAndDeploymentIdentity() {
        var model = base(ModelKind.MODEL_KIND_AI_COMPLETE).build();
        var digest = AiModelAuthorityClient.digest(model);
        assertThat(digest.size()).isEqualTo(32);
        assertThat(digest).isEqualTo(AiModelAuthorityClient.digest(model.toBuilder().build()));
        assertThat(digest).isNotEqualTo(AiModelAuthorityClient.digest(
                model.toBuilder().setTenant("tenant-b").build()));
        assertThat(digest).isNotEqualTo(AiModelAuthorityClient.digest(
                model.toBuilder().setVersion(4).build()));
        assertThat(digest).isNotEqualTo(AiModelAuthorityClient.digest(
                model.toBuilder().setIncarnation(ByteString.copyFrom(filled(16, (byte) 3))).build()));
        assertThat(digest).isNotEqualTo(AiModelAuthorityClient.digest(
                model.toBuilder().setKind(ModelKind.MODEL_KIND_MULTIMODAL).setMaxMediaBytes(4096L).build()));
        assertThat(digest).isNotEqualTo(AiModelAuthorityClient.digest(
                model.toBuilder().setModel("other-model").build()));
        assertThat(digest).isNotEqualTo(AiModelAuthorityClient.digest(
                model.toBuilder().setDeploymentSignature(SIGNATURE).build()));
    }

    @Test
    void refusesInvalidKindIncarnationLimitsAndForeignDescriptorFields() {
        var valid = base(ModelKind.MODEL_KIND_AI_COMPLETE).build();
        assertThat(AiModelAuthorityClient.digest(valid)).isNotNull();

        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setKind(ModelKind.MODEL_KIND_EMBEDDING).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setKind(ModelKind.MODEL_KIND_UNSPECIFIED).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setIncarnation(ByteString.copyFrom(new byte[16])).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setVersion(-1).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setMaxOutputTokens(0).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setMaxMediaBytes(4096L).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                base(ModelKind.MODEL_KIND_MULTIMODAL).setMaxMediaBytes(0L).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().clearCapabilities().addCapabilities("text-generation")
                        .addCapabilities("json-output").build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().clearCapabilities().addCapabilities("text-generation")
                        .addCapabilities("text-generation").build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setCredentialReference("literal").build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setEndpoint("http://remote.invalid").build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setDeploymentSignature(ByteString.copyFrom(new byte[32])).build()))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> AiModelAuthorityClient.digest(
                valid.toBuilder().setName("*").build()))
                .isInstanceOf(RuntimeException.class);
    }
}
