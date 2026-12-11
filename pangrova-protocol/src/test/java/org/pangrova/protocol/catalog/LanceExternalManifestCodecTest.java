package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceExternalManifestObservationRequest;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.protocol.v2.SecurityContext;

import static org.assertj.core.api.Assertions.assertThat;

class LanceExternalManifestCodecTest {
    @Test
    void frozenManifestObservationRetainsItsOriginalVersionAndDependencyOrder() {
        assertThat(LanceExternalManifestCodec.manifestPath(2, false)).isEqualTo("_versions/2.manifest");
        String selected = LanceExternalManifestCodec.manifestPath(2, true);
        assertThat(selected).isEqualTo("_versions/18446744073709551613.manifest");
        var bytes = ByteString.copyFromUtf8("ordinary original manifest fixture");
        var request = LanceExternalManifestObservationRequest.newBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setVersion(2).setManifestRelativePath(selected).setManifestBytes(bytes)
                .setManifestSha256(ProtocolChecksums.sha256(bytes)).setMetadataBudgetBytes(bytes.size())
                .setDeadlineEpochMs(System.currentTimeMillis() + 1000).build();
        var result = LanceExternalManifestObservationResult.newBuilder()
                .setVersion(2).setManifestRelativePath(selected).setManifestSha256(request.getManifestSha256())
                .setPhysicalSchemaSha256(ProtocolChecksums.sha256(ByteString.copyFromUtf8("schema")))
                .setRowCount(2).addRequiredRelativePaths(selected)
                .addRequiredRelativePaths("data/file.lance").build();
        LanceExternalManifestCodec.requireResult(request, result);
        assertThat(LanceExternalManifestCodec.reservedBytes(request))
                .isEqualTo(4L * bytes.size() + LanceExternalManifestCodec.MAX_RESULT_BYTES);
    }
}
