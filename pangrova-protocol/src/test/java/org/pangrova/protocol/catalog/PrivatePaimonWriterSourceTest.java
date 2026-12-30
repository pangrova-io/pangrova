package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.v2.TaskRequest;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PrivatePaimonWriterSourceTest {
    @Test void deploymentAloneCannotAuthorizePrivateOriginal() {
        var props=Map.of("type","meta","warehouse","oss://bucket/private","native.storage.oss.endpoint","https://localhost:3443",
                "native.storage.oss.region","region","native.storage.oss.tls-enabled","true","native.storage.oss.path-style-access","true",
                "native.storage.oss.sse-type","AES256","native.storage.oss.access-key","${ENV:PRIVATE_ACCESS}","native.storage.oss.secret-key","${ENV:PRIVATE_SECRET}");
        var source=raw("reader",UUID.randomUUID().toString(),props);
        var ordinary=OriginalSdkWriteQualification.cohort(source.binding(),source.tenant());
        var partial=new OriginalSdkWriteQualification(OriginalSdkWriter.PAIMON_211,Set.of(ordinary),"1".repeat(64));
        assertThatThrownBy(()->source.requireSigned(partial)).isInstanceOf(SecurityException.class);
        var signed=new OriginalSdkWriteQualification(OriginalSdkWriter.PAIMON_211,Set.of(ordinary,source.token()),"1".repeat(64));
        source.requireSigned(signed);
        assertThatThrownBy(()->raw("other",source.writer(),props).requireSigned(signed)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(()->raw("reader",UUID.randomUUID().toString(),props).requireSigned(signed)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(()->source.requireTask(TaskRequest.getDefaultInstance(),null)).isInstanceOf(SecurityException.class);
        var changed=new HashMap<>(props);changed.put("native.storage.oss.secret-key","not-a-reference");
        assertThatThrownBy(()->raw("reader",source.writer(),changed)).isInstanceOf(IllegalArgumentException.class);
    }
    @Test void independentlySignedContinuationCannotInheritTheFirstWriterRole() {
        var properties=Map.of("type","meta","warehouse","oss://bucket/private","native.storage.oss.endpoint","https://localhost:3443",
                "native.storage.oss.region","region","native.storage.oss.tls-enabled","true","native.storage.oss.path-style-access","true",
                "native.storage.oss.sse-type","AES256","native.storage.oss.access-key","${ENV:PRIVATE_ACCESS}","native.storage.oss.secret-key","${ENV:PRIVATE_SECRET}");
        var original=raw("reader",UUID.randomUUID().toString(),properties);
        var next=new PrivatePaimonWriterSource(original.tenant(),original.actor(),original.writer(),original.schema(),original.table(),original.deployment(),UUID.randomUUID().toString());
        var first=new OriginalSdkWriteQualification(OriginalSdkWriter.PAIMON_211,original.requiredCohorts(),"1".repeat(64));
        original.requireSigned(first);
        assertThatThrownBy(()->next.requireSigned(first)).isInstanceOf(SecurityException.class);
        next.requireSigned(new OriginalSdkWriteQualification(OriginalSdkWriter.PAIMON_211,next.requiredCohorts(),"1".repeat(64)));
    }

    private static PrivatePaimonWriterSource raw(String actor,String writer,Map<String,String> properties) {
        var route=RoutePolicy.REQUIRE_STANDARD_BINDING;
        var contract=new ConnectorStorageContract("paimon",1,Map.of(WarehouseRoute.S3,route,WarehouseRoute.OSS,route,WarehouseRoute.OTHER,route));
        return new PrivatePaimonWriterSource("tenant",actor,writer,"db","docs",
                new CatalogDeploymentResponse("private_lake","paimon","incarnation",1,properties,Set.of("tenant"),contract));
    }
}
