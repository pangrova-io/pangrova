package org.pangrova.server.coordinator.bootstrap;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import static org.junit.jupiter.api.Assertions.*;

class MetaIcebergOriginalRecoveryTest {
    private static Receipt row(String name) {
        return new Receipt("namespace","s3://bucket/table/metadata/"+name,"v1",1,"17".repeat(32));
    }

    @Test
    void onlyReopenOneOriginalFinalMetadataWithoutInvokingTheSdkAgain() {
        var base=row("00001-base.metadata.json");
        var inherited=row("manifest-from-previous.avro");
        var started=row("original-manifest-list.avro");
        var result=row("00002-write.metadata.json.gz");
        var input=Map.of(base.uri(),base,inherited.uri(),inherited);
        assertNull(MetaOrdinaryIcebergPublication.completedOriginal(base.uri(),input,input));
        assertThrows(IllegalStateException.class,()->MetaOrdinaryIcebergPublication.completedOriginal(base.uri(),input,
            Map.of(base.uri(),base,inherited.uri(),inherited,started.uri(),started)));
        var completed=Map.of(base.uri(),base,inherited.uri(),inherited,started.uri(),started,result.uri(),result);
        var request=MetaOrdinaryIcebergPublication.completedOriginal(base.uri(),input,completed);
        assertEquals(base.uri(),request.baseMetadataUri()); assertEquals(result.uri(),request.metadataUri());
        var another=row("different-write.metadata.json");
        var surplus=new java.util.HashMap<>(completed);surplus.put(another.uri(),another);
        assertThrows(SecurityException.class,()->MetaOrdinaryIcebergPublication.completedOriginal(base.uri(),input,surplus));
        var changed=new java.util.HashMap<>(completed);changed.remove(inherited.uri());
        assertThrows(SecurityException.class,()->MetaOrdinaryIcebergPublication.completedOriginal(base.uri(),input,changed));
    }
}
