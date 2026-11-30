package org.pangrova.ai.provider.clip;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.enums.Modality;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.http.embedding.SharedSpaceEmbeddingProvider;
import static org.junit.jupiter.api.Assertions.*;

class LocalClipWireTest {
    @Test
    void requiresExactLoadedRevisionOnEveryResponse() {
        var mapper = new ObjectMapper();
        var wire = new SharedSpaceEmbeddingProvider.WireModel("openai/clip-vit-base-patch32", 512,
                8_000_000, Set.of(Modality.TEXT, Modality.IMAGE), "a".repeat(64));
        var body = mapper.createObjectNode().put("object", "list").put("model", wire.providerModel());
        var values = body.putArray("data").addObject().put("object", "embedding").put("index", 0)
                .putArray("embedding");
        for (int i = 0; i < 512; i++) values.add(1.0 / Math.sqrt(512));
        assertThrows(AiInvocationException.class,
                () -> SharedSpaceEmbeddingProvider.parse(body.toString(), 1, wire, ""));
        body.put("revision_sha256", "b".repeat(64));
        assertThrows(AiInvocationException.class,
                () -> SharedSpaceEmbeddingProvider.parse(body.toString(), 1, wire, ""));
        body.put("revision_sha256", wire.revisionSha256());
        assertEquals(512, SharedSpaceEmbeddingProvider.parse(body.toString(), 1, wire, "").vectors().get(0).length);
        values.set(0, mapper.getNodeFactory().numberNode(2.0));
        assertThrows(AiInvocationException.class,
                () -> SharedSpaceEmbeddingProvider.parse(body.toString(), 1, wire, ""));
    }
}
