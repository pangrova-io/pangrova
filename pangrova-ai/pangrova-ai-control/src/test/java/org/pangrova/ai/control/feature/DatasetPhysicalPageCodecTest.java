package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.page.GenerationSplit;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DatasetPhysicalPageCodecTest {
    @Test
    void keepsCanonicalMemberPayloadBytesAndTypedFields() throws Exception {
        var members = List.of(new DatasetPhysicalManifest.Member(Sha256Digests.sha256Hex(new byte[]{1}),
                GenerationSplit.of("对象-a", new byte[]{4, 7, 29})),
                new DatasetPhysicalManifest.Member(Sha256Digests.sha256Hex(new byte[]{2}),
                        GenerationSplit.of("对象-b", "普通数据".getBytes(StandardCharsets.UTF_8))));
        String previous = CanonicalJsonMapper.writeValueAsString(members);
        String encoded = DatasetPhysicalPageCodec.writeMembers(members);
        assertEquals(previous, encoded);
        assertEquals(members, DatasetPhysicalPageCodec.readMembers(previous));
        assertEquals(members, CanonicalJsonMapper.readValue(encoded,
                new TypeReference<List<DatasetPhysicalManifest.Member>>() {}));
    }
}
