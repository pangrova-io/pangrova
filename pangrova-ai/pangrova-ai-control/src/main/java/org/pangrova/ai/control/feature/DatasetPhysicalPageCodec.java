package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.core.type.TypeReference;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.io.IOException;
import java.util.List;

/** Canonical descriptor-page payload; UTF-8 encodes the same immutable members on every storage medium. */
@Internal
public final class DatasetPhysicalPageCodec {
    private static final TypeReference<List<DatasetPhysicalManifest.Member>> MEMBERS = new TypeReference<>() {};

    private DatasetPhysicalPageCodec() {}

    public static String writeMembers(List<DatasetPhysicalManifest.Member> members) throws IOException {
        return CanonicalJsonMapper.writeValueAsString(members);
    }

    /** Decoding is not seal verification: the caller retains the original page and root verification. */
    public static List<DatasetPhysicalManifest.Member> readMembers(String json) throws IOException {
        return CanonicalJsonMapper.readValue(json, MEMBERS);
    }
}
