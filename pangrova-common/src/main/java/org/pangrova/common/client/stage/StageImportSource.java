package org.pangrova.common.client.stage;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.file.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;

import java.util.Map;
import java.util.Objects;

/** Logical source evidence and observed rejection code, without provider location or access grant. */
public record StageImportSource(
        @JsonProperty("ordinal") int ordinal,
        @JsonProperty("relativePath") String relativePath,
        @JsonProperty("phase") Phase phase,
        @JsonProperty("sourceSha256") String sourceSha256,
        @JsonProperty("sizeBytes") Long sizeBytes,
        @JsonProperty("contentSha256") String contentSha256,
        @JsonProperty("mimeType") String mimeType,
        @JsonProperty("discoveryFailureCode") @JsonInclude(JsonInclude.Include.ALWAYS)
        StageDiscoveryFailureCode discoveryFailureCode) {
    public enum Phase {
        DISCOVERY_PENDING, DISCOVERED, PREPARED, VERIFIED, JOINED, PUBLISHED
    }

    public StageImportSource {
        if (ordinal < 0 || ordinal >= StageSourceSelection.MAX_SOURCES) throw StageImportWire.invalid();
        RelativeObjectPath.require(relativePath);
        Objects.requireNonNull(phase, "Stage source phase");
        requireDiscovery(phase, sourceSha256, sizeBytes);
        requireContent(phase, contentSha256, mimeType);
        if (discoveryFailureCode != null && phase != Phase.DISCOVERY_PENDING) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireDiscovery(Phase phase, String sourceSha256, Long sizeBytes) {
        if (phase == Phase.DISCOVERY_PENDING) {
            if (sourceSha256 != null || sizeBytes != null) throw StageImportWire.invalid();
        } else if (!Sha256Digests.isSha256Hex(sourceSha256) || sizeBytes == null || sizeBytes < 0) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireContent(Phase phase, String contentSha256, String mimeType) {
        boolean verified = phase == Phase.VERIFIED || phase == Phase.JOINED || phase == Phase.PUBLISHED;
        if (verified) {
            if (!Sha256Digests.isSha256Hex(contentSha256) || !StageImportWire.boundedText(mimeType)) {
                throw StageImportWire.invalid();
            }
        } else if (contentSha256 != null || mimeType != null) {
            throw StageImportWire.invalid();
        }
    }

    /** Decodes the exact public evidence fields without numeric coercion. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageImportSource fromWire(Map<String, Object> fields) {
        if (fields == null || !fields.containsKey("discoveryFailureCode")) throw StageImportWire.invalid();
        return new StageImportSource(StageImportWire.exactInt(fields.get("ordinal")),
                StageImportWire.text(fields.get("relativePath")),
                Phase.valueOf(StageImportWire.text(fields.get("phase"))),
                StageImportWire.optionalText(fields.get("sourceSha256")),
                StageImportWire.optionalLong(fields.get("sizeBytes")),
                StageImportWire.optionalText(fields.get("contentSha256")),
                StageImportWire.optionalText(fields.get("mimeType")),
                discoveryFailureCode(fields.get("discoveryFailureCode")));
    }

    private static StageDiscoveryFailureCode discoveryFailureCode(Object value) {
        return value == null ? null : StageDiscoveryFailureCode.valueOf(StageImportWire.text(value));
    }
}
