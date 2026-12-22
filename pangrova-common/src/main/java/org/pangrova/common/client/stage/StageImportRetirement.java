package org.pangrova.common.client.stage;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectReclaimObservation;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Confirmed absence of one displaced FILE candidate. No provider identity or object locator is exposed. */
public record StageImportRetirement(
        @JsonProperty("importId") UUID importId,
        @JsonProperty("manifestSha256") String manifestSha256,
        @JsonProperty("sourceSha256") String sourceSha256,
        @JsonProperty("observation") ExactObjectReclaimObservation observation) {
    public StageImportRetirement {
        Objects.requireNonNull(importId);
        Sha256Digests.requireSha256(manifestSha256, "Stage manifest");
        Sha256Digests.requireSha256(sourceSha256, "Stage source");
        Objects.requireNonNull(observation);
    }

    /** Decode only the exact public receipt fields and a confirmed absence observation. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageImportRetirement fromWire(Map<String, Object> fields) {
        if (fields == null || !fields.keySet().equals(
                Set.of("importId", "manifestSha256", "sourceSha256", "observation"))) {
            throw StageImportWire.invalid();
        }
        return new StageImportRetirement(StageImportWire.uuid(fields.get("importId")),
                StageImportWire.text(fields.get("manifestSha256")), StageImportWire.text(fields.get("sourceSha256")),
                ExactObjectReclaimObservation.valueOf(StageImportWire.text(fields.get("observation"))));
    }
}
