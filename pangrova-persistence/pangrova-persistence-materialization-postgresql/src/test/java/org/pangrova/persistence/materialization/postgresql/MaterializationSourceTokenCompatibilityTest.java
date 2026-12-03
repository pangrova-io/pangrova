package org.pangrova.persistence.materialization.postgresql;

import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.SourceVector;
import static org.assertj.core.api.Assertions.assertThat;

class MaterializationSourceTokenCompatibilityTest {
    @Test
    void existingVectorEncodingAndHashRemainExactWhileNewLanceTokenRoundTrips() throws Exception {
        var source = new SourceRef("lance", "lake", "db", "source");
        String schema = "lance-schema:" + "c".repeat(64);
        String legacy = "1";
        String accepted = "lance-retained-v1:1:" + "a".repeat(64) + ":" + "b".repeat(64);
        var observed = Instant.parse("2026-11-30T00:00:00Z");
        var old = new SourceVector(Map.of(source, new SourceSnapshotRef("lance", legacy, schema, "policy", observed, true)), 1);
        var exact = new SourceVector(Map.of(source, new SourceSnapshotRef("lance", accepted, schema, "policy", observed, true)), 1);
        assertThat(old.canonicalHash()).isEqualTo(Sha256Digests.sha256Hex(
                "vector:1|lance:lake.db.source@1:" + schema + ":policy"));
        assertThat(exact.canonicalHash()).isNotEqualTo(old.canonicalHash());
        for (var vector : new SourceVector[]{old, exact}) {
            var serialized = MaterializationJson.sourceVector(vector);
            var decoded = MaterializationJson.sourceVector(JsonMapperFactory.create().readTree(serialized));
            assertThat(decoded).isEqualTo(vector);
            assertThat(decoded.canonicalHash()).isEqualTo(vector.canonicalHash());
        }
    }
}
