package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcIndexObservationProjectionTest {
    private static final String ROOT = "s3://bucket/table.lance";

    @Test
    void requiresExistingAndWrittenVersionsToEqualTheActualIndependentReadback() {
        var data = member("data/original.lance", "data-original");
        var retained = member("_indices/prior/index.idx", "index-original");
        var written = member("_indices/replacement/index.idx", "index-new");
        JdbcSourceExactClosures.requireIndexObservationProjection(
                ROOT, List.of(data, retained), List.of(written), List.of(retained, written, data));
        var otherVersion = member("_indices/prior/index.idx", "later-object-version");
        assertThatThrownBy(() -> JdbcSourceExactClosures.requireIndexObservationProjection(
                ROOT, List.of(data, retained), List.of(written), List.of(otherVersion, written, data)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JdbcSourceExactClosures.requireIndexObservationProjection(
                ROOT, List.of(data, retained), List.of(retained), List.of(retained, retained, data)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JdbcSourceExactClosures.requireIndexObservationProjection(
                ROOT, List.of(data, retained), List.of(written), List.of(written, data)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ExactReceipt member(String path, String version) {
        return new ExactReceipt(ROOT + "/" + path, new ExactObjectRevision(
                StorageType.S3, "a".repeat(64), "table.lance/" + path, version, 7), "b".repeat(64));
    }
}
