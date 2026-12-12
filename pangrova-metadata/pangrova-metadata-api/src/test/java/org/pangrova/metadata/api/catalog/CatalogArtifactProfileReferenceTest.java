package org.pangrova.metadata.api.catalog;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogArtifactProfileReferenceTest {
    private static final String ID = "88b9c9e9-2231-490a-a300-c39027a728c7";

    @Test
    void profileIsExplicitAndDoesNotUseCatalogOrWarehouseNames() {
        assertThat(CatalogArtifactProfileReference.from(Map.of("warehouse", "s3://media/root"))).isEmpty();
        assertThat(CatalogArtifactProfileReference.from(Map.of(CatalogArtifactProfileReference.NAME, "媒体",
                CatalogArtifactProfileReference.INCARNATION, ID, CatalogArtifactProfileReference.REVISION, "7")))
                .contains(new CatalogArtifactProfileReference("媒体", UUID.fromString(ID), 7));
    }

    @Test
    void partialAndNoncanonicalMetadataCannotRepresentExactIdentity() {
        assertThatThrownBy(() -> CatalogArtifactProfileReference.from(Map.of(CatalogArtifactProfileReference.NAME,
                "media"))).isInstanceOf(IllegalArgumentException.class);
        for (String revision : java.util.List.of("0", "-1", "+1", "01", "9223372036854775808")) {
            assertThatThrownBy(() -> CatalogArtifactProfileReference.from(Map.of(CatalogArtifactProfileReference.NAME,
                    "media", CatalogArtifactProfileReference.INCARNATION, ID,
                    CatalogArtifactProfileReference.REVISION, revision))).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
