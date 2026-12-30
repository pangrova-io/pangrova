package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetadataListRequestTest {
    @Test
    void streamDefinitionRequestKeepsTheVersionedSchemaAndCheckedResultContract() {
        var schema = new MetadataReadSchema("streaming", "stream-definitions", 1);
        var scope = new StreamDefinitionClient.Scope("tenant", "reader", 1);
        MetadataListRequest<List<StreamDefinitionClient.Definition>, IOException> exact =
                MetadataListRequest.streamDefinitions(schema, scope, Optional.of("stream"));
        MetadataListRequest<List<StreamDefinitionClient.Definition>, IOException> all =
                MetadataListRequest.streamDefinitions(schema, scope, Optional.empty());
        assertEquals(schema, exact.schema());
        assertEquals(schema, all.schema());
        assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.streamDefinitions(
                new MetadataReadSchema("streaming", "stream-definitions", 2), scope, Optional.empty()));
    }

    @Test
    void materializationRequestKeepsTheVersionedSchemaAndCompleteResultContract() {
        var schema = new MetadataReadSchema("materialization", "publications", 1);
        var scope = new MaterializationAuthorityClient.Scope("tenant", "reader", 1, 0);
        MetadataListRequest<MaterializationAuthorityClient.Result, RuntimeException> request =
                MetadataListRequest.materializationPublications(schema, scope);
        assertEquals(schema, request.schema());
        assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.materializationPublications(
                new MetadataReadSchema("materialization", "publications", 2), scope));
    }

    @Test
    void refreshHistoryIsBoundToTheDirectorySchemaAndOriginalLimit() {
        var schema = new MetadataReadSchema("materialization", "publications", 1);
        var scope = new MaterializationAuthorityClient.Scope("tenant", "reader", 1, 0);
        var exact = Optional.of(new MaterializationAuthorityClient.Name("lake", "sales", "revenue"));
        assertEquals(schema, MetadataListRequest.materializationRefreshHistory(schema, scope, exact, 1).schema());
        assertEquals(schema, MetadataListRequest.materializationRefreshHistory(
                schema, scope, Optional.empty(), 1000).schema());
        for (int limit : List.of(-1, 0, 1001)) {
            assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.materializationRefreshHistory(
                    schema, scope, exact, limit));
        }
        assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.materializationRefreshHistory(
                new MetadataReadSchema("materialization", "publications", 2), scope, exact, 5));
    }
}
