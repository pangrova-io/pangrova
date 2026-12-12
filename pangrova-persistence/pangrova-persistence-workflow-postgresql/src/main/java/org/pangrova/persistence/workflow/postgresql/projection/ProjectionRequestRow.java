package org.pangrova.persistence.workflow.postgresql.projection;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.persistence.workflow.api.projection.MetadataProjectionMutation;
import org.pangrova.persistence.workflow.api.projection.MetadataProjectionReceipt;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

/** The same immutable request columns are present in both projection journals. */
record ProjectionRequestRow(UUID operationId, CatalogDeploymentIdentity deployment, String requestJson) {
    static void bind(PreparedStatement statement, MetadataProjectionMutation mutation) throws SQLException {
        statement.setObject(1, mutation.operationId());
        statement.setString(2, mutation.deployment().catalogName());
        statement.setString(3, mutation.deployment().incarnationId());
        statement.setLong(4, mutation.deployment().revision());
        statement.setString(5, ProjectionReceiptCodec.request(mutation));
    }

    static ProjectionRequestRow read(ResultSet rows, UUID operationId) throws SQLException {
        var deployment = new CatalogDeploymentIdentity(rows.getString("catalog_name"),
                rows.getString("incarnation_id"), rows.getLong("revision"));
        return new ProjectionRequestRow(operationId, deployment, rows.getString("request_json"));
    }

    MetadataProjectionMutation mutation() {
        return ProjectionReceiptCodec.decodeRequest(operationId, deployment, requestJson);
    }

    MetadataProjectionReceipt receipt(String resultJson) {
        return ProjectionReceiptCodec.decode(operationId, deployment, requestJson, resultJson);
    }
}
