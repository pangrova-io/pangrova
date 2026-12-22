package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetPhysicalMemberPage;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Strict physical member metadata and actual nested admitted-page receipt. */
final class DatasetPhysicalWire {
    static final String POSITION = "$pangrova$row_position";

    private DatasetPhysicalWire() {}

    static DatasetPhysicalMemberPage members(byte[] body, DatasetVersionStatus version,
            DatasetPhysicalMemberPage.Cursor after, int limit) {
        try {
            var node = DatasetMetadataWire.tree(body);
            DatasetMetadataWire.requireFields(node, Set.of("manifestSha256", "planSha256", "checkpointTokens",
                    "nextMemberId"));
            String plan = DatasetMetadataWire.text(node.get("planSha256"));
            String known = version.physicalRead().planSha256();
            var tokens = node.get("checkpointTokens");
            if (!Sha256Digests.equalSha256(version.manifestSha256(),
                    DatasetMetadataWire.text(node.get("manifestSha256")))
                    || !Sha256Digests.isSha256Hex(plan) || (known != null && !known.equals(plan))
                    || (after != null && !after.planSha256().equals(plan)) || !tokens.isArray()
                    || tokens.size() > limit) {
                throw DatasetMetadataWire.malformed();
            }
            var starts = new ArrayList<DatasetPhysicalCheckpoint>();
            String previous = after == null ? "" : after.lastMemberId();
            for (var token : tokens) {
                var start = DatasetPhysicalCheckpoint.fromToken(DatasetMetadataWire.text(token));
                if (start.memberId().compareTo(previous) <= 0) throw DatasetMetadataWire.malformed();
                previous = start.memberId();
                starts.add(start);
            }
            var next = node.get("nextMemberId");
            return new DatasetPhysicalMemberPage(plan, starts, next.isNull() ? Optional.empty()
                    : Optional.of(new DatasetPhysicalMemberPage.Cursor(plan, DatasetMetadataWire.text(next))));
        } catch (IOException | IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    static DatasetReadWire.Opened page(JsonNode node, DatasetVersionStatus version,
            DatasetPhysicalCheckpoint checkpoint, List<String> columns, int maxRows) {
        try {
            DatasetMetadataWire.requireFields(node, Set.of("read", "scope"));
            var scope = node.get("scope");
            DatasetMetadataWire.requireFields(scope, Set.of("catalog", "schema", "name", "version",
                    "schemaSha256", "columns", "checkpointToken", "maxRows"));
            var id = version.id();
            var projection = new ArrayList<String>();
            if (!scope.get("columns").isArray()) throw DatasetMetadataWire.malformed();
            for (var column : scope.get("columns")) projection.add(DatasetMetadataWire.text(column));
            if (!id.catalog().equals(DatasetMetadataWire.text(scope.get("catalog")))
                    || !id.schema().equals(DatasetMetadataWire.text(scope.get("schema")))
                    || !id.name().equals(DatasetMetadataWire.text(scope.get("name")))
                    || id.version() != DatasetMetadataWire.exactLong(scope.get("version"))
                    || !version.schemaSha256().equals(DatasetMetadataWire.text(scope.get("schemaSha256")))
                    || !checkpoint.token().equals(DatasetMetadataWire.text(scope.get("checkpointToken")))
                    || !columns.equals(projection) || maxRows != DatasetMetadataWire.exactLong(scope.get("maxRows"))) {
                throw DatasetMetadataWire.malformed();
            }
            return DatasetReadWire.snapshot(node.get("read"), version);
        } catch (IllegalArgumentException failure) {
            throw DatasetReadWire.invalid("Physical Dataset page differs from its original admitted scope");
        }
    }
}
