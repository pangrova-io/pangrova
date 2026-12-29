package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreatePermit;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;

/** A query-scoped capability. The SDK can bind only the exact target of this admitted CREATE. */
record MetaIcebergCreation(StatementExecutionContext context, InitialQueryEvent binding,
        QualifiedTableName target, CoordinatorMetaCatalogAuthority.Access access,
        Optional<ManagedIcebergCatalogIntentCodec.GeneratedColumns> generated) {
    CreatePermit permit(Actor actor, String catalog, String schema, String table) {
        if (actor.publication() != null || !binding.subject().tenant().equals(actor.tenant())
                || !binding.subject().principal().equals(actor.principal()) || !target.catalog().equals(catalog)
                || !target.schema().equals(schema) || !target.table().equals(table)) {
            throw new SecurityException("Iceberg CREATE target or actor changed");
        }
        requireOriginal();
        return new CreatePermit(binding.owner(), binding.acceptanceSha256(), access.revision(), generated);
    }

    ByteString attest(ManagedIcebergCatalogIntentCodec.Intent intent, Instant deadline, MetaCallDeadline workflow) {
        if (!(intent.action() instanceof ManagedIcebergCatalogIntentCodec.CreateTable create)
                || !permit(new Actor(intent.tenant(), intent.principal()), intent.catalog(),
                        create.namespace(), create.table()).equals(create.permit().orElseThrow())) {
            throw new SecurityException("Only the original Iceberg CREATE can publish this binding");
        }
        var end = binding.admissionExpiry().isBefore(deadline) ? binding.admissionExpiry() : deadline;
        if (binding.owner().anchor().expiresAt().isBefore(end)) end = binding.owner().anchor().expiresAt();
        workflow.limit(end);
        CoordinatorMetaSqlSessionAdmission.attestIcebergCreate(context.session().sqlSessionAdmission().orElseThrow(),
                access.runtime().sourceIssuerAuthority(), intent, end, workflow);
        requireOriginal();
        return ByteString.copyFrom(HexFormat.of().parseHex(Sha256Digests.sha256Hex(
                "PANGROVA-META-ORIGINAL-ICEBERG-CREATE-OP-V17\0" + context.queryId())));
    }

    private void requireOriginal() {
        access.requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
            throw new SecurityException("Iceberg CREATE admission changed");
        }
    }
}
