package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.PaimonQueryReaderClient;
import org.pangrova.query.api.session.SqlSessionAdmission;

/** One live foreground native read pin and the statement whose mutation may consume that same parent. */
record MetaPaimonMutationLease(MetaPaimonMutationPolicy policy, PaimonQueryReaderClient.Pin pin,
        ConnectorQueryAuthority owner, SqlSessionAdmission admission) {
    PaimonCatalogClient.Schema current(CoordinatorMetaCatalogAuthority.Access access) {
        var original = pin.request();
        var event = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        if (owner.isClosed() || !owner.queryId().equals(admission.queryId())
                || !original.owner().anchor().equals(event.owner().anchor()) || !original.acceptance().equals(event.acceptanceSha256())
                || !original.tenant().equals(access.tenant()) || !original.actor().equals(access.principal())
                || original.authorizationRevision() != access.revision() || original.snapshot() <= 0) throw denied();
        access.requirePaimonMutation(policy);
        var client = access.runtime().paimonCatalog();
        var raw = client.foreground(pin,access.deadline(),access.workflow());
        var latest = client.read(original.tenant(),original.actor(),original.catalog(),original.incarnation(),
                original.catalogRevision(),original.schema(),original.table(),PaimonCatalogClient.SchemaPurpose.DESCRIBE,
                access.deadline(),access.workflow());
        // foreground(...) has verified the raw-read flag and exact original owner against Meta.
        if (raw.published().isEmpty() || raw.parentSnapshot() != original.snapshot()
                || !raw.uuid().equals(original.uuid()) || !raw.uuid().equals(latest.uuid())
                || !raw.currentReference().equals(latest.currentReference()) || !raw.published().equals(latest.published())
                || !raw.schemaSha256().equals(latest.schemaSha256()) || !raw.declarationSha256().equals(latest.declarationSha256())
                || !java.util.Arrays.equals(raw.schemaJson(),latest.schemaJson())
                || raw.authorizationRevision()!=latest.authorizationRevision()) throw denied();
        return raw;
    }

    private static SecurityException denied() {
        return new SecurityException("The original fixed-PK mutation lost its current authorized input version");
    }
}
