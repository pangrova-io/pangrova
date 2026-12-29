package org.pangrova.server.coordinator.bootstrap;

import jakarta.ws.rs.ServiceUnavailableException;
import org.pangrova.metastore.client.QualityResultAuthorityClient.ReadResult;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource.History;
import org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource.Measurement;
import org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource.Target;

import java.util.List;
import java.util.Optional;

/** Rebind both the current table authorization and the original write subject at the source cut. */
record MetaWriteQualityHistory(CoordinatorMetaCatalogAuthority authority,
        MetaCatalogDeploymentProjection projection) implements History {
    @Override
    public Optional<Measurement> read(UserIdentity user, String tenant, Target target) {
        var access = authority.qualityAccess(user, tenant, target.catalog(), target.schema(), false);
        if (!access.canSelectTable(target.catalog(), target.schema(), target.table())) return Optional.empty();
        var catalog = access.catalog(target.catalog());
        if (catalog.isEmpty()) return Optional.empty();
        var selected = catalog.orElseThrow();
        projection.requireCurrent(tenant, List.of(selected));
        var scope = new Scope(tenant, user.principal(), access.revision(), selected.name(), selected.incarnationId(),
                target.schema(), target.table(), target.tableId());
        access.requireLive();
        var result = access.runtime().qualityResultAuthority().readWriteMeasurement(scope, selected.revision(),
                target.execution(), target.rule(), access.deadline(), access.workflow());
        access.requireLive();
        if (result instanceof ReadResult.Unavailable missing && missing.reason() == Reason.PERMISSION_DENIED) {
            return Optional.empty();
        }
        if (!(result instanceof ReadResult.WriteMeasurement measured)) {
            throw new ServiceUnavailableException("Write measurement is not confirmed");
        }
        return Optional.of(new Measurement(target.rule(), measured.committedRevision(),
                measured.totalRows(), measured.failedRows()));
    }
}
