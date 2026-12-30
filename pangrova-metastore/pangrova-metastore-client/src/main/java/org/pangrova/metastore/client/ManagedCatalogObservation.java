package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.time.Instant;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Validate the selected route, catalog binding, read cut and lifetime before inspecting a projection. */
final class ManagedCatalogObservation {
    private ManagedCatalogObservation() {}

    static Instant require(ReadRoute route, ReadManagedIcebergCatalogResponse response, String catalog,
            String incarnation, long catalogRevision, Instant deadline) {
        if(response.hasObservation()&&response.getObservation().hasMaterializationNativeOriginal())
            throw invalid("Foreign private materialization REDO observation");
        return requireIdentity(route,response,catalog,incarnation,catalogRevision,deadline);
    }

    static Instant requirePrivate(ReadRoute route,ReadManagedIcebergCatalogResponse response,String catalog,
            String incarnation,long catalogRevision,Instant deadline){
        if(!response.hasObservation())throw invalid("Missing private materialization REDO observation");
        var value=response.getObservation();
        if(!value.getPresent()||!value.hasMaterializationNativeOriginal()||value.hasOrdinaryNativeOriginal()
                ||value.hasOrdinaryIcebergAppend()||value.hasOrdinaryIcebergPreparation()||value.hasPaimonSchema()
                ||value.hasVisibleTables()||value.hasVisibleNamespaces()||value.getTablesCount()!=0||value.getNamespacesCount()!=0)
            throw invalid("Foreign private materialization REDO observation");
        return requireIdentity(route,response,catalog,incarnation,catalogRevision,deadline);
    }

    private static Instant requireIdentity(ReadRoute route,ReadManagedIcebergCatalogResponse response,String catalog,
            String incarnation,long catalogRevision,Instant deadline){
        if (!response.hasObservation()) throw invalid("Missing managed catalog observation");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt()) {
            throw invalid("Incomplete managed catalog observation");
        }
        if (!catalog.equals(value.getCatalog()) || !incarnation.equals(value.getCatalogIncarnation())
                || value.getCatalogRevision() != catalogRevision) {
            throw invalid("Managed catalog observation identity mismatch");
        }
        Instant observed = ReadObservationChecks.requireReadCut(route, value.getRoute(), value.getApplied(),
                value.getObservedAt(), deadline);
        return ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(),
                deadline, "Invalid managed catalog observation lifetime");
    }
}
