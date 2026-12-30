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
        if(response.hasObservation()&&(response.getObservation().hasRetainedIcebergOriginal()||response.getObservation().hasMaterializationNativeOriginal()||response.getObservation().hasManagedNativeSlot()))
            throw invalid("Foreign private materialization REDO observation");
        return requireIdentity(route,response,catalog,incarnation,catalogRevision,deadline);
    }

    static Instant requireNativeSlot(ReadRoute route,ReadManagedIcebergCatalogResponse response,String catalog,
            String incarnation,long catalogRevision,Instant deadline){
        var v=response.getObservation();
        if(!response.hasObservation()||!v.getPresent()||v.hasRetainedIcebergOriginal()||!v.hasManagedNativeSlot()||v.hasMaterializationNativeOriginal()
                ||v.hasOrdinaryNativeOriginal()||v.hasOrdinaryIcebergAppend()||v.hasOrdinaryIcebergPreparation()
                ||v.hasPaimonSchema()||v.hasVisibleTables()||v.hasVisibleNamespaces()||v.getTablesCount()!=0||v.getNamespacesCount()!=0)
            throw invalid("Foreign or mixed native slot observation");
        return requireIdentity(route,response,catalog,incarnation,catalogRevision,deadline);
    }

    static Instant requirePrivate(ReadRoute route,ReadManagedIcebergCatalogResponse response,String catalog,
            String incarnation,long catalogRevision,Instant deadline){
        if(response.hasObservation()&&(response.getObservation().hasManagedNativeSlot()||response.getObservation().hasRetainedIcebergOriginal()))throw invalid("Foreign native slot observation");
        if(!response.hasObservation())throw invalid("Missing private materialization REDO observation");
        var value=response.getObservation();
        if(!value.getPresent()||!value.hasMaterializationNativeOriginal()||value.hasOrdinaryNativeOriginal()
                ||value.hasOrdinaryIcebergAppend()||value.hasOrdinaryIcebergPreparation()||value.hasPaimonSchema()
                ||value.hasVisibleTables()||value.hasVisibleNamespaces()||value.getTablesCount()!=0||value.getNamespacesCount()!=0)
            throw invalid("Foreign private materialization REDO observation");
        return requireIdentity(route,response,catalog,incarnation,catalogRevision,deadline);
    }

    static Instant requireRetained(ReadRoute route,ReadManagedIcebergCatalogResponse response,String catalog,
            String incarnation,long revision,Instant deadline){
        var v=response.getObservation();
        if(!response.hasObservation()||!v.getPresent()||!v.hasRetainedIcebergOriginal()||v.hasMaterializationNativeOriginal()
                ||v.hasManagedNativeSlot()||v.hasOrdinaryNativeOriginal()||v.hasOrdinaryIcebergAppend()||v.hasOrdinaryIcebergPreparation()
                ||v.hasPaimonSchema()||v.hasVisibleTables()||v.hasVisibleNamespaces()||v.getTablesCount()!=0||v.getNamespacesCount()!=0)
            throw invalid("Foreign or mixed retained Iceberg observation");
        return requireIdentity(route,response,catalog,incarnation,revision,deadline);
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
