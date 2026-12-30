package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.materialization.MaterializationReadPins;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Capture;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pin;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Query;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Released;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Result;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * A local projection of an already confirmed IntervalPreparation. It cannot
 * grant an ordinary SELECT, acquire a different generation, or synthesize a
 * MaterializationReader row. Worker admission separately checks the original
 * three-role preparation rather than this host-only planner representation.
 */
final class MetaMaterializationIntervalPlanning implements MaterializationReadPins.Authority {
    private final MetaMaterializationIntervalRead.Admitted interval;
    private final Query original;
    private final Pin base;
    private final QualifiedTableName target;
    private final Function<Query,Released> retirement;

    MetaMaterializationIntervalPlanning(MetaMaterializationIntervalRead.Admitted interval,Function<Query,Released> retirement) {
        this.interval=java.util.Objects.requireNonNull(interval);this.retirement=java.util.Objects.requireNonNull(retirement);
        var observed=interval.original();var request=observed.request();var scope=request.scope();
        var endpoint=observed.role(3);var active=interval.active();
        this.original=new Query(request.owner().anchor(),request.acceptance(),scope.tenant(),scope.principal(),
                scope.authorizationRevision(),scope.minimumPublicationRevision());
        this.target=qualified(request.source().name());
        var logical=qualified(request.name());
        var physical=qualified(endpoint.table());
        if(!physical.catalog().equals(logical.catalog())||!InternalNamespace.SCHEMA_NAME.equals(physical.schema())
                ||!InternalNamespace.isCandidateTable(physical.table())||target.equals(logical)||!observed.role(1).table().equals(request.source().name())
                ||!interval.catalog().deployment().catalog().equals(logical.catalog())
                ||!interval.catalog().deployment().incarnation().equals(request.catalogIncarnation())
                ||interval.catalog().deployment().revision()!=request.catalogRevision())throw denied();
        // This local UUID is only a slot key for the existing planner interface.
        // No authorization consumer may convert it into a durable ReaderPin.
        var key=ByteBuffer.wrap(HexFormat.of().parseHex(request.digest()));
        var capture=new Capture(logical,request.incarnation(),active.id(),active.revision(),request.catalogIncarnation(),
                request.catalogRevision(),endpoint.tableUuid(),endpoint.headRevision(),endpoint.snapshot(),endpoint.headSha256(),
                active.commitFingerprint(),active.metadataLocationSha256(),endpoint.metadata().revision(),endpoint.metadata().contentSha256());
        var expiry=observed.expiresAt().isBefore(original.anchor().expiresAt())?observed.expiresAt():original.anchor().expiresAt();
        this.base=new Pin(original,capture,new UUID(key.getLong(),key.getLong()),physical,observed.revision(),expiry);
        interval.requireCurrent().run();
    }

    Query originalOwner(){return original;}

    @Override public Result acquire(Query owner,QualifiedTableName logical){
        if(!original.equals(owner))throw denied();
        interval.requireCurrent().run();
        if(base.capture().logical().equals(logical))return base;
        // The original preparation positively identifies this exact ordinary
        // Native source as TARGET. All unrelated names remain denied.
        if(target.equals(logical))return new MaterializationReadPins.Ordinary(owner,logical);
        throw denied();
    }

    @Override public PlanningCatalog.Selection readExact(Pin pin){
        requireCurrent(pin);
        var endpoint=interval.original().role(3);var primary=interval.base().primary();
        var decoder=MetaIcebergOriginals.decoder();
        var fields=decoder.exactSnapshotFields(endpoint.tableUuid(),endpoint.root(),endpoint.snapshot(),primary);
        var declaration=decoder.bind(new SchemaTableName(pin.physical().schema(),pin.physical().table()),
                endpoint.tableUuid(),endpoint.root(),endpoint.snapshot(),fields,primary);
        var selection=new SelectedTableRead(original.tenant(),original.principal(),original.authorizationRevision(),
                interval.catalog().deployment(),pin.physical(),declaration.schemaIdentity().orElseThrow().tableIdentity(),
                endpoint.headRevision(),endpoint.snapshot(),endpoint.headSha256(),primary.receipt(),
                Optional.of(new BaseContext(interval,pin)));
        requireCurrent(pin);
        return new PlanningCatalog.Selection(declaration,selection);
    }

    @Override public void requireCurrent(Pin pin){
        if(!base.equals(pin))throw denied();
        interval.requireCurrent().run();
    }

    @Override public Released releaseAfterTerminal(Query owner){
        if(!original.equals(owner))throw denied();
        return retirement.apply(owner);
    }

    record BaseContext(MetaMaterializationIntervalRead.Admitted interval,Pin pin) implements SelectedTableRead.QueryPin {
        @Override public String queryId(){return pin.owner().anchor().executionId();}
        @Override public String toString(){return "MaterializationIntervalBase("+queryId()+")";}
    }

    private static QualifiedTableName qualified(Name name){return new QualifiedTableName(name.catalog(),name.schema(),name.table());}
    private static SecurityException denied(){return new SecurityException("Native materialization interval requires its own original held source roles");}
}
