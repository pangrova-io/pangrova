package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.materialization.MaterializationReadPins;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pin;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Query;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Released;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Result;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;

import java.util.Optional;
import java.util.function.Function;

/** Only the confirmed private writer's ordinary source is known to be
 * ordinary. It has no foreground MRD/physical reader grant. */
final class MetaMaterializationOrdinaryWriterPlanning implements MaterializationReadPins.Authority {
    private final Intent intent;
    private final QualifiedTableName source;
    private final Query original;
    private final CoordinatorMetaCatalogAuthority.Access access;
    private final Runnable requireOwner;
    private final Function<Query,Released> retirement;

    MetaMaterializationOrdinaryWriterPlanning(Intent intent,CoordinatorMetaCatalogAuthority.Access access,
            Runnable requireOwner,Function<Query,Released> retirement){
        this.intent=java.util.Objects.requireNonNull(intent);this.access=java.util.Objects.requireNonNull(access);
        this.requireOwner=java.util.Objects.requireNonNull(requireOwner);this.retirement=java.util.Objects.requireNonNull(retirement);
        if(!(intent.operation() instanceof Refresh refresh)||intent.dependency().isPresent()||intent.interval().isPresent()
                ||intent.sources().size()!=1||intent.sources().get(0).logical()||refresh.sourceHeads().size()!=1)throw denied();
        var name=intent.sources().get(0).name();source=new QualifiedTableName(name.catalog(),name.schema(),name.table());
        var scope=intent.scope();original=new Query(intent.owner().anchor(),intent.acceptanceSha256(),scope.tenant(),
                scope.principal(),scope.authorizationRevision(),scope.minimumPublicationRevision());
    }
    Query originalOwner(){return original;}

    @Override public Result acquire(Query owner,QualifiedTableName logical){
        if(!original.equals(owner)||!source.equals(logical))throw denied();
        requireOwner.run();access.requireLive();
        var selected=intent.sources().get(0);var refresh=(Refresh)intent.operation();
        if(access.revision()!=original.authorizationRevision()||!access.canSelectTable(source.catalog(),source.schema(),source.table()))
            throw denied();
        var catalog=access.catalog(source.catalog()).orElseThrow(MetaMaterializationOrdinaryWriterPlanning::denied);
        if(!catalog.incarnationId().equals(selected.catalogIncarnation())||catalog.revision()!=intent.catalogRevision()
                ||!catalog.name().equals(intent.name().catalog()))throw denied();
        var target=new IcebergInputReader.Target(original.tenant(),original.principal(),access.revision(),
                catalog.name(),catalog.incarnationId(),catalog.revision(),source.schema(),source.table());
        var inputs=access.runtime().managedIcebergCatalogAuthority().inputs();
        var result=refresh.sourceHeads().get(0)==1
                ?inputs.readEmptyDeclaration(target,Optional.of(selected.tableUuid()),Optional.empty(),intent.owner(),
                        intent.acceptanceSha256(),access.deadline(),access.workflow())
                :inputs.read(target,Optional.of(selected.tableUuid()),Optional.empty(),Optional.empty(),access.deadline(),access.workflow());
        if(!(result instanceof IcebergInputReader.Input input)||!input.uuid().equals(selected.tableUuid())
                ||input.snapshot().headRevision()!=refresh.sourceHeads().get(0)
                ||input.rowFilter().isPresent()||input.columns().stream().anyMatch(c->!c.readable()||c.requiresMask()))throw denied();
        access.workflow().limit(input.expiresAt());access.requireLive();requireOwner.run();
        // Not a data grant. The normal managed planner obtains actual selected
        // Native schema and current ACL independently; the protected stage and
        // worker recheck the exact frozen original writer and source.
        return new MaterializationReadPins.Ordinary(owner,logical);
    }

    @Override public PlanningCatalog.Selection readExact(Pin pin){throw denied();}
    @Override public void requireCurrent(Pin pin){throw denied();}
    @Override public Released releaseAfterTerminal(Query owner){
        if(!original.equals(owner))throw denied();return retirement.apply(owner);
    }
    private static SecurityException denied(){return new SecurityException("Original private writer may plan only its own confirmed ordinary source");}
}
