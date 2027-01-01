package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.StageImportAuthorityClient.Destination;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;

/** Resolve the selected INSERT target under a fresh authority cut and decode its original format declaration. */
final class MetaStageTableDeclaration {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final Optional<Path> pluginDirectory;

    MetaStageTableDeclaration(CoordinatorMetaRuntime runtime) {
        this(runtime, Optional.empty());
    }

    MetaStageTableDeclaration(CoordinatorMetaRuntime runtime, Optional<Path> pluginDirectory) {
        this.runtime = runtime;
        this.pluginDirectory = pluginDirectory;
    }

    ConnectorTableMetadata read(Destination target) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var row = runtime.sourcePublicationAuthority().lanceDeclarations().read(
                runtime.sourceActor(deadline), target, deadline, workflow);
        var key = new SourceTableKey(target.tenant(), new SchemaTableName(target.schema(), target.table()));
        // These are the immutable CREATE scalars, never a projection of the current published manifest.
        var original = new SourceTableState(key, target.physicalId(), target.datasetUri(), row.generation(), 1, 0, 0,
                row.schema().toByteArray(), row.document().toByteArray());
        var declaration = MetaLanceCreation.installed(pluginDirectory,
                format -> format.restore(target.catalog(), original));
        workflow.requireLive();
        runtime.requireLive();
        return declaration;
    }
}
