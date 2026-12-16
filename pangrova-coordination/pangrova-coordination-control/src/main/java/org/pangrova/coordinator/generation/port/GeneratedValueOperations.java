package org.pangrova.coordinator.generation.port;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;

/** Generated-value operations required by query dispatch and DDL; the original owner enforces access. */
@Internal
public interface GeneratedValueOperations {
    /** Observes whether the exact generated definition can be admitted. */
    void requireSynchronousDefinition(QualifiedTableName table, GeneratedColumnSet definitions,
            UserIdentity user, ConnectorSession session, ConnectorMetadata metadata);

    /** Observes the protected write's eligibility without allocating output. */
    void requireWritePreflight(QualifiedTableName table, GeneratedColumnSet definitions, UserIdentity user,
            ConnectorSession session, String operation, boolean ordinaryInsert);

    /** Reports only the original subject's currently authorized builds. */
    List<GeneratedValueBuildStatus> ownedBuildStatus(GeneratedValueMaintenanceTarget target);

    /** Resumes the original subject's authorized build. */
    int resumeOwnedBuild(GeneratedValueMaintenanceTarget target, String column, Instant now);

    /** Cancels the original subject's authorized builds. */
    int cancelOwnedBuilds(GeneratedValueMaintenanceTarget target, String column, Instant now);
}
