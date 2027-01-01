package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.persistence.workflow.api.file.StageImportDestinationBaseReader;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Objects;

/** One enrolled Coordinator owns every FILE lookup, subject check and registry mutation. */
final class QueryFileServices {
    private final CoordinatorMetaRuntime runtime;
    private final MetaFileSpaceRegistry spaces;
    private final MetaStorageProfileRegistry profiles;
    private final CoordinatorMetaFileAuthority subjects;
    private final MetaStageImportIntents requests;
    private final MetaCopySourceReadAdmissions copy;

    private QueryFileServices(CoordinatorMetaRuntime meta) {
        runtime = meta;
        spaces = new MetaFileSpaceRegistry(meta);
        profiles = new MetaStorageProfileRegistry(meta);
        subjects = new CoordinatorMetaFileAuthority(meta);
        requests = new MetaStageImportIntents(meta);
        copy = new MetaCopySourceReadAdmissions(meta, profiles, false);
    }

    static QueryFileServices fromMeta(CoordinatorMetaRuntime meta) {
        return new QueryFileServices(Objects.requireNonNull(meta, "Meta runtime"));
    }

    /** Stage task seals use the execution route even on a QUERY host that never elects a DDL leader. */
    long executionAuthorityEpoch() {
        return runtime.executionAuthorityEpoch();
    }

    FileSpaceRegistry spaces() {
        return spaces;
    }

    MetaFileDirectoryIndex directory(UserIdentity user) {
        return new MetaFileDirectoryIndex(runtime, activeTenant(user), user.principal());
    }

    StorageProfileRegistry profiles() {
        return profiles;
    }

    StageImportDestinationBaseReader stageBases() {
        return subjects::currentStageBase;
    }

    MetaCopySourceReadAdmissions copySourceReads() { return copy; }

    MetaStageImportIntents stageImports() {
        return requests;
    }

    FileSpaceAuthority subjects() {
        return subjects;
    }

    CoordinatorMetaFileAuthority stageAuthority() {
        return subjects;
    }

    String activeTenant(UserIdentity user) {
        return subjects.activeTenant(user);
    }

    AccessControl accessControl(AccessControl delegate) {
        return delegate == null ? null : new CoordinatorMetaFileAccessControl(subjects, delegate);
    }
}
