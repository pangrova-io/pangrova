package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.IOException;
import java.sql.SQLException;

/** Storage definitions go through the enrolled Coordinator. Grants use the independent admin session. */
record IndependentStageAuthority(IndependentLocalProcesses processes, ProcessMetaAuthority meta, String coordinator) {
    StorageProfileRevision profile(StorageProfile original, String... roles) throws IOException, SQLException {
        var revision = meta.createProfile(coordinator, original);
        for (var role : roles) {
            grant("READ_STORAGE_PROFILE", "STORAGE PROFILE " + identifier(original.name()), role);
            grant("VIEW_STORAGE_PROFILE", "STORAGE PROFILE " + identifier(original.name()), role);
        }
        return revision;
    }

    FileSpace stage(String name, String... roles) throws IOException, SQLException {
        for (var role : roles) grant("USAGE_STAGE", "STAGE spec_catalog.default." + identifier(name), role);
        return meta.stage(coordinator, "spec_catalog", "default", name);
    }

    ProcessMetaAuthority.Destination target(String catalog, String table) throws IOException {
        var destination = meta.destination(coordinator, catalog, table);
        if (destination.version() != 0) throw new IOException("Expected the empty original Stage target");
        return destination;
    }

    java.util.Optional<ProcessMetaAuthority.OriginalWriteReceipt> originalWriteReceipt(String executionId)
            throws IOException {
        return meta.originalWriteReceipt(coordinator, executionId);
    }

    ProcessMetaAuthority.AcceptedBlob acceptedBlob(String catalog, String table, long version,
            String execution, String fingerprint) throws IOException {
        return meta.acceptedBlob(coordinator, catalog, "default", table, version, execution, fingerprint);
    }

    void reviewerCatalog() throws SQLException {
        grant("ALL", "CATALOG spec_catalog", "spec_target_insert");
    }

    void reviewerTable(String catalog, String table) throws SQLException {
        grant("SELECT", "TABLE " + identifier(catalog) + ".default." + identifier(table), "spec_target_insert");
    }

    private void grant(String privilege, String target, String role) throws SQLException {
        processes.stagePrivilege("GRANT " + privilege + " ON " + target + " TO ROLE " + identifier(role));
    }

    private static String identifier(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }
}
