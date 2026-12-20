package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Branch and tag management operations for Paimon tables.
 */
final class PaimonBranchTagOperations {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonBranchTagOperations.class);
    private static final String DEFAULT_BRANCH = "main";

    private PaimonBranchTagOperations() {}

    /**
     * Rejects a branch name that is not a user-managed branch.
     *
     * <p>An empty name reaches the SDK as a malformed path, and the default branch is what retained
     * publication pins the table to ({@link PaimonRetainedPublicationTag}), so dropping it as a side
     * effect of a procedure would strand the publication authority rather than clean up a branch.</p>
     *
     * @param branchName requested branch name
     */
    static void requireOrdinaryBranch(String branchName) {
        if (branchName == null || branchName.isBlank()) {
            throw new IllegalArgumentException("Branch name is required");
        }
        PaimonRetainedPublicationTag.requireOrdinaryTag(branchName);
        if (DEFAULT_BRANCH.equals(branchName)) {
            throw new IllegalArgumentException(
                    "The default main branch is not a user-managed branch: retained publication requires it");
        }
    }

    static void createBranch(Table table, PaimonTableHandle handle, String branchName,
            org.pangrova.connector.api.metadata.BranchCreationOptions options) {
        java.util.Objects.requireNonNull(options, "options");
        requireOrdinaryBranch(branchName);
        if (options.sourceSnapshotId().isPresent() || options.maxReferenceAgeMillis().isPresent()) {
            throw new UnsupportedOperationException(
                    "Paimon branch creation does not support a snapshot source or reference lifetime");
        }
        options.sourceTag().ifPresent(PaimonRetainedPublicationTag::requireOrdinaryTag);
        if (options.sourceTag().isPresent()) table.createBranch(branchName, options.sourceTag().orElseThrow());
        else table.createBranch(branchName);
        LOG.info("event=branch_created table={}.{} branch={}",
                handle.schemaName(), handle.tableName(), branchName);
    }

    static void dropBranch(Table table, PaimonTableHandle handle, String branchName) {
        deleteBranchAndConfirm(table, branchName);
        LOG.info("event=branch_dropped table={}.{} branch={}",
                handle.schemaName(), handle.tableName(), branchName);
    }

    /** FileSystemBranchManager can swallow I/O errors and ignore a false delete result. */
    static void deleteBranchAndConfirm(Table table, String branchName) {
        requireOrdinaryBranch(branchName);
        if (!(table instanceof FileStoreTable files)) {
            throw new UnsupportedOperationException("Paimon branch removal requires verifiable file store metadata");
        }
        files.deleteBranch(branchName);
        if (files.branchManager().branchExists(branchName)) {
            throw new IllegalStateException("Paimon branch removal is unconfirmed: the directory is still present");
        }
    }

    static void createTag(Table table, PaimonTableHandle handle, String tagName) {
        PaimonRetainedPublicationTag.requireOrdinaryTag(tagName);
        table.createTag(tagName);
        LOG.info("event=tag_created table={}.{} tag={}",
                handle.schemaName(), handle.tableName(), tagName);
    }

    /** The caller validates the owner first. SDK deleteTag uses deleteQuietly even on an I/O failure. */
    static void deleteAndConfirm(Table table, String tagName) {
        if (!(table instanceof FileStoreTable files)) {
            throw new UnsupportedOperationException("Paimon tag removal requires verifiable file store metadata");
        }
        files.deleteTag(tagName);
        if (files.tagManager().get(tagName).isPresent()) {
            throw new IllegalStateException("Paimon tag removal is unconfirmed: the reference is still present");
        }
    }

    static void dropTag(Table table, PaimonTableHandle handle, String tagName) {
        PaimonRetainedPublicationTag.requireOrdinaryTag(tagName);
        deleteAndConfirm(table, tagName);
        LOG.info("event=tag_dropped table={}.{} tag={}",
                handle.schemaName(), handle.tableName(), tagName);
    }
}
