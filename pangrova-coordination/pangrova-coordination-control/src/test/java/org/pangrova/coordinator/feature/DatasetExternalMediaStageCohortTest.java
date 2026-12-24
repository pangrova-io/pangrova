package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.file.FileAuthorityTestFixture;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;

import javax.sql.DataSource;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original PostgreSQL Stage ACLs must admit an entire metadata cohort at one linearization point. */
class DatasetExternalMediaStageCohortTest {
    private static final UserIdentity ALICE = new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH);
    private static final String ROLE = "stage_cohort";
    private static final String TENANT = "tenant-a";
    private static final String SECRET = "stage-cohort-fixture-secret";

    @Test
    void neverCombinesDisjointStagePrivilegesFromTwoCommittedAuthorityRevisions() throws Exception {
        verify(SharedPostgresContainer.migratedDataSource("stage_cohort_authority"));
    }

    static void verify(DataSource db) throws Exception {
        var authority = FileAuthorityTestFixture.provision(db);
        var roles = new JdbcRoleStore(db);
        roles.createRole(Role.of(ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(ALICE.principal(), ROLE));
        var grants = new JdbcGrantStore(db);
        var access = new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new JdbcRowPolicyStore(db)),
                new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        var profiles = new JdbcStorageProfileRegistry(db);
        var profile = new StorageProfile("media", StorageType.S3, "cohort-bucket", "",
                "http://localhost:9000", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        assertThat(profiles.createIfAbsent(profile)).isTrue();
        var revision = profiles.getCurrentRevision("media").orElseThrow();
        var spaces = new JdbcFileSpaceRegistry(db);
        var first = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "a", true,
                "media", "s3://cohort-bucket/a", false, "", "alice"), false);
        var second = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "b", true,
                "media", "s3://cohort-bucket/b", false, "", "alice"), false);
        for (var stage : List.of(first, second)) {
            grants.addGrant(grant(Privilege.USAGE_STAGE, stage.name()));
        }
        grants.addGrant(PrivilegeGrant.of(ROLE, Privilege.READ_STORAGE_PROFILE, "STORAGE_PROFILE",
                "media", null, null, null));
        grants.addGrant(grant(Privilege.READ_STAGE, first.name()));
        var swapped = new AtomicBoolean();
        var afterSuccessfulBoundary = new AtomicBoolean(true);
        var boundaryCount = new AtomicInteger();
        FileSpaceAuthority ordered = new FileSpaceAuthority() {
            @Override public <T> T read(Supplier<T> operation) {
                boundaryCount.incrementAndGet();
                T observed = authority.read(operation);
                // Both mutations are real committed PostgreSQL ACL changes,
                // after the first successful boundary and before a second,
                // if the caller incorrectly uses independent Stage checks.
                if (afterSuccessfulBoundary.compareAndSet(true, false)) {
                    assertThat(grants.revokeGrants(ROLE, Privilege.READ_STAGE, "media", "raw", "a")).isOne();
                    grants.addGrant(grant(Privilege.READ_STAGE, second.name()));
                    swapped.set(true);
                }
                return observed;
            }
            @Override public UserIdentity resolve(UserIdentity actor, FileSpace space) {
                return authority.resolve(actor, space);
            }
        };
        var issuer = new FileSpaceAccessService(spaces, profiles, access,
                new FileSpaceAccessService.FileSpaceAccessContext("media", Duration.ofMinutes(5),
                        System::currentTimeMillis, () -> {
                            throw new AssertionError("Metadata cohort must not mint a Worker ticket");
                        }, new FileGrantAudit(event -> {}), SECRET, ordered));
        var proofs = new DatasetExternalMediaProofs(issuer, new WorkerFileClient(HttpClient.newHttpClient(), SECRET));
        var firstMember = member(first, profile, revision.incarnationId(), revision.revision());
        var secondMember = member(second, profile, revision.incarnationId(), revision.revision());
        var cohort = List.of(firstMember, secondMember);
        assertThatThrownBy(() -> proofs.requireCurrentStages(ALICE, TENANT, cohort))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("READ_STAGE");
        assertThat(swapped).isFalse();
        assertThat(boundaryCount).hasValue(1);

        afterSuccessfulBoundary.set(false);
        grants.addGrant(grant(Privilege.READ_STAGE, second.name()));
        proofs.requireCurrentStages(ALICE, TENANT, cohort);
        assertThat(boundaryCount).hasValue(2);
        // An exact duplicate scope may share a single current authorization
        // observation, but cannot hide a foreign or unavailable Stage.
        proofs.requireCurrentStages(ALICE, TENANT, List.of(firstMember, firstMember, secondMember));
        assertThat(boundaryCount).hasValue(3);
        assertThat(grants.revokeGrants(ROLE, Privilege.READ_STAGE, "media", "raw", "a")).isOne();
        assertThatThrownBy(() -> proofs.requireCurrentStages(ALICE, TENANT, cohort))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("READ_STAGE");
        assertThat(boundaryCount).hasValue(4);
        assertThatThrownBy(() -> proofs.requireCurrentStages(ALICE, TENANT, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> proofs.requireCurrentStages(ALICE, TENANT,
                java.util.Collections.nCopies(257, secondMember))).isInstanceOf(IllegalArgumentException.class);
        assertThat(boundaryCount).hasValue(4);
    }

    private static PrivilegeGrant grant(Privilege privilege, String name) {
        return PrivilegeGrant.of(ROLE, privilege, "STAGE", "media", "raw", name, null);
    }

    private static DatasetExternalMediaManifest.DeclaredMember member(FileSpace stage,
            StorageProfile profile, String incarnation, long revision) {
        var object = new ObjectLocation(profile, stage.name()).exactRevision("item.bin", "version-v1", 4);
        return new DatasetExternalMediaManifest.DeclaredMember(stage.name(), stage.id(), stage.updatedAt(),
                profile.name(), UUID.fromString(incarnation), revision, "item.bin", object, "e".repeat(64), 0, 4);
    }
}
