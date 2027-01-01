package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ManagedObservation;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Observation;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadUnavailable;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.MaterializationDefinitionClient;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Frozen;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Rejected;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Unconfirmed;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.TransferObject;

import java.time.Instant;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaRefreshSeedTest {
    private static final String TABLE = MaterializationDefinitionClient.candidate("refresh");

    @Test
    void exactSeedIsTheOnlyMemberOfTheOriginalEmptyParent() {
        var seed = MetaRefreshSeed.select(refresh(1, List.of(7L)), target("tenant", "alice", 1, TABLE));
        var parent = seed.parent();
        assertTrue(parent.initial());
        assertEquals(new UUID(5, 9), parent.identity().tableUuid());
        var scope = new CatalogObjectMembership.Scope("12".repeat(32), "s3://bucket/root/gen");
        var membership = CatalogObjectMembership.verifyExact(scope,
                List.of(new CatalogObjectMembership.Required("s3://bucket/root/gen/metadata/v1.json", 64)).iterator(),
                List.of(parent.metadata()).iterator());
        assertEquals(membership.digest(scope), parent.identity().membershipDigest());
        assertEquals("34".repeat(32), parent.metadata().sha256());
    }

    @Test
    void planningUsesThePrivateUuidRootAndExactSdkFieldIds() {
        var seed = MetaRefreshSeed.select(refresh(1, List.of(7L)), target("tenant", "alice", 1, TABLE));
        var head = seed.head();
        var target = new SchemaTableName(head.namespace(), head.table());
        var identity = new TableIdentity("ICEBERG", head.tableUuid(), head.location(), "schema");
        var column = new Column("id", PangrovaType.BIGINT, OptionalInt.of(1));
        var declaration = new ConnectorTableMetadata(target, List.of("id"), List.of(column), Map.of(),
                Optional.of(identity));
        var fields = Map.of(1, "id");
        seed.requireDeclaration(declaration, fields);
        assertThrows(SecurityException.class, () -> seed.requireDeclaration(declaration, Map.of(2, "id")));
        assertThrows(SecurityException.class, () -> seed.requireDeclaration(declaration, Map.of(1, "another")));
        for (var other : List.of(new TableIdentity("ICEBERG", "other", head.location(), "schema"),
                new TableIdentity("ICEBERG", head.tableUuid(), head.location() + "/other", "schema"))) {
            var replacement = new ConnectorTableMetadata(target, declaration.columns(), declaration.typedColumns(),
                    Map.of(), Optional.of(other));
            assertThrows(SecurityException.class, () -> seed.requireDeclaration(replacement, fields));
        }
    }

    @Test
    void registrationMustStillHaveExactlyTheFrozenCreateHead() {
        var seed = MetaRefreshSeed.select(refresh(1, List.of(7L)), target("tenant", "alice", 1, TABLE));
        var end = Instant.ofEpochSecond(200);
        var head = seed.head();
        seed.requireHead(new Observation(new ManagedObservation(true, List.of(), List.of(head)), end));
        var advanced = new Table(head.namespace(), TABLE, head.tableUuid(), head.location(),
                head.location() + "/metadata/v2.json", head.metadataLocation(), 2, 2);
        var replaced = new Table(head.namespace(), TABLE, new UUID(5, 10).toString(),
                head.location(), head.metadataLocation(), null, 2, 1);
        for (var changed : List.of(List.of(advanced), List.of(replaced), List.of(head, replaced))) {
            assertThrows(SecurityException.class, () -> seed.requireHead(
                    new Observation(new ManagedObservation(true, List.of(), changed), end)));
        }
        assertThrows(SecurityException.class, () -> seed.requireHead(
                new Observation(new ManagedObservation(false, List.of(), List.of()), end)));
    }

    @Test
    void refreshCannotMoveAcrossAStatementTargetOrPolicyRevision() {
        var admission = refresh(1, List.of(7L));
        for (var target : List.of(target("other", "alice", 1, TABLE), target("tenant", "bob", 1, TABLE),
                target("tenant", "alice", 2, TABLE),
                target("tenant", "alice", 1, MaterializationDefinitionClient.candidate("other")))) {
            assertThrows(SecurityException.class, () -> MetaRefreshSeed.select(admission, target));
        }
    }

    @Test
    void privateAdmissionIsInvisibleUntilConfirmedAndCannotBeResubmitted() {
        var admission = new MetaRefreshAdmission();
        var intent = refresh(1, List.of(7L));
        admission.freeze(intent, () -> {
            assertThrows(IllegalStateException.class, admission::get);
            assertThrows(IllegalStateException.class, () -> admission.freeze(intent, () -> new Frozen(9)));
            return new Frozen(8);
        });
        assertEquals(intent, admission.get());
        admission.freeze(intent, () -> { throw new AssertionError("Repeated freeze"); });
        assertThrows(SecurityException.class,
                () -> admission.freeze(refresh(1, List.of(8L)), () -> new Frozen(9)));
    }

    @Test
    void unknownRejectedAndLateOutcomesNeverExposeOrReissueThePrivateWrite() {
        var intent = refresh(1, List.of(7L));
        for (var failure : List.of(new Unconfirmed(), new Frozen(0))) {
            var admission = new MetaRefreshAdmission();
            assertThrows(IllegalStateException.class, () -> admission.freeze(intent, () -> failure));
            assertThrows(IllegalStateException.class, admission::get);
            assertThrows(IllegalStateException.class, () -> admission.freeze(intent, () -> new Frozen(10)));
        }
        var expired = new MetaRefreshAdmission();
        assertThrows(IllegalStateException.class, () -> expired.freeze(intent, () -> {
            throw new IllegalStateException("Deadline expired after send");
        }));
        assertThrows(IllegalStateException.class, expired::get);
        assertThrows(IllegalStateException.class, () -> expired.freeze(intent, () -> new Frozen(10)));
    }

    @Test
    void refreshRejectionsPreserveAuthorityMeaningAndNeverAdmitWrites() {
        var intent = refresh(1, List.of(7L));
        var reasons = java.util.Map.of(
                SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, PangrovaErrorCode.ACCESS_DENIED,
                SourceAuthorityUnavailable.Reason.NO_QUORUM, PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                SourceAuthorityUnavailable.Reason.DEADLINE, PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                SourceAuthorityUnavailable.Reason.CONFLICT, PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED,
                SourceAuthorityUnavailable.Reason.STALE_PUBLICATION_EPOCH, PangrovaErrorCode.MATERIALIZATION_FENCE_REJECTED);
        reasons.forEach((reason, code) -> {
            var admission = new MetaRefreshAdmission();
            var error = assertThrows(PangrovaException.class,
                    () -> admission.freeze(intent, () -> new Rejected(reason)));
            assertEquals(code, error.getErrorCode());
            assertThrows(IllegalStateException.class, admission::get);
            assertThrows(IllegalStateException.class, () -> admission.freeze(intent, () -> new Frozen(10)));
        });
    }

    @Test
    void nativeCandidateReadDoesNotTurnTransportFailureIntoPermissionDenial() {
        var lost = new ReadUnavailable(
                SourceAuthorityUnavailable.Reason.NO_QUORUM);
        var denied = new ReadUnavailable(
                SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
        assertEquals(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                assertThrows(PangrovaException.class, () -> MetaRefreshSeed.observation(lost)).getErrorCode());
        assertEquals(PangrovaErrorCode.ACCESS_DENIED,
                assertThrows(PangrovaException.class, () -> MetaRefreshSeed.observation(denied)).getErrorCode());
    }

    private static Target target(String tenant, String principal, long revision, String table) {
        return new Target(tenant, principal, revision, "lake", "lake-1", 2, "__pangrova_materializations", table);
    }

    private static Intent refresh(long epoch, List<Long> heads) {
        var owner = new DdlOwner(new ExecutionAnchor("refresh", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new Intent(owner, "21".repeat(32), new Scope("tenant", "alice", 1, 0),
                new Name("lake", "sales", "totals"), "lake-1", 2, new UUID(1, 2), true,
                List.of(new Source(new Name("lake", "raw", "items"), "lake-1", new UUID(3, 4))),
                epoch, new Refresh("26".repeat(32), heads, candidate(owner, new UUID(5, 9)), metadata()));
    }

    private static TransferObject metadata() {
        var original = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "12".repeat(32), "root/gen/metadata/v1.json", "exact-v1", 64);
        return new TransferObject(original, "34".repeat(32));
    }

    private static ManagedIcebergCatalogIntentCodec.CreateTable candidate(DdlOwner owner, UUID physical) {
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "21".repeat(32), 1, Optional.empty());
        return new ManagedIcebergCatalogIntentCodec.CreateTable("__pangrova_materializations",
                MaterializationDefinitionClient.candidate(owner.anchor().executionId()), physical,
                "s3://bucket/root/gen", "s3://bucket/root/gen/metadata/v1.json", 2, Optional.of(permit));
    }
}
