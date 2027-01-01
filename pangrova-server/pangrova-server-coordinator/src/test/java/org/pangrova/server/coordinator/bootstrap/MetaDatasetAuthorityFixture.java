package org.pangrova.server.coordinator.bootstrap;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SetRel;
import io.substrait.proto.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import static org.assertj.core.api.Assertions.assertThat;

abstract class MetaDatasetAuthorityFixture {
    final Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
    static final String SHA = "a".repeat(64);
    MetaFileFixture meta;
    FileSpace stage;
    StorageProfileRevision profile;
    com.sun.net.httpserver.HttpServer endpoint;

    MetaFileFixture deployment(Path work) throws Exception {
        return MetaFileFixture.metadata(work, false);
    }

    @BeforeEach
    void start(@TempDir Path work) throws Exception {
        meta = deployment(work);
        endpoint = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        endpoint.start();
        meta.startControlPlane(endpoint.getAddress().getPort());
        assertThat(meta.profiles().createIfAbsent(new StorageProfile("media", StorageType.S3, "bucket", "",
                "", "", Map.of(), Map.of()))).isTrue();
        profile = meta.profiles().getCurrentRevision("media").orElseThrow();
        stage = meta.spaces().create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing",
                true, "media", "s3://bucket/stage", true, "", "lake-owner"), false);
    }

    @AfterEach
    void close() throws Exception {
        try {
            if (meta != null) meta.close();
        } finally {
            if (endpoint != null) endpoint.stop(0);
        }
    }

    MetaDatasetLifecycle store() {
        return new MetaDatasetLifecycle(meta::runtime);
    }

    // Use the real CAS directly, bypassing declaration admission. Meta must reject the foreign source.
    void rawPagedMembership(Key key, DatasetMediaPageDeclaration.Page page) {
        var op = store().operation();
        var before = op.require(key);
        var ledger = DatasetLedger.decode(before.row());
        ledger.paged.append(page);
        op.apply(Optional.of(before), before.row().withControl(ledger.encode(before.row())));
    }

    record PagedMedia(DatasetMediaPageDeclaration.Header header,
            List<DatasetMediaPageDeclaration.Page> pages) {}

    record EnrolledPagedMedia(Definition definition, TrainingDatasetVersion logical,
            Intent intent, List<DatasetSourceHold> holds) {}

    static PagedMedia pagedMedia(List<DatasetExternalMediaManifest.DeclaredMember> members,
            String first, String second) {
        var left = mappedPage(0, members.subList(0, 8), first);
        var right = mappedPage(1, members.subList(8, 9), second);
        String a = DatasetMediaPageDeclaration.leafSha256(0, 8, left.canonicalWire());
        String b = DatasetMediaPageDeclaration.leafSha256(1, 1, right.canonicalWire());
        return new PagedMedia(new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 9,
                DatasetMediaPageDeclaration.combine(a, b)),
                List.of(new DatasetMediaPageDeclaration.Page(0, left.declaration(), List.of(b)),
                        new DatasetMediaPageDeclaration.Page(1, right.declaration(), List.of(a))));
    }

    static DatasetMediaPageDeclaration.Page mappedPage(int ordinal,
            List<DatasetExternalMediaManifest.DeclaredMember> members, String source) {
        var mapping = members.stream().collect(java.util.stream.Collectors.toMap(
                DatasetExternalMediaManifest.DeclaredMember::memberId, ignored -> source));
        return new DatasetMediaPageDeclaration.Page(ordinal,
                new DatasetExternalMediaManifest.Declaration(members, Map.of(), mapping), List.of());
    }

    EnrolledPagedMedia enrollPagedMedia(MetaDatasetLifecycle store, String name,
            Source first, Source second, DatasetMediaPageDeclaration.Header header) {
        return enrollPagedMedia(store, name, List.of(first, second), header);
    }

    EnrolledPagedMedia enrollPagedMedia(MetaDatasetLifecycle store, String name,
            List<Source> sources, DatasetMediaPageDeclaration.Header header) {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var first = sources.get(0);
        var definition = mediaDefinition(key, first);
        var holds = new java.util.ArrayList<DatasetSourceHold>();
        holds.add(new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner()));
        sources.subList(1, sources.size()).forEach(source -> holds.add(secondary(definition, source)));
        var old = catalog(key, first, sources.get(1));
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var document = (com.fasterxml.jackson.databind.node.ObjectNode)
                org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                        old.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        document.put("read_strategy", "SNAPSHOT");
        document.put("source_query", sources.stream().map(source -> "SELECT id AS label FROM " + source.id())
                .collect(java.util.stream.Collectors.joining(" UNION ALL ")));
        var snapshots = document.putObject("source_snapshots");
        var lineage = document.putArray("lineage");
        sources.forEach(source -> {
            snapshots.put(source.id(), source.snapshot());
            lineage.add(source.id());
        });
        var sourceSnapshots = sources.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                Source::id, Source::snapshot));
        old = new TrainingDatasetVersion(old.id(), old.version(), old.ownerPrincipal(), sourceSnapshots,
                old.featureVersions(), old.labelColumn(), old.normalizedPlan(), old.normalizedPlanSha256(),
                old.splitKind(), old.splitSeed(), old.splitSpecJson(), old.schemaJson(), lineage.toString(),
                old.definitionJson(), old.definitionSha256(), now);
        document.set("external_media", mapper.valueToTree(header));
        document.set("source_consistency", org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                document.path("source_snapshots"), SHA));
        var logical = mediaLogical(old, document);
        var target = new TablePermission(new QualifiedTableName("lake", "ml", name), Set.of(),
                Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var permissions = new java.util.ArrayList<TablePermission>();
        sources.forEach(source -> permissions.add(select(source.id().substring("cat.raw.".length()))));
        permissions.add(target);
        var scope = new DeferredAuthorizationScope(permissions, Optional.empty());
        var intent = new Intent("owner", scope);
        store.createWithSources(logical, definition, holds, false, now);
        return new EnrolledPagedMedia(definition, logical, intent, List.copyOf(holds));
    }

    static NamedStruct mediaSchema(String name) {
        return NamedStruct.newBuilder().addNames(name).setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(Type.newBuilder()
                        .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))).build();
    }

    Definition mediaDefinition(Key key, Source first) {
        var id = key.id();
        String ownerDigest = Sha256Digests.sha256Hex(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(
                        List.of(id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), key.version())));
        byte[] schema = mediaSchema("label").toByteArray();
        return new Definition(key, first, List.of("label"),
                java.util.Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                now.plusSeconds(600), SnapshotPinOwner.forTrainingDataset(ownerDigest).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, SHA, false, true);
    }

    TrainingDatasetVersion mediaLogical(TrainingDatasetVersion old,
            com.fasterxml.jackson.databind.JsonNode document) {
        String json = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(document);
        var set = SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL);
        for (var source : old.sourceSnapshots().keySet().stream().sorted().toList()) {
            set.addInputs(Rel.newBuilder().setRead(ReadRel.newBuilder().setNamedTable(
                    ReadRel.NamedTable.newBuilder().addAllNames(List.of(source.split("\\."))))
                    .setBaseSchema(mediaSchema(old.sourceSnapshots().size() == 1 ? "label" : "id"))));
        }
        byte[] plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(set.getInputsCount() == 1 ? set.getInputs(0) : Rel.newBuilder().setSet(set).build())
                .addNames("label"))).build().toByteArray();
        return new TrainingDatasetVersion(old.id(), old.version(), old.ownerPrincipal(), old.sourceSnapshots(),
                old.featureVersions(), old.labelColumn(), plan, Sha256Digests.sha256Hex(plan),
                old.splitKind(), old.splitSeed(), old.splitSpecJson(), old.schemaJson(), old.lineageJson(),
                json, Sha256Digests.sha256Hex(json), now);
    }
    static DatasetSourceHold secondary(Definition definition, Source source) {
        return new DatasetSourceHold(source, SHA, "manifest-b", SnapshotPinOwner.forTrainingDataset(
                DatasetSourceHold.ownerDigest(definition.pinOwner(), source.id())).id());
    }

    TrainingDatasetVersion catalog(Key key, Source first, Source second) {
        var original = catalogVersion(key.id(), key.version());
        String json = original.definitionJson().replace("\"lake.raw.source\":\"42\"",
                "\"cat.raw.a\":\"" + first.snapshot() + "\",\"cat.raw.b\":\"" + second.snapshot() + "\"");
        return new TrainingDatasetVersion(key.id(), key.version(), original.ownerPrincipal(),
                Map.of(first.id(), first.snapshot(), second.id(), second.snapshot()), Map.of(), original.labelColumn(),
                original.normalizedPlan(),
                original.normalizedPlanSha256(), original.splitKind(), original.splitSeed(), original.splitSpecJson(),
                original.schemaJson(), "[\"cat.raw.a\",\"cat.raw.b\"]", json,
                Sha256Digests.sha256Hex(json.getBytes(StandardCharsets.UTF_8)), now);
    }

    static TablePermission select(String name) {
        return new TablePermission(new QualifiedTableName("cat", "raw", name), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty())));
    }

    TrainingDatasetVersion catalogVersion(TrainingDatasetId id, long version) {
        return new TrainingDatasetVersion(id, version, "owner", Map.of("lake.raw.source", "42"),
                Map.of(), null, new byte[] {1}, SHA, FeatureSplitKind.ALL, 0,
                "{\"kind\":\"ALL\"}", "{\"label\":\"BIGINT\"}", "[\"lake.raw.source\"]",
                """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT label FROM lake.raw.source",
                 "schema":{"label":"BIGINT"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":%d,"read_strategy":"MATERIALIZED"}
                """.formatted(now.plusSeconds(600).toEpochMilli()), SHA, now);
    }
}
