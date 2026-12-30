package org.pangrova.metastore.client;

import org.pangrova.metastore.api.MetaRoute;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Original process test observer of a committed R-tree. It cannot create a declaration, slot or object. */
record LiveRemoteRTree(MetaClient client, MetaRoute source) {
    void observe(DataInputStream request, DataOutputStream reply) throws IOException {
        observe(request, reply, Purpose.R_TREE);
    }
    /** Independently signed positive current generation: original F41 Bloom on user_id only. */
    void observeCommitDrivenBloom(DataInputStream request,DataOutputStream reply)throws IOException {
        observe(request,reply,Purpose.COMMIT_BLOOM);
    }
    /** The original OSS hash case has its own stable strategy, single column and exact immutable objects. */
    void observeOssHash(DataInputStream request, DataOutputStream reply) throws IOException {
        observe(request, reply, Purpose.OSS_HASH);
    }
    private enum Purpose {
        R_TREE(9,List.of("x", "y")), COMMIT_BLOOM(3,List.of("user_id")), OSS_HASH(7,List.of("id"));
        final int kind;
        final List<String> columns;
        Purpose(int kind,List<String> columns) { this.kind=kind; this.columns=columns; }
    }
    private void observe(DataInputStream request, DataOutputStream reply, Purpose selectedPurpose) throws IOException {
        boolean commitDriven = selectedPurpose == Purpose.COMMIT_BLOOM;
        boolean hash = selectedPurpose == Purpose.OSS_HASH;
        String principal = request.readUTF(),
                tenant = request.readUTF(),
                catalog = request.readUTF(),
                schema = request.readUTF(),
                table = request.readUTF();
        String index = request.readUTF(), incarnation = request.readUTF();
        UUID uuid = UUID.fromString(request.readUTF());
        String headSha = request.readUTF();
        long catalogRevision = request.readLong(),
                headRevision = request.readLong(),
                snapshot = request.readLong();
        var limit = Duration.ofSeconds(5);
        var end = MetaCallDeadline.absoluteAfter(limit);
        var workflow = MetaCallDeadline.start(end, limit);
        var target =
                new SourceCatalogAclView.Check(
                        SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
        var acl =
                client.sourceCatalogAuthority(source)
                        .readCatalogAcl(
                                tenant,
                                principal,
                                Optional.of(target),
                                OptionalLong.empty(),
                                end,
                                workflow);
        if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                || !current.observation().authorized())
            throw new IOException("Unconfirmed index ACL");
        if(commitDriven && !current.observation().canAlterAllTables(catalog,schema)
                || hash && !current.observation().canAlterTable(catalog,schema,table))
            throw new IOException("Original index observer lacks its table management authorization");
        var deployment = current.observation().findCatalog(catalog).orElseThrow();
        if (!deployment.incarnation().equals(incarnation)
                || deployment.revision() != catalogRevision)
            throw new IOException("Changed index deployment");
        var scope =
                new IndexAuthorityClient.Scope(
                        tenant,
                        principal,
                        current.observation().authorizationRevision(),
                        catalog,
                        incarnation,
                        catalogRevision,
                        schema,
                        table);
        var api = client.indexAuthority(source);
        if (!(api.read(scope, end, workflow) instanceof IndexAuthorityClient.Directory directory)
                || !directory.tableUuid().equals(uuid))
            throw new IOException("Not the original table directory");
        var matches =
                directory.rows().stream().filter(r -> r.definition().name().equals(index)).toList();
        if (matches.isEmpty() || matches.size() == 1 && matches.get(0).activeRevision().isEmpty()) {
            current.requireLive();
            if (!Instant.now().isBefore(directory.expires())) throw new IOException("Expired index directory");
            reply.writeBoolean(false);
            return;
        }
        if (matches.size() != 1) throw new IOException("Ambiguous index declaration");
        var row = matches.get(0);
        var purpose = row.definition();
        if(commitDriven && purpose.type()==3 && purpose.columns().equals(List.of("user_id"))
                && purpose.snapshot().headRevision()<headRevision){reply.writeBoolean(false);return;}
        if (purpose.type() != selectedPurpose.kind
                || !purpose.columns().equals(selectedPurpose.columns)
                || purpose.snapshot().headRevision() != headRevision
                || purpose.snapshot().snapshotId() != snapshot
                || !purpose.snapshot().headSha256().equals(headSha))
            throw new IOException("Wrong R-tree input");
        var id = new IndexAuthorityClient.Generation(row.id(), row.generation());
        if (!(api.read(scope, Optional.of(id), end, workflow)
                        instanceof IndexAuthorityClient.Directory detail)
                || !detail.tableUuid().equals(uuid)
                || detail.revision() != directory.revision()
                || !detail.rows().contains(row))
            throw new IOException("Changed original index selection");
        var published =
                detail.publication()
                        .filter(IndexPublication::active)
                        .orElseThrow(() -> new IOException("Missing exact active original"));
        var body = published.content();
        if (published.revision() != row.activeRevision().orElseThrow()
                || !body.id().equals(id.index())
                || body.generation() != id.generation()
                || body.kind() != purpose.type()
                || !purpose.snapshot().equals(body.snapshot())
                || !Instant.now().isBefore(detail.expires()))
            throw new IOException("Changed original publication");
        if (hash && (!body.snapshot().headSha256().equals(headSha)
                || body.files().stream().anyMatch(f -> !f.snapshot().equals(Long.toString(snapshot))
                        || f.original().filter(o -> o.provider() == org.pangrova.common.enums.StorageType.OSS
                                && o.matchesLocation(f.artifact(), f.size())).isEmpty())))
            throw new IOException("OSS HASH mapping is not bound to the selected snapshot and object versions");
        current.requireLive();
        reply.writeBoolean(true);
        if (hash) {
            reply.writeUTF(body.manifest());
            reply.writeUTF(body.snapshot().headSha256());
        }
        reply.writeUTF(body.id().toString());
        reply.writeInt(body.generation());
        reply.writeLong(published.revision());
        reply.writeInt(body.files().size());
        for (var mapping : body.files()) {
            var original =
                    mapping.original()
                            .orElseThrow(
                                    () -> new IOException("Remote R-tree has no original object"));
            reply.writeUTF(mapping.data());
            reply.writeUTF(mapping.artifact());
            reply.writeLong(mapping.rows());
            reply.writeUTF(original.provider().name());
            reply.writeUTF(original.scopeSha256());
            reply.writeUTF(original.objectKey());
            reply.writeUTF(original.versionId());
            reply.writeLong(original.sizeBytes());
            reply.writeUTF(mapping.checksum());
        }
    }
}
