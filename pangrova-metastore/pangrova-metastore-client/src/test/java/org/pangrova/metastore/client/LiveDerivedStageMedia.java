package org.pangrova.metastore.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.api.MetaRoute;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.OptionalLong;

/** Independent original admission/recipe projection. No raw business records leave the enrolled process. */
record LiveDerivedStageMedia(MetaClient client, MetaRoute source, MetaRoute execution) {
    @FunctionalInterface
    interface Reply { void send(DataOutputStream out) throws IOException; }

    void observe(DataInputStream in, DataOutputStream out) throws IOException {
        int kind = in.readUnsignedByte();
        String tenant = in.readUTF(), principal = in.readUTF();
        String read = kind == 1 ? in.readUTF() : "";
        if (kind != 1 && kind != 2) throw new IOException("Invalid derived media selection");
        var key = kind == 2 ? new TrainingDatasetClient.Key(tenant, in.readUTF(), in.readUTF(), in.readUTF(),
                in.readLong()) : null;
        String manifest = kind == 2 ? in.readUTF() : "", root = kind == 2 ? in.readUTF() : "";
        Reply result;
        try {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var auth = client.sourceCatalogAuthority(source);
            var selected = auth.readTenantMembership(principal, OptionalLong.empty(), end, budget);
            if (!(selected instanceof SourceCatalogAuthorityClient.ActiveTenantMembership member)
                    || !tenant.equals(member.tenant())) throw new IllegalStateException("Dataset membership denied");
            var authority = client.sourcePublicationAuthority(source).trainingDatasets();
            var found = kind == 1 ? authority.findRead(read, end, budget) : authority.find(key, end, budget);
            if (found.isEmpty()) {
                member.requireLive();
                out.writeByte(0);
                return;
            }
            var observed = found.orElseThrow();
            var row = observed.row();
            require(row.key().tenant().equals(tenant) && row.principal().equals(principal)
                    && observed.authorizationRevision() == member.authorizationRevision() && !row.holds().isEmpty()
                    && row.holds().size() <= 64);
            for (var hold : row.holds()) {
                var path = hold.source().split("[.]", -1);
                require(path.length == 3);
                var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, path[0], path[1], path[2]);
                var acl = auth.readCatalogAcl(tenant, principal, Optional.of(check),
                        OptionalLong.of(observed.authorizationRevision()), end, budget);
                if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                        || !current.observation().authorized() || current.observation().findCatalog(path[0]).isEmpty()) {
                    throw new IllegalStateException("Dataset source selection denied");
                }
                current.requireLive();
            }
            var primary = authority.find(row.key(), end, budget).orElseThrow();
            require(primary.revision() == observed.revision() && primary.row().equals(row)
                    && primary.authorizationRevision() == member.authorizationRevision());
            result = kind == 1 ? lease(observed, primary, read, principal, end)
                    : recipe(primary, manifest, root);
            var checked = kind == 1 ? authority.findRead(read, end, budget) : authority.find(row.key(), end, budget);
            require(checked.filter(observed::equals).isPresent());
            member.requireLive();
            budget.requireLive();
        } catch (RuntimeException | IOException unavailable) {
            out.writeByte(2);
            return;
        }
        out.writeByte(1);
        result.send(out);
    }

    private Reply lease(TrainingDatasetClient.Observed o, TrainingDatasetClient.Observed primary, String read,
            String principal, Instant end) throws IOException {
        var row = o.row();
        var l = row.control().reads().stream().filter(value -> value.id().equals(read)
                && value.principal().equals(principal)).findFirst().orElseThrow();
        var request = CanonicalJsonMapper.readTree(l.request().toStringUtf8());
        var ledger = CanonicalJsonMapper.readTree(row.control().records().toStringUtf8());
        var original = request.required("derived");
        var witness = ledger.required("derived");
        var key = request.required("key");
        var id = key.required("id");
        var owner = client.readCurrentExecutionAnchor(execution, read, end, OptionalLong.empty());
        require(key.required("version").longValue() == row.key().version()
                && text(id, "tenantId").equals(row.key().tenant()) && text(id, "catalogName").equals(row.key().catalog())
                && text(id, "schemaName").equals(row.key().schema()) && text(id, "datasetName").equals(row.key().dataset())
                && text(request, "readId").equals(read) && text(request, "principal").equals(principal)
                && text(request, "ownerId").equals(l.owner()) && text(request, "ownerIncarnation").equals(l.incarnation())
                && request.required("fence").longValue() == l.fence() && l.fence() > 0
                && text(request, "strategy").equals("SNAPSHOT") && text(request, "state").equals("PREPARING")
                && text(request, "manifest").equals(text(ledger.required("snapshot"), "manifestSha256")));
        String subject = hash(original, "subjectSha256");
        long r = positive(original, "revision"), g = positive(original, "generation");
        long wr = positive(witness, "revision"), wg = positive(witness, "generation");
        require(subject.equals(hash(witness, "subjectSha256")) && r == wr && g == wg
                && witness.required("inputPages").intValue() == witness.required("inputChecked").intValue()
                && witness.required("predecessorPages").intValue() == witness.required("predecessorChecked").intValue());
        if (l.status() == 1) require(o.readAuthorized() && primary.lineageAvailable() && !o.retired()
                && wr == o.authorizationRevision() && owner.filter(a -> a.ownerId().equals(l.owner())
                        && a.ownerIncarnation().equals(l.incarnation()) && a.fencingToken() == l.fence()).isPresent());
        if (l.status() == 3) require(!o.readAuthorized() && o.retired() && owner.isEmpty());
        return out -> {
            out.writeByte(l.status()); out.writeUTF(subject);
            out.writeLong(r); out.writeLong(g); out.writeLong(l.fence()); out.writeLong(wr); out.writeLong(wg);
            out.writeBoolean(owner.isPresent());
        };
    }

    private static Reply recipe(TrainingDatasetClient.Observed observed, String manifest, String root) throws IOException {
        var row = observed.row();
        require(row.control().stage() == 1 && observed.lineageAvailable());
        var release = row.control().publication().orElseThrow();
        var sha = Sha256Digests.sha256();
        sha.update("pangrova.dataset.media.release.v1\0".getBytes(StandardCharsets.US_ASCII));
        Sha256Digests.requireSha256(manifest, "Dataset manifest");
        Sha256Digests.requireSha256(root, "Dataset media root");
        sha.update(HexFormat.of().parseHex(manifest));
        require(release.release().equals(ByteString.copyFrom(sha.digest(HexFormat.of().parseHex(root)))) && !release.inputs().isEmpty());
        var ledger = CanonicalJsonMapper.readTree(row.control().records().toStringUtf8());
        var document = CanonicalJsonMapper.readTree(row.document().toStringUtf8()).required("logical");
        String raw = text(document, "definitionJson"), definition = hash(document, "definitionSha256");
        require(Sha256Digests.sha256Hex(raw).equals(definition) && hash(ledger.required("media"), "definitionSha256")
                .equals(definition) && hash(ledger.required("snapshot"), "manifestSha256").equals(manifest));
        var recipe = CanonicalJsonMapper.readTree(raw).required("external_media_derivation");
        String parameter = hash(recipe, "parametersSha256"), model = hash(recipe, "modelSha256");
        String generation = text(recipe.required("nativeGeneratedValue"), "generation");
        require(generation.length() <= 512);
        String digest = Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(sorted(recipe)));
        return out -> { out.writeUTF(parameter); out.writeUTF(model); out.writeUTF(digest); out.writeUTF(generation); };
    }

    private static JsonNode sorted(JsonNode value) {
        if (value.isObject()) {
            var names = new java.util.TreeSet<String>();
            value.fieldNames().forEachRemaining(names::add);
            var obj = CanonicalJsonMapper.createObjectNode();
            names.forEach(k -> obj.set(k, sorted(value.get(k))));
            return obj;
        }
        if (value.isArray()) {
            var array = CanonicalJsonMapper.createArrayNode();
            value.forEach(v -> array.add(sorted(v)));
            return array;
        }
        return value;
    }

    private static String text(JsonNode value, String field) {
        String result = value.required(field).textValue();
        require(result != null && !result.isBlank());
        return result;
    }

    private static long positive(JsonNode value, String field) {
        var n = value.required(field);
        require(n.isIntegralNumber() && n.canConvertToLong() && n.longValue() > 0);
        return n.longValue();
    }

    private static String hash(JsonNode value, String field) {
        String result = text(value, field);
        Sha256Digests.requireSha256(result, field);
        return result;
    }

    private static void require(boolean valid) {
        if (!valid) throw new IllegalStateException("Original derived Stage evidence unavailable");
    }
}
