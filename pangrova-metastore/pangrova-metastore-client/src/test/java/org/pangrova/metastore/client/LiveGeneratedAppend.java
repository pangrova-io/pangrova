package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.OptionalLong;

/** Read-only qualification of a specific foreground INSERT, using the real current maintenance holder. */
record LiveGeneratedAppend(MetaRoute registry, MetaRoute source, MetaRoute execution,
        Map<String, MetaClientConfig> enrolled, Map<String, CoordinatorProcessIdentity> identities) {
    void observe(DataInputStream in, DataOutputStream out) throws IOException {
        String coordinator = in.readUTF(), principal = in.readUTF(), tenant = in.readUTF(), query = in.readUTF(),
                catalog = in.readUTF(), schema = in.readUTF(), table = in.readUTF(), target = in.readUTF();
        // Never expose a partial response or terminate other independent qualification on a denied or pending selection.
        var frame = new ByteArrayOutputStream();
        try (var body = new DataOutputStream(frame)) {
            var duration = Duration.ofSeconds(20);
            var end = MetaCallDeadline.absoluteAfter(duration);
            var budget = MetaCallDeadline.start(end, duration);
            var observer = identities.get(coordinator);
            if (observer == null) throw invalid();
            org.pangrova.protocol.meta.v1.LeadershipTerm term;
            try (var client = new MetaClient(enrolled.get(coordinator))) {
                var membership = client.coordinatorMembershipClient(registry, observer).readEnrollment(end, budget);
                if (!membership.hasEnrollment() || !membership.getEnrollment().hasMemberFence()) throw invalid();
                var owners = client.executionOwner(execution, membership.getEnrollment().getMemberFence(), 256);
                var actual = owners.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, end);
                if (!actual.hasObservation() || !actual.getObservation().hasTerm()) throw invalid();
                term = actual.getObservation().getTerm();
            }
            var holder = term.getHolder().getIdentity();
            if (term.getReleased() || !holder.equals(identities.get(holder.getCoordinatorId()))) throw invalid();
            try (var client = new MetaClient(enrolled.get(holder.getCoordinatorId()))) {
                var member = client.sourceCatalogAuthority(source).readTenantMembership(principal, OptionalLong.empty(), end, budget);
                if (!(member instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)
                        || !active.tenant().equals(tenant)) throw invalid();
                var reader = client.generatedPublication(source).work();
                var scope = new GeneratedWorkReader.Scope(term.getHolder(), term.getEpoch(), tenant);
                var work = reader.original(scope, query, end, budget);
                var head = work.source();
                if (!principal.equals(work.principal()) || !catalog.equals(head.catalog()) || !schema.equals(head.schema())
                        || !table.equals(head.table()) || work.revision() != active.authorizationRevision()) throw invalid();
                var published = work.publication().orElseThrow(LiveGeneratedAppend::invalid);
                if (published.state() != GeneratedWorkReader.State.PUBLISHED) throw invalid();
                var original = published.original().orElseThrow(LiveGeneratedAppend::invalid);
                var jobs = client.generationJobs(source);
                var build = jobs.generatedTarget(work, target, end, budget).orElseThrow(LiveGeneratedAppend::invalid);
                var job = build.original();
                var pin = build.generatedHold().orElseThrow(LiveGeneratedAppend::invalid);
                if (!job.principal().equals(principal) || !"BUILD".equals(job.executionKind())
                        || !"GENERATED_COLUMN_VALUES".equals(job.artifactType())
                        || !pin.query().equals(query) || !pin.target().equals(target) || !pin.proposal().equals(work.proposal())
                        || !pin.table().equals(head.uuid()) || pin.snapshot() != head.snapshot()
                        || !pin.metadata().equals(head.metadataSha256()) || pin.phase() == GeneratedSourceHold.Phase.INTENDED) throw invalid();
                var result = build.publication().orElseThrow(LiveGeneratedAppend::invalid);
                var pages = build.initial();
                if (pages.isEmpty() || pages.size() != job.pages().size() || pages.size() > 4096) throw invalid();
                body.writeUTF(work.query());
                body.writeUTF(work.proposal());
                body.writeUTF(work.fingerprint());
                body.writeUTF(work.declaration());
                body.writeUTF(head.uuid().toString());
                body.writeLong(head.head());
                body.writeLong(head.snapshot());
                body.writeUTF(head.metadataSha256());
                body.writeUTF(published.manifest().build());
                body.writeUTF(published.manifest().digest());
                body.writeUTF(original.provider().name());
                body.writeUTF(original.scopeSha256());
                body.writeUTF(original.objectKey());
                body.writeUTF(original.versionId());
                body.writeLong(original.sizeBytes());
                body.writeUTF(job.job());
                body.writeUTF(Sha256Digests.sha256Hex(job.canonical()));
                body.writeUTF(result.manifest());
                body.writeUTF(result.reports());
                body.writeUTF(job.generation());
                body.writeUTF(job.artifact());
                var dispatch = CanonicalJsonMapper.readTree(job.dispatch().toStringUtf8());
                var graph = dispatch.required("graph").binaryValue();
                if (!Sha256Digests.sha256Hex(graph).equals(dispatch.required("graphSha256").textValue())) throw invalid();
                var models = CanonicalJsonMapper.readTree(new String(graph, java.nio.charset.StandardCharsets.UTF_8))
                        .required("modelSnapshots");
                if (!models.isArray() || models.isEmpty() || models.size() > 256) throw invalid();
                body.writeInt(models.size());
                var names = new java.util.HashSet<String>();
                for (var model : models) {
                    var name = model.required("logicalName").textValue();
                    var signature = model.required("signature").textValue();
                    if (name.isBlank() || !names.add(name) || !Sha256Digests.isSha256Hex(signature)) throw invalid();
                    var incarnation = model.required("incarnation").textValue();
                    var version = model.required("configurationVersion");
                    var deployment = model.required("deploymentVersion").textValue();
                    if (!version.isIntegralNumber() || !version.canConvertToInt() || version.intValue() < 0
                            || deployment == null || deployment.isBlank() || incarnation == null) throw invalid();
                    var authorized = client.embeddingAuthority(source).read(tenant, principal,
                            java.util.Optional.of(name), false, end, budget).orElseThrow(LiveGeneratedAppend::invalid);
                    if (authorized.size() != 1) throw invalid();
                    var current = authorized.get(0);
                    if (!current.getTenant().equals(tenant) || !current.getName().equals(name)
                            || current.getIncarnation().size() != 16 || current.getDeploymentSignature().size() != 32) {
                        throw invalid();
                    }
                    var id = current.getIncarnation().asReadOnlyByteBuffer();
                    String selectedId = new java.util.UUID(id.getLong(), id.getLong()).toString();
                    String selectedSignature = java.util.HexFormat.of().formatHex(current.getDeploymentSignature().toByteArray());
                    if (!incarnation.equals(selectedId) || version.intValue() != current.getVersion()
                            || !deployment.equals(current.getDeploymentVersion()) || !signature.equals(selectedSignature)) {
                        throw invalid();
                    }
                    // Emit only public deployment identity, never provider endpoints or credential references.
                    body.writeUTF(name);
                    body.writeUTF(incarnation);
                    body.writeInt(version.intValue());
                    body.writeUTF(deployment);
                    body.writeUTF(signature);
                    body.writeUTF(current.getName());
                    body.writeUTF(selectedId);
                    body.writeInt(current.getVersion());
                    body.writeUTF(current.getDeploymentVersion());
                    body.writeUTF(selectedSignature);
                }
                var document = CanonicalJsonMapper.readTree(job.document().toStringUtf8());
                body.writeUTF(document.required("stagingUri").textValue());
                body.writeUTF(document.required("sourceId").textValue());
                body.writeInt(document.required("formatMajor").intValue());
                body.writeInt(pages.size());
                for (int i = 0; i < pages.size(); i++) {
                    var receipt = jobs.completion(build, i, end, budget).orElseThrow(LiveGeneratedAppend::invalid);
                    var page = pages.get(i);
                    if ((long) frame.size() + receipt.report().size() + receipt.attempt().size() + 65536 > 16L << 20) throw invalid();
                    body.writeUTF(page.id());
                    body.writeInt(page.stage());
                    body.writeInt(page.partition());
                    write(body, receipt.attempt());
                    write(body, receipt.report());
                }
                active.requireLive();
                if (!work.equals(reader.original(scope, query, end, budget))) throw invalid();
                budget.requireLive();
            }
        } catch (IOException | RuntimeException unavailable) {
            out.writeBoolean(false);
            return;
        }
        out.writeBoolean(true);
        frame.writeTo(out);
    }

    private static void write(DataOutputStream out, ByteString value) throws IOException {
        out.writeInt(value.size());
        value.writeTo(out);
    }

    private static IOException invalid() {
        return new IOException("No authorized original generated publication");
    }
}
