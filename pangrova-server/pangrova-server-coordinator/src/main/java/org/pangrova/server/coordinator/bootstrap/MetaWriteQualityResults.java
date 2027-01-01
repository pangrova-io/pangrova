package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.coordinator.query.task.ManagedWriteQualityGate;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.governance.runtime.quality.ManualQualityMeasurement;
import org.pangrova.metastore.client.QualityResultAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.metastore.client.WriteQualityRules;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;
import org.pangrova.server.coordinator.governance.InsertQualityRuleExecutor;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** One protected original, accessible only by the write gate. No actor receives another owner's SQL. */
record MetaWriteQualityResults(WriteQualityRules.Original original, WriteQualityRules.Roster roster,
        MetaSourceObjects objects, Supplier<CoordinatorMetaCatalogAuthority.Access> current) {

    static byte[] electedRoster(List<byte[]> fragments) {
        if(fragments.isEmpty()||fragments.size()>128)throw new IllegalArgumentException("Missing original elected quality receipts");
        try(var buffer=new java.io.ByteArrayOutputStream();var out=new java.io.DataOutputStream(buffer)) {
            out.writeBytes("PQR1");
            out.writeInt(fragments.size());
            for(var fragment:fragments) {
                if(fragment.length==0 || fragment.length>QualityMeasurementPayload.MAX_BYTES-buffer.size()-4)
                    throw new IllegalArgumentException("Original rejected elected roster exceeds bound");
                out.writeInt(fragment.length);out.write(fragment);
            }
            return buffer.toByteArray();
        } catch(IOException impossible){throw new java.io.UncheckedIOException(impossible);}
    }

    private record Row(byte[] committed, boolean includesAppend, WriteQualityRules.Measurement counts) {}

    private record Body(String format, String execution, String statementSha256, String commitFingerprint,
            String sourceSha256, long ruleRevision, List<Row> measurements, byte[] rejectedWorkerReceipt) {}

    WriteQualityRules.Proof evaluate(Issuer issuer, org.pangrova.query.api.session.StatementAuthorityBinding session, Supplier<List<TypedRow>> input,
            CoordinatorQualityQueryRunner.Manual runner, byte[] workerReceipt, boolean requireMeasuredAppend,
            java.util.function.Consumer<WriteQualityRules.Proof> rejected) throws IOException {
        var execution = original.owner().anchor().executionId();
        var rules = roster.rules().stream().map(this::rule).sorted(Comparator.comparingLong(DataQualityRule::ruleId))
                .toList();
        var rows = new ArrayList<Row>(rules.size());
        String source = null;
        long committedTotal = -1;
        boolean blocked = false;
        int remaining = QualityMeasurementPayload.MAX_BYTES;
        for (var rule : rules) {
            var read = runner.forWrite(original.owner().anchor(), session,
                    session instanceof MetaRetainedFileAdmission file ? file.foregroundProof()
                            : ((SqlSessionAdmission) session).foregroundProof().orElseThrow(), rule,
                    roster.revision(), request -> current.get(), original.commitFingerprint());
            var committed = ManualQualityMeasurement.execute(execution, rule.executionIdentity(), roster.revision(),
                    List.of(rule), selected -> read);
            var bytes = committed.bytes();
            if (bytes.length > remaining) throw new IOException("Write quality measurements exceed byte budget");
            remaining -= bytes.length;
            var verified = QualityMeasurementPayload.verify(bytes, execution, rule.executionIdentity(),
                    roster.revision(), List.of(rule));
            var result = verified.results().get(0);
            if (source != null && (!source.equals(verified.sourceSha256()) || committedTotal != result.totalRows())) {
                throw new SecurityException("Write quality inputs changed across the table roster");
            }
            source = verified.sourceSha256();
            committedTotal = result.totalRows();
            var measured = new InsertQualityRuleExecutor(ignored -> result, input, execution).execute(rule);
            if(requireMeasuredAppend && rule.severity()==Severity.ERROR && result.passed()
                    && (measured.measurement()==null || !measured.measurement().includesAppend())) {
                // A passing committed snapshot alone cannot authorize new unmeasured native rows.
                throw new SecurityException("Original native INSERT candidate quality was not measured");
            }
            if (result.passed() && measured.failedRows() > 0) {
                if (!measured.measurement().includesAppend() || measured.totalRows() <= result.totalRows()
                        || measured.failedRows() > measured.totalRows() - result.totalRows()) {
                    throw new SecurityException("Write quality failures do not belong to the measured append");
                }
                var sourceKind = result.measurement().sources().values().iterator().next().connectorId();
                if ("lance".equalsIgnoreCase(sourceKind) || "paimon".equalsIgnoreCase(sourceKind)) {
                    read.confirmCleanBase();
                }
            }
            blocked |= rule.severity() == Severity.ERROR && !measured.passed();
            rows.add(new Row(bytes, measured.measurement().includesAppend(),
                    new WriteQualityRules.Measurement(measured.totalRows(), measured.failedRows())));
        }
        var body = new Body("write-quality-v2", execution, original.statementSha256(), original.commitFingerprint(),
                source, roster.revision(), List.copyOf(rows), blocked ? workerReceipt : null);
        var proof = publish(issuer, rules.stream().map(DataQualityRule::ruleId).toList(), body);
        if (blocked) {
            rejected.accept(proof);
            throw new ManagedWriteQualityGate.Rejected();
        }
        return proof;
    }

    private DataQualityRule rule(WriteQualityRules.Assignment assignment) {
        var table = original.scope();
        var scope = new Scope(table.tenant(), assignment.principal(), table.authorizationRevision(),
                table.catalog(), table.catalogIncarnation(), table.schema(), table.table(), table.tableUuid());
        return MetaQualityRules.row(scope, assignment.rule());
    }

    private WriteQualityRules.Proof publish(Issuer issuer, List<Long> ids, Body body) throws IOException {
        byte[] bytes = CanonicalJsonMapper.writeValueAsStringUnchecked(body).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > QualityMeasurementPayload.MAX_BYTES) {
            throw new IOException("Write quality original exceeds byte budget");
        }
        String content = Sha256Digests.sha256Hex(bytes);
        String event = QualityResultAuthorityClient.eventSha256(original.scope().tenant(),
                body.execution(), roster.revision(), ids);
        var path = "governance/quality/" + event + "/" + content + ".bin";
        var prepared = objects.prepare(path, bytes, content, QualityMeasurementPayload.MAX_BYTES);
        var access = current.get();
        var runtime = access.runtime();
        var workflow = access.workflow();
        var deadline = access.deadline();
        var provider = runtime.qualityResultProvider().orElseThrow();
        var actor = provider.requireProviderActor(provider.currentProviderActor(deadline, workflow), workflow);
        var evidence = new WriteQualityRules.Evidence(original, body.measurements().stream().map(Row::counts).toList());
        var intent = new QualityResultAuthorityClient.Intent(original.owner(), original.acceptanceSha256(),
                original.scope(), roster.revision(), ids, prepared.target(), content, body.sourceSha256(), actor,
                Optional.of(issuer), Optional.of(evidence));
        access.requireLive();
        MetaSourceObjects.committed(runtime.qualityResultIssuer().mutateOrResolve(intent,
                new SourceObjectTransfer.Reserve(), deadline, workflow));
        var receipt = objects.transfer(prepared, intent, provider, runtime.qualityResultAuthority(),
                deadline, workflow, access::requireLive);
        return new WriteQualityRules.Proof(event, receipt.getAppliedRevision(), content, body.sourceSha256());
    }
}
