package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.paimon.PaimonSdkCatalogFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Explicit operator-side first-occupant grant; never supplied to ordinary runtime CREATE CATALOG. */
record PaimonFirstReadProvisioning(PaimonQualificationCatalog input, CatalogDescriptor catalog,
        String schema, String table, String nativeFingerprint, PrivateRequest privateCreateRequest, List<Extra> extra) {
    record PrivateRequest(String createDigest, UUID writer, String writeDigest, org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonSuccessor successor, List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets) { PrivateRequest { datasets=List.copyOf(datasets); } }
    record Extra(String namespace, String table, String fingerprint) {}
    static PaimonFirstReadProvisioning forStatement(PaimonQualificationCatalog input, String createTable) {
        return statement(input, createTable, null);
    }

    static PaimonFirstReadProvisioning forStatements(PaimonQualificationCatalog input, List<String> statements) {
        if (statements.size() == 1) return forStatement(input, statements.get(0));
        if (statements.size() != 2) throw new IllegalArgumentException("Expected exactly two qualified Paimon originals");
        var first = forStatement(input, statements.get(0));
        var second = nativeTable(input, statements.get(1), null);
        if (first.schema.equals(second.namespace()) && first.table.equals(second.table())) {
            throw new IllegalArgumentException("Every first-occupant grant must have its own original address");
        }
        return new PaimonFirstReadProvisioning(input, first.catalog, first.schema, first.table, first.nativeFingerprint, null, List.of(second));
    }

    /** The operator declares a private OSS catalog; no public serving handle is opened. */
    static PaimonFirstReadProvisioning privateOss(PaimonQualificationCatalog input, String createTable,
            String insert, UUID writer, java.util.Map<String, String> properties, List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets) {
        return privateOss(input,createTable,insert,writer,properties,datasets,null,null);
    }

    static PaimonFirstReadProvisioning privateOss(PaimonQualificationCatalog input,String createTable,String insert,
            UUID writer,java.util.Map<String,String> properties,List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets,
            UUID nextWriter,String nextSql) {
        if ((nextWriter==null)!=(nextSql==null)) throw new IllegalArgumentException("Original successor needs both SQL and query");
        var next=nextWriter==null?null:new org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonSuccessor(nextWriter,
                org.pangrova.server.coordinator.http.request.QueryRequestFingerprint.request(
                    new org.pangrova.common.client.query.SubmitQueryRequest(nextSql,properties)));
        var createRequest = new org.pangrova.common.client.query.SubmitQueryRequest(createTable, properties);
        var writeRequest = new org.pangrova.common.client.query.SubmitQueryRequest(insert, properties);
        var request = new PrivateRequest(
                org.pangrova.server.coordinator.http.request.QueryRequestFingerprint.request(createRequest), writer,
                org.pangrova.server.coordinator.http.request.QueryRequestFingerprint.request(writeRequest), next, datasets);
        return statement(input, createTable, request);
    }

    private static PaimonFirstReadProvisioning statement(PaimonQualificationCatalog input, String createTable,
            PrivateRequest privateCreate) {
        var nativeTable = nativeTable(input, createTable, privateCreate);
        var catalog = new CatalogDescriptor(input.name(), CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                input.properties(), "", Set.of(ProcessSecurityAuthority.TENANT), UUID.randomUUID().toString(), 1,
                privateCreate == null ? CatalogDeploymentUse.SERVING : CatalogDeploymentUse.PRIVATE_RETAINED_METADATA, new PaimonConnectorFactory().storageContract());
        return new PaimonFirstReadProvisioning(input, catalog, nativeTable.namespace(), nativeTable.table(), nativeTable.fingerprint(), privateCreate, List.of());
    }

    private static Extra nativeTable(PaimonQualificationCatalog input, String createTable, PrivateRequest privateCreate) {
        var statement = new AntlrSqlParser().parse(createTable);
        if (!(statement instanceof CreateTableStatement create) || create.tableName().parts().size() != 3
                || !create.tableName().parts().get(0).equals(input.name())) {
            throw new IllegalArgumentException("The exact foreground DDL is required for the first-occupant grant");
        }
        var name = new SchemaTableName(create.tableName().parts().get(1), create.tableName().parts().get(2));
        var definition = TableDeclarationCompiler.compile(name, create);
        String root = input.properties().get("warehouse");
        if (!(root.startsWith("s3://") || root.startsWith("oss://")) || privateCreate != null && !root.startsWith("oss://")) {
            throw new IllegalArgumentException("The physical provider differs from the explicitly provisioned Paimon source");
        }
        var fingerprint = new PaimonSdkCatalogFormat().initialSchema(definition, root + "/"
                + name.schema() + "/" + name.table()).fingerprint();
        return new Extra(name.schema(), name.table(), fingerprint);
    }

    /** Transfer callbacks execute after the independent Meta peer has actually entered its provider operation. */
    void install(ObjectLocation config, IndependentStageStorage storage, DataInputStream in, DataOutputStream out,
            Process child) throws Exception {
        FirstCatalogProvisioning.install(catalog, config, storage, in, out, child, descriptor -> {
            for (var text : List.of(catalog.name(), catalog.incarnationId(), schema, table, nativeFingerprint,
                    input.sql(), descriptor)) out.writeUTF(text);
            out.writeByte(extra.size());
            for (var member : extra) {
                out.writeUTF(member.namespace()); out.writeUTF(member.table()); out.writeUTF(member.fingerprint());
            }
            out.writeBoolean(privateCreateRequest != null);
            if (privateCreateRequest != null) {
                out.writeUTF(privateCreateRequest.createDigest()); out.writeUTF(privateCreateRequest.writer().toString());
                out.writeUTF(privateCreateRequest.writeDigest());
                var grants=privateCreateRequest.datasets(); var next=privateCreateRequest.successor();
                out.writeByte(grants.size() | (next!=null?0x80:0));
                if (next!=null) {out.writeUTF(next.query().toString());out.writeUTF(next.rawRequest());}
                for (var ds:grants) {
                    var key = ds.key();
                    out.writeUTF(key.tenant()); out.writeUTF(key.catalog()); out.writeUTF(key.schema());
                    out.writeUTF(key.dataset()); out.writeLong(key.version());
                    out.writeUTF(ds.owner()); out.writeUTF(ds.query().toString()); out.writeUTF(ds.rawRequest()); out.writeLong(ds.snapshot());
                }
            }
        });
    }
}
