package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.IntervalEndpoint;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.NativeReadMembers;
import org.pangrova.protocol.catalog.MaterializationAffectedKeyPredicate;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership;
import org.pangrova.protocol.catalog.MaterializationIntervalFingerprint;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import java.util.ArrayList;
import java.util.LinkedHashSet;

import java.io.IOException;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK Parquet/Avro/metadata closure fixture; no live cloud or Worker qualification claim. */
class IcebergNativeMaterializationIntervalTest {
    private static final Schema SCHEMA=new Schema(Types.NestedField.required(1,"id",Types.LongType.get()),
            Types.NestedField.required(2,"region",Types.StringType.get()));
    private static final Schema IDENTIFIED_SCHEMA=new Schema(List.of(
            Types.NestedField.required(1,"id",Types.LongType.get()),
            Types.NestedField.required(2,"region",Types.StringType.get()),
            Types.NestedField.required(3,"value",Types.StringType.get())),Set.of(1));
    private static final SourceRef SOURCE=new SourceRef("iceberg","lake","sales","orders");
    private static final String TEST_SCOPE="12".repeat(32);

    @Test
    void exactAppendUsesOnlyNewOriginalDataVersionsAndRejectsChangedBeforeVersion()throws Exception{
        try(var catalog=catalog()){
            var table=table(catalog,PartitionSpec.unpartitioned());
            var first=write(table,"first","eu",1,1);table.newFastAppend().appendFile(first).commit();
            var before=endpoint(table);
            var second=write(table,"next","us",2,3);table.newFastAppend().appendFile(second).commit();
            var third=write(table,"third","eu",4);table.newFastAppend().appendFile(third).commit();
            var target=endpoint(table);var uuid=UUID.fromString(table.operations().current().uuid());
            var sdk = java.util.ServiceLoader.load(ManagedIcebergDeclaration.class).findFirst().orElseThrow();
            sdk.requireFirstSnapshot(uuid, table.location(), before, ChangeSetMode.APPEND_ONLY, List.of());
            assertThatThrownBy(() -> sdk.requireFirstSnapshot(uuid, table.location(), target,
                    ChangeSetMode.APPEND_ONLY, List.of())).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("first direct append");
            assertThatThrownBy(() -> sdk.requireFirstSnapshot(uuid, table.location(), before,
                    ChangeSetMode.APPEND_ONLY, List.of("region"))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> sdk.requireFirstSnapshot(uuid, table.location(), before,
                    ChangeSetMode.CDC, List.of())).isInstanceOf(IllegalArgumentException.class);
            var delta=IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.APPEND_ONLY);
            assertThat(delta.beforeFiles()).extracting(MetadataReceipt::uri).containsExactly(first.location());
            assertThat(delta.targetFiles()).extracting(MetadataReceipt::uri).containsExactlyInAnyOrder(first.location(),second.location(),third.location());
            assertThat(delta.added()).extracting(MetadataReceipt::uri).containsExactlyInAnyOrder(second.location(),third.location());
            assertThat(delta.removed()).isEmpty();assertThat(delta.changedPartitions()).isEmpty();
            assertThat(IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.APPEND_ONLY).fingerprint()).isEqualTo(delta.fingerprint());
            var changed=new IntervalEndpoint(before.snapshot(),before.primary(),new NativeReadMembers(){
                @Override public long memberCount(){return before.original().memberCount();}
                @Override public MetadataReceipt member(String uri)throws IOException{
                    var actual=before.original().member(uri);if(!uri.equals(first.location()))return actual;
                    var ref=actual.revision();return new MetadataReceipt(uri,new ExactObjectRevision(ref.provider(),ref.scopeSha256(),ref.objectKey(),"other-original-version",ref.sizeBytes()),actual.sha256());
                }
                @Override public MetadataObject metadata(MetadataReceipt receipt,long bytes)throws IOException{return before.original().metadata(receipt,bytes);}
            @Override public byte[] data(MetadataReceipt receipt,long bytes)throws IOException{return before.original().data(receipt,bytes);}
            });
            assertThatThrownBy(()->IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,changed,target,ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void exactPartitionReplacementRetainsEveryLiveFileOfChangedPartition()throws Exception{
        try(var catalog=catalog()){
            var table=table(catalog,PartitionSpec.builderFor(SCHEMA).identity("region").build());
            var old=write(table,"old","eu",1);var sibling=write(table,"same-partition","eu",2);var untouched=write(table,"untouched","us",7);
            table.newFastAppend().appendFile(old).appendFile(sibling).appendFile(untouched).commit();
            var before=endpoint(table);var newest=write(table,"replacement","eu",3,3);
            table.newOverwrite().deleteFile(old).addFile(newest).commit();
            var target=endpoint(table);var uuid=UUID.fromString(table.operations().current().uuid());
            var delta=IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.PARTITION_REPLACE);
            assertThat(delta.removed()).extracting(MetadataReceipt::uri).containsExactly(old.location());
            assertThat(delta.added()).extracting(MetadataReceipt::uri).containsExactly(newest.location());
            assertThat(delta.changedPartitions()).containsExactly(new PartitionChange(List.of(new PartitionValue("region","'eu'"))));
            assertThat(delta.replacementFiles()).extracting(MetadataReceipt::uri).containsExactlyInAnyOrder(sibling.location(),newest.location());
            assertThatThrownBy(()->IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void originalPartitionDeletionMayRetractAGroupWithoutReplacementAndLaterMoveIntoAnotherGroup() throws Exception {
        try (var catalog = catalog()) {
            var table = table(catalog, PartitionSpec.builderFor(SCHEMA).identity("region").build());
            var removed = write(table, "removed", "eu", 1);
            var remaining = write(table, "remaining", "us", 2);
            table.newFastAppend().appendFile(removed).appendFile(remaining).commit();
            var before = endpoint(table);
            table.newDelete().deleteFile(removed).commit();
            var deleted = endpoint(table);
            var uuid = UUID.fromString(table.operations().current().uuid());
            var delta = IcebergNativeMaterializationInterval.plan(uuid, table.location(), SOURCE, before, deleted,
                    ChangeSetMode.PARTITION_REPLACE);
            assertThat(delta.removed()).extracting(MetadataReceipt::uri).containsExactly(removed.location());
            assertThat(delta.added()).isEmpty();
            assertThat(delta.changedPartitions()).containsExactly(
                    new PartitionChange(List.of(new PartitionValue("region", "'eu'"))));
            assertThat(delta.replacementFiles()).isEmpty();
            assertThat(delta.targetFiles()).extracting(MetadataReceipt::uri).containsExactly(remaining.location());

            var moved = write(table, "new-location", "o'h", 1, 3);
            table.newFastAppend().appendFile(moved).commit();
            var target = endpoint(table);
            var twoCommits = IcebergNativeMaterializationInterval.plan(uuid, table.location(), SOURCE, before, target,
                    ChangeSetMode.PARTITION_REPLACE);
            assertThat(twoCommits.changedPartitions()).containsExactly(
                    new PartitionChange(List.of(new PartitionValue("region", "'eu'"))),
                    new PartitionChange(List.of(new PartitionValue("region", "'o''h'"))));
            assertThat(twoCommits.removed()).extracting(MetadataReceipt::uri).containsExactly(removed.location());
            assertThat(twoCommits.added()).extracting(MetadataReceipt::uri).containsExactly(moved.location());
            assertThat(twoCommits.replacementFiles()).extracting(MetadataReceipt::uri)
                    .containsExactly(moved.location());
            assertThat(twoCommits.targetFiles()).extracting(MetadataReceipt::uri)
                    .containsExactlyInAnyOrder(remaining.location(), moved.location());
        }
    }

    @Test
    void groupedMembershipProvesChangedIdentityGroupsAcrossRetainedEndpoints() throws Exception {
        try (var catalog = catalog()) {
            var table = identifiedTable(catalog);
            var suffix = Long.toString(System.nanoTime());
            var first = writeIdentified(table, "first-" + suffix, 1, "eu", "a");
            var untouched = writeIdentified(table, "untouched-" + suffix, 2, "us", "b");
            table.newFastAppend().appendFile(first).appendFile(untouched).commit();
            var before = endpoint(table);
            var updated = writeIdentified(table, "updated-" + suffix, 1, "ap", "c");
            var added = writeIdentified(table, "added-" + suffix, 3, "ap", "d");
            table.newOverwrite().deleteFile(first).addFile(updated).addFile(added).commit();
            var target = endpoint(table);
            var uuid = UUID.fromString(table.operations().current().uuid());

            var membership = IcebergNativeMaterializationGrouped.plan(uuid, table.location(), SOURCE, before, target,
                    ChangeSetMode.AFFECTED_KEY, List.of("region"));
            assertThat(membership.fields()).singleElement().satisfies(field -> {
                assertThat(field.id()).isEqualTo(2);
                assertThat(field.name()).isEqualTo("region");
                assertThat(field.type()).isEqualTo(org.pangrova.connector.api.enums.AffectedKeyScalarType.STRING);
            });
            assertThat(membership.keys()).extracting(key -> key.values().get(0).canonical())
                    .containsExactly("ap", "eu");
            assertThat(IcebergNativeMaterializationGrouped.plan(uuid, table.location(), SOURCE, before, target,
                    ChangeSetMode.CDC, List.of("region"))).isEqualTo(membership);

            assertThatThrownBy(() -> IcebergNativeMaterializationGrouped.plan(uuid, table.location(), SOURCE,
                    before, target, ChangeSetMode.APPEND_ONLY, List.of("region")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> IcebergNativeMaterializationGrouped.plan(uuid, table.location(), SOURCE,
                    before, target, ChangeSetMode.AFFECTED_KEY, List.of()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> IcebergNativeMaterializationGrouped.plan(uuid, table.location(), SOURCE,
                    before, target, ChangeSetMode.AFFECTED_KEY, List.of("missing")))
                    .isInstanceOf(org.pangrova.connector.api.exception.MaterializationSourceException.class);
            assertThatThrownBy(() -> IcebergNativeMaterializationGrouped.plan(UUID.randomUUID(), table.location(),
                    SOURCE, before, target, ChangeSetMode.AFFECTED_KEY, List.of("region")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void firstGroupedSnapshotRejectsRepeatedIdentifiersAcrossOriginalFiles() throws Exception {
        try (var catalog = catalog()) {
            var table = identifiedTable(catalog);
            var first = writeIdentified(table, "first-id-" + System.nanoTime(), 1, "eu", "a");
            var repeated = writeIdentified(table, "reused-id-" + System.nanoTime(), 1, "ap", "b");
            table.newFastAppend().appendFile(first).appendFile(repeated).commit();
            var original = endpoint(table);
            var uuid = UUID.fromString(table.operations().current().uuid());
            assertThatThrownBy(() -> IcebergNativeMaterializationGrouped.requireFirstSnapshot(
                    uuid, table.location(), original, ChangeSetMode.CDC, List.of("region")))
                    .isInstanceOf(org.pangrova.connector.api.exception.MaterializationSourceException.class)
                    .hasMessageContaining("not unique");
        }
    }

    @Test
    void keyedMembershipDrivesExactDualPredicateContractAndFingerprint() throws Exception {
        try (var catalog = catalog()) {
            var table = identifiedTable(catalog);
            var first = writeIdentified(table, "keyed-first-" + System.nanoTime(), 1, "eu", "a");
            table.newFastAppend().appendFile(first).commit();
            var before = endpoint(table);
            var moved = writeIdentified(table, "keyed-moved-" + System.nanoTime(), 1, "ap", "c");
            var added = writeIdentified(table, "keyed-added-" + System.nanoTime(), 3, "zz", "d");
            table.newOverwrite().deleteFile(first).addFile(moved).addFile(added).commit();
            var target = endpoint(table);
            var uuid = UUID.fromString(table.operations().current().uuid());
            var sdk = java.util.ServiceLoader.load(ManagedIcebergDeclaration.class).findFirst().orElseThrow();
            sdk.requireFirstSnapshot(uuid, table.location(), before, ChangeSetMode.CDC, List.of("region"));
            assertThatThrownBy(() -> sdk.requireFirstSnapshot(uuid, table.location(), target, ChangeSetMode.CDC, List.of("region")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("first direct append");
            var proven = sdk.planMaterializationGroupedMembership(uuid, table.location(), SOURCE, before, target,
                    ChangeSetMode.CDC, List.of("region"));
            assertThat(proven.keys()).extracting(key -> key.values().get(0).canonical())
                    .containsExactly("ap", "eu", "zz");
            var membership = MaterializationGroupedMembership.create(ChangeSetMode.CDC, new UUID(5, 9),
                    before.snapshot(), target.snapshot(), "tenant-a", "lake", "sales", "orders", uuid, proven);
            var schema = NamedStruct.newBuilder().addNames("region").setStruct(Type.Struct.newBuilder()
                    .addTypes(Type.newBuilder().setString(Type.String.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
            var expressions = new PredicateExpressions();
            var targetCondition = expressions.affected(List.of("ap", "eu", "zz"));
            var baseCondition = expressions.call(PredicateExpressions.NOT, targetCondition);
            MaterializationAffectedKeyPredicate.require(ChangeSetMode.CDC, expressions.plan(),
                    baseCondition, targetCondition, schema, membership);
            // A foreign key or a non-complement base copy cannot claim this membership.
            assertThatThrownBy(() -> MaterializationAffectedKeyPredicate.require(ChangeSetMode.CDC, expressions.plan(),
                    expressions.call(PredicateExpressions.NOT, expressions.affected(List.of("ap", "eu"))),
                    expressions.affected(List.of("ap", "eu")), schema, membership))
                    .isInstanceOf(IllegalArgumentException.class);
            var fingerprint = MaterializationIntervalFingerprint.keyed(ChangeSetMode.CDC, uuid, table.location(),
                    before.snapshot(), target.snapshot(), "11".repeat(32), "22".repeat(32),
                    "33".repeat(32), "44".repeat(32), membership.sha256Hex());
            assertThat(fingerprint).matches("[0-9a-f]{64}").isNotEqualTo(membership.sha256Hex());
            assertThat(MaterializationIntervalFingerprint.keyed(ChangeSetMode.AFFECTED_KEY, uuid, table.location(),
                    before.snapshot(), target.snapshot(), "11".repeat(32), "22".repeat(32),
                    "33".repeat(32), "44".repeat(32), membership.sha256Hex())).isNotEqualTo(fingerprint);
        }
    }

    private static final class PredicateExpressions {
        static final int AND = 1, OR = 2, NOT = 3, IS_NULL = 4, IS_NOT_NULL = 5, EQUAL = 6;
        private final java.util.Set<Integer> used = new LinkedHashSet<>();

        Expression affected(List<String> values) {
            var terms = new ArrayList<Expression>();
            for (var value : values) {
                terms.add(call(AND, call(IS_NOT_NULL, field(0)),
                        call(EQUAL, field(0), Expression.newBuilder().setLiteral(
                                Expression.Literal.newBuilder().setString(value)).build())));
            }
            return terms.size() == 1 ? terms.get(0) : call(OR, terms.toArray(Expression[]::new));
        }

        Expression call(int anchor, Expression... args) {
            used.add(anchor);
            var builder = Expression.ScalarFunction.newBuilder().setFunctionReference(anchor).setOutputType(
                    Type.newBuilder().setBool(Type.Boolean.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
            for (var arg : args) builder.addArguments(FunctionArgument.newBuilder().setValue(arg));
            return Expression.newBuilder().setScalarFunction(builder).build();
        }

        Expression field(int ordinal) {
            return Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                    .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                    .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                            Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal)))).build();
        }

        Plan plan() {
            var builder = Plan.newBuilder();
            builder.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1)
                    .setUrn("extension:io.substrait:functions_boolean"));
            builder.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(2)
                    .setUrn("extension:io.substrait:functions_comparison"));
            for (var anchor : used) {
                var name = switch (anchor) {
                    case AND -> "and:";
                    case OR -> "or:";
                    case NOT -> "not:";
                    case IS_NULL -> "is_null:str";
                    case IS_NOT_NULL -> "is_not_null:str";
                    case EQUAL -> "equal:str_str";
                    default -> throw new IllegalArgumentException();
                };
                builder.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(anchor)
                                .setExtensionUrnReference(anchor <= NOT ? 1 : 2).setName(name)));
            }
            return builder.build();
        }
    }

    @Test
    void groupedMembershipRejectsTamperedEndpointData() throws Exception {
        try (var catalog = catalog()) {
            var table = identifiedTable(catalog);
            var first = writeIdentified(table, "tamper-first-" + System.nanoTime(), 1, "eu", "a");
            table.newFastAppend().appendFile(first).commit();
            var before = endpoint(table);
            var second = writeIdentified(table, "tamper-second-" + System.nanoTime(), 1, "ap", "b");
            table.newFastAppend().appendFile(second).commit();
            var target = endpoint(table);
            var uuid = UUID.fromString(table.operations().current().uuid());
            var tampered = new IntervalEndpoint(target.snapshot(), target.primary(), new NativeReadMembers() {
                @Override public long memberCount() { return target.original().memberCount(); }
                @Override public MetadataReceipt member(String uri) throws IOException { return target.original().member(uri); }
                @Override public MetadataObject metadata(MetadataReceipt receipt, long bound) throws IOException {
                    return target.original().metadata(receipt, bound);
                }
                @Override public byte[] data(MetadataReceipt receipt, long bound) throws IOException {
                    var bytes = target.original().data(receipt, bound).clone();
                    if (receipt.uri().contains("/data/")) bytes[0] ^= 1;
                    return bytes;
                }
            });
            assertThatThrownBy(() -> IcebergNativeMaterializationGrouped.plan(uuid, table.location(), SOURCE,
                    before, tampered, ChangeSetMode.AFFECTED_KEY, List.of("region")))
                    .isInstanceOf(org.pangrova.connector.api.exception.MaterializationSourceException.class);
        }
    }

    private static InMemoryCatalog catalog(){
        var catalog=new InMemoryCatalog();catalog.initialize("lake",Map.of("warehouse","s3://bucket/lake-"+java.util.UUID.randomUUID()));catalog.createNamespace(Namespace.of("sales"));return catalog;
    }
    private static BaseTable table(InMemoryCatalog catalog,PartitionSpec spec){
        return (BaseTable)catalog.createTable(TableIdentifier.of("sales","orders"),SCHEMA,spec,Map.of("format-version","2"));
    }
    private static BaseTable identifiedTable(InMemoryCatalog catalog){
        return (BaseTable)catalog.createTable(TableIdentifier.of("sales","orders"),IDENTIFIED_SCHEMA,
                PartitionSpec.unpartitioned(),Map.of("format-version","2"));
    }
    private static DataFile writeIdentified(BaseTable table,String name,long id,String region,String value)throws Exception{
        var row=GenericRecord.create(table.schema());row.setField("id",id);row.setField("region",region);row.setField("value",value);
        var partition=new PartitionKey(table.spec(),table.schema());partition.partition(row);
        var writer=Parquet.writeData(table.io().newOutputFile(table.location()+"/data/"+name+".parquet"))
                .schema(table.schema()).withSpec(table.spec()).withPartition(partition).createWriterFunc(GenericParquetWriter::create).build();
        try(writer){writer.write(row);}
        return writer.toDataFile();
    }
    private static DataFile write(BaseTable table,String name,String region,long...ids)throws Exception{
        var record=GenericRecord.create(table.schema());record.setField("id",ids[0]);record.setField("region",region);
        var partition=new PartitionKey(table.spec(),table.schema());partition.partition(record);
        var writer=Parquet.writeData(table.io().newOutputFile(table.location()+"/data/"+name+".parquet"))
                .schema(table.schema()).withSpec(table.spec()).withPartition(partition).createWriterFunc(GenericParquetWriter::create).build();
        try(writer){for(long id:ids){var row=GenericRecord.create(table.schema());row.setField("id",id);row.setField("region",region);writer.write(row);}}
        return writer.toDataFile();
    }
    private static IntervalEndpoint endpoint(BaseTable table)throws Exception{
        var meta=table.operations().current();var snapshot=meta.currentSnapshot();var members=new LinkedHashMap<String,MetadataObject>();
        var primary=read(table,meta.metadataFileLocation());members.put(primary.receipt().uri(),primary);
        members.put(snapshot.manifestListLocation(),read(table,snapshot.manifestListLocation()));
        for(var manifest:snapshot.allManifests(table.io()))members.put(manifest.path(),read(table,manifest.path()));
        try(var files=table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()){
            for(var file:files){assertThat(file.deletes()).isEmpty();String uri=file.file().location();members.put(uri,read(table,uri));}
        }
        var roster=Map.copyOf(members);
        return new IntervalEndpoint(snapshot.snapshotId(),primary,new NativeReadMembers(){
            @Override public long memberCount(){return roster.size();}
            @Override public MetadataReceipt member(String uri)throws IOException{return require(uri).receipt();}
            @Override public MetadataObject metadata(MetadataReceipt receipt,long bound)throws IOException{
                var body=require(receipt.uri());if(!body.receipt().equals(receipt)||body.receipt().revision().sizeBytes()>bound)throw new IOException("Changed original fixture member");return body;
            }
            @Override public byte[] data(MetadataReceipt receipt,long bound)throws IOException{
                var body=require(receipt.uri());if(!body.receipt().equals(receipt)||bound<=0||body.receipt().revision().sizeBytes()>bound)throw new IOException("Changed original fixture data member");return body.bytes();
            }
            private MetadataObject require(String uri)throws IOException{var found=roster.get(uri);if(found==null)throw new IOException("Missing exact fixture member");return found;}
        });
    }
    private static MetadataObject read(BaseTable table,String uri)throws IOException{
        try(var input=table.io().newInputFile(uri).newStream()){
            byte[] bytes=input.readAllBytes();String sha=Sha256Digests.sha256Hex(bytes);
            var ref=new ExactObjectRevision(StorageType.S3,TEST_SCOPE,URI.create(uri).getRawPath().substring(1),"fixture-"+sha,bytes.length);
            return new MetadataObject(new MetadataReceipt(uri,ref,sha),bytes);
        }
    }
}
