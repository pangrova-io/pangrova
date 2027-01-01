package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.metastore.client.MaterializationIntervalNativeEvidence;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership;
import org.pangrova.protocol.catalog.MaterializationIntervalFingerprint;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Endpoint;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.KeyedFilter;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Roles;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Selected;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerKeyedMaterializationIntervalTest {
    private static final UUID SOURCE=new UUID(3,4);
    private static final UUID BASE_GENERATION=new UUID(5,9);
    private static final String HEADS_BEFORE="60".repeat(32),MEMBERSHIP_BEFORE="61".repeat(32);
    private static final String HEADS_TARGET="62".repeat(32),MEMBERSHIP_TARGET="63".repeat(32);
    private static final int AND=1,OR=2,NOT=3,IS_NULL=4,IS_NOT_NULL=5,EQUAL=6;

    @Test void keyedWorkerRolesNeedExactMembershipComplementAndEndpointFingerprint(){
        var membership=membership("eu");
        var plan=expressions(membership);
        var signed=selected(membership,plan);
        var evidence=evidence();
        var roles=plan.roles();
        assertThatCode(()->WorkerMaterializationReadVerifier.requireKeyedIntervalContract(
                signed,roles,evidence,membership)).doesNotThrowAnyException();
        // A foreign or relabelled membership cannot reuse this task.
        var foreign=membership("us");
        assertThatThrownBy(()->WorkerMaterializationReadVerifier.requireKeyedIntervalContract(
                selected(membership,plan),roles,evidence,foreign))
                .isInstanceOf(SecurityException.class);
        // A changed SDK commitment is refused even with matching predicates.
        var wrongCommitment=new Selected(signed.authorizationRevision(),signed.catalogRevision(),
                signed.preparation(),signed.heldRevision(),signed.publicationRevision(),signed.retainedRoster(),
                ByteString.copyFromUtf8("different-interval"),signed.mode(),signed.baseGeneration(),
                signed.beforeSnapshot(),signed.base(),signed.target(),signed.catalog(),signed.incarnation(),
                signed.outputTable(),signed.reservation(),signed.output(),signed.authorization(),signed.grouped());
        assertThatThrownBy(()->WorkerMaterializationReadVerifier.requireKeyedIntervalContract(
                wrongCommitment,roles,evidence,membership))
                .isInstanceOf(SecurityException.class);
        // A two-read plan without the filtered derived target relation is refused.
        var plainRoles=new Roles(roles.base(),roles.target(),java.util.Optional.empty(),java.util.Optional.empty());
        assertThatThrownBy(()->WorkerMaterializationReadVerifier.requireKeyedIntervalContract(
                selected(membership,plan),plainRoles,evidence,membership))
                .isInstanceOf(SecurityException.class);
    }

    @Test void keyedWorkerDeclarationsBindBaseOutputAndTargetSourceSchemasSeparately(){
        var membership=membership("eu");
        var plan=expressions(membership);
        var baseSchema=NamedStruct.newBuilder().addNames("region").addNames("total").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var targetSchema=NamedStruct.newBuilder().addNames("id").addNames("region").addNames("amount")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                        .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var filter=plan.roles().keyedFilter().orElseThrow();
        var roles=new Roles(java.util.List.of(),java.util.List.of(),java.util.Optional.empty(),
                java.util.Optional.of(new KeyedFilter(filter.plan(),baseSchema,targetSchema,
                        filter.baseCondition(),filter.targetCondition())));
        var base=metadata("__pangrova_materializations","base",List.of("region","total"),
                List.of(column("region",org.pangrova.types.enums.PangrovaType.VARCHAR),
                        column("total",org.pangrova.types.enums.PangrovaType.BIGINT)));
        var target=metadata("raw","items",List.of("id","region","amount"),
                List.of(column("id",org.pangrova.types.enums.PangrovaType.BIGINT),
                        column("region",org.pangrova.types.enums.PangrovaType.VARCHAR),
                        column("amount",org.pangrova.types.enums.PangrovaType.BIGINT)));
        assertThatCode(()->MaterializationIntervalTaskContract.requireKeyedDeclarations(roles,base,target))
                .doesNotThrowAnyException();
        // The earlier failure mode: target source columns claimed to be the output schema.
        assertThatThrownBy(()->MaterializationIntervalTaskContract.requireKeyedDeclarations(roles,base,base))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.requireKeyedDeclarations(roles,target,target))
                .isInstanceOf(IllegalArgumentException.class);
        var changedType=metadata("raw","items",List.of("id","region","amount"),
                List.of(column("id",org.pangrova.types.enums.PangrovaType.BIGINT),
                        column("region",org.pangrova.types.enums.PangrovaType.BIGINT),
                        column("amount",org.pangrova.types.enums.PangrovaType.BIGINT)));
        assertThatThrownBy(()->MaterializationIntervalTaskContract.requireKeyedDeclarations(roles,base,changedType))
                .isInstanceOf(IllegalArgumentException.class);
    }
    private static org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column column(
            String name,org.pangrova.types.enums.PangrovaType type){
        return new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(name,type);
    }
    private static org.pangrova.connector.api.metadata.table.ConnectorTableMetadata metadata(
            String schema,String table,List<String> names,
            List<org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column> columns){
        return new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata(
                new org.pangrova.connector.api.metadata.table.SchemaTableName(schema,table),names,columns,java.util.Map.of());
    }

    private static MaterializationGroupedMembership membership(String value){
        return MaterializationGroupedMembership.create(ChangeSetMode.CDC,BASE_GENERATION,17,23,"tenant",
                "lake","raw","items",SOURCE,
                List.of(new MaterializationGroupedMembership.Field(7,"region",
                        MaterializationGroupedMembership.Scalar.STRING)),
                List.of(java.util.Collections.singletonList(value)));
    }

    private static MaterializationIntervalNativeEvidence evidence(){
        return new MaterializationIntervalNativeEvidence(
                endpoint(1,23,HEADS_TARGET,MEMBERSHIP_TARGET),
                endpoint(2,17,HEADS_BEFORE,MEMBERSHIP_BEFORE),
                endpoint(3,11,HEADS_BEFORE,MEMBERSHIP_BEFORE));
    }

    private static MaterializationIntervalNativeEvidence.Endpoint endpoint(int role,long snapshot,
            String head,String membership){
        var revision=new ExactObjectRevision(StorageType.S3,"18".repeat(32),"root/metadata/v"+role+".json","v"+role,380);
        return new MaterializationIntervalNativeEvidence.Endpoint(role,ByteString.copyFromUtf8("use-"+role),
                SOURCE,9,snapshot,ByteString.copyFrom(java.util.HexFormat.of().parseHex(head)),"lake","raw","items",
                "s3://bucket/root",new MetadataReceipt("s3://bucket/root/metadata/v"+role+".json",revision,
                "19".repeat(32)),ByteString.copyFrom(java.util.HexFormat.of().parseHex(membership)),null);
    }

    private static Selected selected(MaterializationGroupedMembership membership,PlanHolder holder){
        var fingerprint=MaterializationIntervalFingerprint.keyed(ChangeSetMode.CDC,SOURCE,"s3://bucket/root",
                17,23,HEADS_BEFORE,MEMBERSHIP_BEFORE,HEADS_TARGET,MEMBERSHIP_TARGET,membership.sha256Hex());
        var base=new Endpoint(new UUID(8,9),11,11,ByteString.copyFrom(new byte[32]),
                ByteString.copyFrom(new byte[32]),"__pangrova_materializations","__pangrova_mat_"+BASE_GENERATION.toString().replace("-",""));
        var target=new Endpoint(SOURCE,9,23,ByteString.copyFrom(java.util.HexFormat.of().parseHex(HEADS_TARGET)),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(MEMBERSHIP_TARGET)),"raw","items");
        return new Selected(1,2,ByteString.copyFrom(new byte[32]),9,8,ByteString.copyFrom(new byte[32]),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(fingerprint)),ChangeSetMode.CDC,
                BASE_GENERATION,17,base,target,"lake","lake-inc",new UUID(6,7),ByteString.copyFrom(new byte[32]),
                ByteString.copyFrom(new byte[32]),ByteString.copyFrom(new byte[32]),membership);
    }

    private static PlanHolder expressions(MaterializationGroupedMembership membership){
        var e=new Builder();
        var target=e.affected(membership);
        var base=e.call(NOT,target);
        return new PlanHolder(e.plan(),base,target,membership);
    }

    private record PlanHolder(Plan plan,Expression base,Expression target,MaterializationGroupedMembership membership){
        Roles roles(){
            var schema=NamedStruct.newBuilder().addNames("region").setStruct(Type.Struct.newBuilder()
                    .addTypes(Type.newBuilder().setString(Type.String.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
            var filter=new KeyedFilter(plan,schema,base,target);
            var split=ByteString.copyFrom(new byte[4]);
            return new Roles(List.of(),List.of(),java.util.Optional.empty(),java.util.Optional.of(filter));
        }
    }

    private static final class Builder {
        private final Set<Integer> used=new LinkedHashSet<>();
        Expression affected(MaterializationGroupedMembership membership){
            var terms=new ArrayList<Expression>();
            for(var key:membership.keys()){
                var value=key.get(0);
                terms.add(value==null?call(IS_NULL,field(0)):call(AND,call(IS_NOT_NULL,field(0)),
                        call(EQUAL,field(0),Expression.newBuilder().setLiteral(
                                Expression.Literal.newBuilder().setString(value)).build())));
            }
            return terms.size()==1?terms.get(0):call(OR,terms.toArray(Expression[]::new));
        }
        Expression call(int anchor,Expression... args){
            used.add(anchor);
            var b=Expression.ScalarFunction.newBuilder().setFunctionReference(anchor).setOutputType(
                    Type.newBuilder().setBool(Type.Boolean.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
            for(var arg:args)b.addArguments(FunctionArgument.newBuilder().setValue(arg));
            return Expression.newBuilder().setScalarFunction(b).build();
        }
        Expression field(int ordinal){return Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                        Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal)))).build();}
        Plan plan(){
            var b=Plan.newBuilder();
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_boolean"));
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(2).setUrn("extension:io.substrait:functions_comparison"));
            for(var anchor:used){
                var name=switch(anchor){case AND->"and:";case OR->"or:";case NOT->"not:";
                    case IS_NULL->"is_null:str";case IS_NOT_NULL->"is_not_null:str";case EQUAL->"equal:str_str";
                    default->throw new IllegalArgumentException();};
                b.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(anchor)
                                .setExtensionUrnReference(anchor<=NOT?1:2).setName(name)));
            }
            return b.build();
        }
    }
}
