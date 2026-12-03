package org.pangrova.planner.exchange;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import com.google.protobuf.UnsafeByteOperations;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.FunctionKind;
import org.pangrova.protocol.v2.FunctionReferenceContract;

import static org.assertj.core.api.Assertions.assertThat;

class DistributedAggregateSignatureTest {
    private static final int UNKNOWN_FIELD_NUMBER = 1234;

    @Test
    void capturesIndependentByteEvidenceAndPreservesCompleteMessageIdentity() {
        var unknown = UnknownFieldSet.newBuilder()
                .addField(UNKNOWN_FIELD_NUMBER, UnknownFieldSet.Field.newBuilder().addVarint(2).build()).build();
        var functionBuilder = FunctionReferenceContract.newBuilder()
                .setUrn("extension:aggregate")
                .setName("sum")
                .setKind(FunctionKind.FUNCTION_KIND_AGGREGATE)
                .setContractSha256(ByteString.copyFrom(new byte[32]))
                .setUnknownFields(unknown);
        var state = Type.newBuilder().setI64(Type.I64.getDefaultInstance()).setUnknownFields(unknown).build();
        var result = Type.newBuilder().setI64(Type.I64.getDefaultInstance()).build();
        var argumentsBuilder = NamedStruct.newBuilder().addNames("measure")
                .setStruct(Type.Struct.newBuilder().addTypes(state)).setUnknownFields(unknown);
        var function = functionBuilder.build();
        var arguments = argumentsBuilder.build();
        byte[] registration = new byte[32];
        registration[0] = 1;
        var expectedDigest = ByteString.copyFrom(registration);
        var signature = new DistributedAggregateSignature(function, UnsafeByteOperations.unsafeWrap(registration),
                "implementation", arguments, state, result);
        var independentlyBuilt = new DistributedAggregateSignature(function, expectedDigest,
                "implementation", arguments, state, result);
        int expectedHash = signature.hashCode();

        registration[0] = 2;
        functionBuilder.setName("other");
        argumentsBuilder.clearNames();
        assertThat(signature.actualRegistrationSha256()).isEqualTo(expectedDigest);
        assertThat(signature.function()).isEqualTo(function);
        assertThat(signature.originalArguments()).isEqualTo(arguments);
        assertThat(signature.state()).isEqualTo(state);
        assertThat(signature.result()).isEqualTo(result);
        assertThat(signature.function().getUnknownFields()).isEqualTo(unknown);
        assertThat(signature.state().getUnknownFields()).isEqualTo(unknown);
        assertThat(signature.originalArguments().getUnknownFields()).isEqualTo(unknown);
        assertThat(signature).isEqualTo(independentlyBuilt).hasSameHashCodeAs(independentlyBuilt);
        assertThat(signature.hashCode()).isEqualTo(expectedHash);
    }
}
