package org.pangrova.metastore.client.codec;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.WireFormat;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityObservation;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotResponse;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootSnapshotGrantChange;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleChange;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;

/** Canonical Meta v1 layout for the five interleaved oneofs and their enclosing messages. */
final class MetaWireOrder {
    private MetaWireOrder() {}

    static byte[] encode(Message value) {
        if (!interleaved(value)) return value.toByteArray();
        byte[] bytes = new byte[value.getSerializedSize()];
        CodedOutputStream output = CodedOutputStream.newInstance(bytes);
        try {
            write(value, output);
            output.checkNoSpaceLeft();
            return bytes;
        } catch (IOException failure) {
            throw new IllegalStateException("Canonical Meta wire size mismatch", failure);
        }
    }

    private static boolean interleaved(Message value) {
        return value instanceof MetaCoverageExtensionAuthorityObservation
                || value instanceof RootRecoveryMutationRequest
                || value instanceof ResolveRootRecoveryOperationRequest
                || value instanceof RootSnapshotRoleChange
                || value instanceof RootSnapshotGrantChange
                || value instanceof ReadRootSnapshotSlotResponse
                || value instanceof RootSnapshotSlotObservation
                || value instanceof RootSnapshotSlotVersion;
    }

    // Prost positions the selected member at the first tag of its oneof.
    // The tag on the wire is still the actual member's tag. Synthetic
    // optional fields have only one member and retain their usual position.
    private static int position(FieldDescriptor field) {
        var group = field.getContainingOneof();
        if (group == null) return field.getNumber();
        int first = field.getNumber();
        for (var member : group.getFields()) first = Math.min(first, member.getNumber());
        return first;
    }

    private static void write(Message value, CodedOutputStream output) throws IOException {
        if (!value.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unknown Meta message fields");
        }
        var fields = new ArrayList<>(value.getAllFields().entrySet());
        fields.sort(Comparator.comparingInt(entry -> position(entry.getKey())));
        // Keep scalar presence and encoding with the generated type. Only
        // embedded messages need their own length and recursive ordering.
        var scalars = value.newBuilderForType();
        boolean pending = false;
        for (var entry : fields) {
            FieldDescriptor field = entry.getKey();
            if (field.isRepeated()) throw new IllegalArgumentException("Unexpected repeated field in Meta v1 layout");
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                scalars.setField(field, entry.getValue());
                pending = true;
                continue;
            }
            if (pending) {
                scalars.build().writeTo(output);
                scalars.clear();
                pending = false;
            }
            Message nested = (Message) entry.getValue();
            if (interleaved(nested)) {
                output.writeTag(field.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED);
                output.writeUInt32NoTag(nested.getSerializedSize());
                write(nested, output);
            } else {
                output.writeMessage(field.getNumber(), nested);
            }
        }
        if (pending) scalars.build().writeTo(output);
    }
}
