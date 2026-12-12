package org.pangrova.planner.substrait;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.substrait.proto.ReadRel;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Extracts exact scan schemas from a server-compiled Substrait plan.
 * This structural operation does not grant or verify authorization.
 */
public final class CompiledScanSchemas {

    private CompiledScanSchemas() {}

    /** Extracts canonical scan schemas from a serialized Substrait plan. */
    public static Map<String, byte[]> extract(byte[] bytes) {
        try {
            Map<String, byte[]> result = new HashMap<>();
            visit(org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(bytes), read -> recordSchema(read, result));
            return result;
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Server-compiled relation is not canonical Substrait", failure);
        }
    }

    /** One exact named-table read in the serialized plan's traversal order, not a distinct source set. */
    public record ReadOccurrence(int ordinal, ReadRel read) {
        public ReadOccurrence {
            if (ordinal < 0 || read == null || !read.hasNamedTable()) {
                throw new IllegalArgumentException("Invalid compiled named read occurrence");
            }
            read = ReadRel.newBuilder(read).build();
        }

        @Override
        public ReadRel read() { return ReadRel.newBuilder(read).build(); }

        public String sourceId() { return String.join(".", read.getNamedTable().getNamesList()); }
    }

    /** Keeps the immutable named read sites in protobuf field/repeated-entry traversal order. */
    public static List<ReadOccurrence> occurrences(byte[] bytes) {
        try {
            var result = new ArrayList<ReadOccurrence>();
            visit(org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(bytes),
                    read -> result.add(new ReadOccurrence(result.size(), read)));
            return List.copyOf(result);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Server-compiled relation is not canonical Substrait", failure);
        }
    }

    private static void visit(Message message, Consumer<ReadRel> reader) {
        if (message instanceof ReadRel read && read.hasNamedTable()) reader.accept(read);
        for (Descriptors.FieldDescriptor field : message.getAllFields().keySet()) {
            if (field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            Object value = message.getField(field);
            if (field.isRepeated()) {
                for (Object child : (List<?>) value) {
                    visit((Message) child, reader);
                }
            } else {
                visit((Message) value, reader);
            }
        }
    }

    private static void recordSchema(ReadRel read, Map<String, byte[]> result) {
        String table = String.join(".", read.getNamedTable().getNamesList());
        byte[] schema = read.getBaseSchema().toByteArray();
        byte[] previous = result.putIfAbsent(table, schema);
        if (previous != null && !Arrays.equals(previous, schema)) {
            throw new IllegalArgumentException("Repeated source has inconsistent scan schemas: " + table);
        }
    }
}
