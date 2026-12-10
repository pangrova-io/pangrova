package org.pangrova.transport.client.ipc;

import org.apache.arrow.vector.types.pojo.Field;
import org.pangrova.protocol.arrow.SchemaOnlyIpc;

import java.util.List;

/** Inspects a bounded standalone result schema without exposing the Arrow library or allocating a row batch. */
public final class ArrowIpcSchema {
    private ArrowIpcSchema() {}

    public static List<String> columnNames(byte[] stream, int maximumBytes) {
        return SchemaOnlyIpc.open(stream, maximumBytes).getFields().stream().map(Field::getName).toList();
    }
}
