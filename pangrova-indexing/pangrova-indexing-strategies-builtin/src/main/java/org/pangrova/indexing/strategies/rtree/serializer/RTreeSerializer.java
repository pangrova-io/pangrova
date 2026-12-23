package org.pangrova.indexing.strategies.rtree.serializer;

import org.pangrova.indexing.api.data.spatial.BoundingBox;
import org.pangrova.indexing.api.data.spatial.RTreeIndexData;
import org.pangrova.indexing.api.data.spatial.RTreeNode;

import java.util.ArrayList;
import org.pangrova.indexing.codec.data.SerdeCodec;
import org.pangrova.indexing.api.codec.PreparedIndexPayload;
import org.pangrova.indexing.api.codec.TypeSerializer;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Serializer for {@link RTreeIndexData}.
 * Format: [leafCount:4B] [nodeCount:4B] {node}*
 * Node: [leaf:1B] [dims:4B] [minValues:8B*dims] [maxValues:8B*dims] [childIndices:intList]
 */
public final class RTreeSerializer implements TypeSerializer<RTreeIndexData> {

    private static final int MIN_NODE_BYTES = Byte.BYTES + 2 * Integer.BYTES + 2 * Double.BYTES;

    @Override
    public byte[] serialize(RTreeIndexData data) {
        return SerdeCodec.toBytes(out -> write(data, out));
    }

    @Override
    public PreparedIndexPayload prepare(RTreeIndexData data) {
        return SerdeCodec.prepareWriter(out -> write(data, out));
    }

    private static void write(RTreeIndexData data, DataOutputStream out) throws IOException {
        out.writeInt(data.leafCount());
        out.writeInt(data.nodes().size());
        for (RTreeNode node : data.nodes()) {
            out.writeBoolean(node.leaf());
            BoundingBox bb = node.boundingBox();
            out.writeInt(bb.dimensions());
            for (int d = 0; d < bb.dimensions(); d++) out.writeDouble(bb.minValue(d));
            for (int d = 0; d < bb.dimensions(); d++) out.writeDouble(bb.maxValue(d));
            SerdeCodec.writeIntList(out, node.childIndices());
        }
    }

    @Override
    public RTreeIndexData deserialize(byte[] payload) {
        return SerdeCodec.fromBytes(payload, in -> {
            int leafCount = in.readInt();
            int nodeCount = in.readInt();
            // Minimum encoded node is leaf byte, dimensions, one pair of
            // doubles, and the child count. Reject attacker-controlled counts
            // before allocation; keep the existing byte layout unchanged.
            if (nodeCount < 0 || nodeCount > in.available() / MIN_NODE_BYTES
                    || leafCount < 0 || leafCount > nodeCount) {
                throw new IllegalArgumentException("Invalid R-tree payload counts");
            }
            var nodes = new ArrayList<RTreeNode>(nodeCount);
            for (int i = 0; i < nodeCount; i++) {
                nodes.add(readNode(in, nodeCount));
            }
            if (in.available() != 0) {
                throw new IllegalArgumentException("Trailing bytes in R-tree payload");
            }
            return new RTreeIndexData(nodes, leafCount);
        });
    }

    private static RTreeNode readNode(DataInputStream in, int nodeCount) throws IOException {
        int marker = in.readUnsignedByte();
        int dims = in.readInt();
        if (marker > 1 || dims <= 0 || dims > (in.available() - Integer.BYTES) / (2 * Double.BYTES)) {
            throw new IllegalArgumentException("Invalid R-tree node encoding");
        }
        boolean leaf = marker == 1;
        double[] mins = new double[dims];
        double[] maxs = new double[dims];
        for (int d = 0; d < dims; d++) mins[d] = in.readDouble();
        for (int d = 0; d < dims; d++) maxs[d] = in.readDouble();
        int childCount = in.readInt();
        if (childCount < 0 || childCount > nodeCount || childCount > in.available() / Integer.BYTES) {
            throw new IllegalArgumentException("Invalid R-tree child count");
        }
        var childIndices = new ArrayList<Integer>(childCount);
        for (int child = 0; child < childCount; child++) childIndices.add(in.readInt());
        return new RTreeNode(new BoundingBox(mins, maxs), childIndices, leaf);
    }
}
