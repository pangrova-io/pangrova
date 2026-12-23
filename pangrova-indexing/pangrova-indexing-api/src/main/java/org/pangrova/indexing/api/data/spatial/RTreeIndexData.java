package org.pangrova.indexing.api.data.spatial;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.data.IndexData;

import java.util.List;

/**
 * R-Tree spatial index data: minimum bounding rectangles organized
 * in a tree structure for multi-dimensional geometric queries.
 *
 * @param nodes     flattened R-Tree nodes (breadth-first order)
 * @param leafCount number of leaf nodes in the tree
 */
@Experimental
public record RTreeIndexData(
        List<RTreeNode> nodes,
        int leafCount) implements IndexData {

    private static final long ESTIMATED_NODE_BYTES = 48L;

    public RTreeIndexData {
        if (nodes == null) throw new IllegalArgumentException("R-tree nodes must be supplied");
        nodes = List.copyOf(nodes);
        validateTree(nodes, leafCount);
    }

    /** Validate the immutable index once, before it can authorize skipping a row group. */
    private static void validateTree(List<RTreeNode> nodes, int leafCount) {
        if (nodes.isEmpty()) {
            if (leafCount != 0) throw new IllegalArgumentException("Empty R-tree has nonzero leaves");
            return;
        }
        if (leafCount <= 0 || leafCount > nodes.size()) {
            throw new IllegalArgumentException("Invalid R-tree leaf count");
        }
        boolean[] assigned = new boolean[nodes.size()];
        int observedLeaves = 0;
        for (int ordinal = 0; ordinal < nodes.size(); ordinal++) {
            RTreeNode node = nodes.get(ordinal);
            if (node.boundingBox() == null || (ordinal != 0 && !assigned[ordinal])
                    || node.leaf() != node.childIndices().isEmpty()) {
                throw new IllegalArgumentException("Invalid or unreachable R-tree node");
            }
            if (node.leaf()) observedLeaves++;
            for (int child : node.childIndices()) {
                validateChild(nodes, node, assigned, ordinal, child);
                assigned[child] = true;
            }
        }
        if (observedLeaves != leafCount) {
            throw new IllegalArgumentException("R-tree leaf count differs from the topology");
        }
    }

    private static void validateChild(List<RTreeNode> nodes, RTreeNode parent, boolean[] assigned,
                                      int ordinal, int child) {
        if (child <= ordinal || child >= nodes.size() || assigned[child]) {
            throw new IllegalArgumentException("Invalid R-tree child topology");
        }
        if (!parent.boundingBox().mbrContains(nodes.get(child).boundingBox())) {
            throw new IllegalArgumentException("R-tree parent does not cover its child");
        }
    }

    @Override
    public IndexType indexType() {
        return IndexType.R_TREE;
    }

    @Override
    public long estimatedSizeInBytes() {
        return nodes.size() * ESTIMATED_NODE_BYTES;
    }
}
