package org.pangrova.indexing.strategies.test.property.engine.rtree;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.enums.SpatialOp;
import org.pangrova.connector.api.index.predicate.SpatialQuery;
import org.pangrova.indexing.api.data.spatial.BoundingBox;
import org.pangrova.indexing.api.data.spatial.RTreeIndexData;
import org.pangrova.indexing.api.data.spatial.RTreeNode;
import org.pangrova.indexing.strategies.rtree.provider.RTreeStrategyProvider;
import org.pangrova.indexing.strategies.rtree.serializer.RTreeSerializer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RTreePruningSafetyTest {
    private final RTreeStrategyProvider provider = new RTreeStrategyProvider();

    @Test
    void withinOnePointOfAnAggregatedLeafMustNotDropIt() {
        List<List<Comparable<?>>> points = List.of(List.of(0.0, 0.0), List.of(10.0, 10.0));
        var tree = provider.build(points.iterator(), Map.of());
        assertEquals(IndexEvalResult.KEEP, provider.evaluate(tree,
                new SpatialQuery("geo", -1, -1, 1, 1, SpatialOp.WITHIN)));
        assertEquals(IndexEvalResult.SKIP, provider.evaluate(tree,
                new SpatialQuery("geo", 11, 11, 12, 12, SpatialOp.WITHIN)));
    }

    @Test
    void coincidentXAcrossSlicesPreservesPackingAndGapPruningAfterRebuild() {
        List<List<Comparable<?>>> points = new ArrayList<>();
        for (int i = 0; i < 16; i++) points.add(List.of(5.0, (double) i));
        for (int i = 0; i < 16; i++) points.add(List.of(5.0, 100.0 + i));
        var codec = new RTreeSerializer();
        var first = (RTreeIndexData) provider.build(points.iterator(), Map.of());
        Collections.swap(points, 15, 16); // Same two vertical clusters; change only the scan order.
        var rebuilt = (RTreeIndexData) provider.build(points.iterator(), Map.of());

        assertArrayEquals(codec.serialize(first), codec.serialize(rebuilt));
        var gap = new SpatialQuery("geo", 5, 50, 5, 50, SpatialOp.INTERSECTS);
        var boundary = new SpatialQuery("geo", 5, 100, 5, 100, SpatialOp.INTERSECTS);
        for (var tree : List.of(first, rebuilt)) {
            assertEquals(IndexEvalResult.SKIP, provider.evaluate(tree, gap));
            assertEquals(IndexEvalResult.KEEP, provider.evaluate(tree, boundary));
        }
    }

    @Test
    void independentPointOracleNeverLosesMatchingPoints() {
        var random = new Random(42);
        for (int iteration = 0; iteration < 200; iteration++) {
            List<List<Comparable<?>>> points = new ArrayList<>();
            for (int point = 0; point < 1 + iteration; point++) {
                points.add(List.of(random.nextDouble() * 100, random.nextDouble() * 100));
            }
            var tree = provider.build(points.iterator(), Map.of());
            var chosen = points.get(random.nextInt(points.size()));
            double x = (Double) chosen.get(0);
            double y = (Double) chosen.get(1);
            for (SpatialOp op : SpatialOp.values()) {
                // Exact point on the closed boundary; aggregate box may extend outside.
                var query = new SpatialQuery("geo", x, y, x, y, op);
                assertEquals(IndexEvalResult.KEEP, provider.evaluate(tree, query));
            }
        }
    }

    @Test
    void rejectMalformedTopologyAndNonfiniteCoordinatesBeforePruning() {
        BoundingBox unit = box(0, 1);
        RTreeNode leaf = new RTreeNode(unit, List.of(), true);
        assertThrows(IllegalArgumentException.class, () -> new RTreeIndexData(null, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new BoundingBox(new double[]{Double.NaN}, new double[]{1}));
        assertThrows(IllegalArgumentException.class,
                () -> new BoundingBox(new double[]{0}, new double[]{Double.POSITIVE_INFINITY}));
        assertThrows(IllegalArgumentException.class,
                () -> new BoundingBox(new double[]{2}, new double[]{1}));
        assertThrows(IllegalArgumentException.class,
                () -> new SpatialQuery("geo", 0, Double.NaN, 1, 1, SpatialOp.INTERSECTS));
        assertThrows(IllegalArgumentException.class,
                () -> new RTreeIndexData(List.of(new RTreeNode(unit, List.of(0), false)), 1));
        assertThrows(IllegalArgumentException.class,
                () -> new RTreeIndexData(List.of(new RTreeNode(unit, List.of(3), false), leaf), 1));
        assertThrows(IllegalArgumentException.class,
                () -> new RTreeIndexData(List.of(new RTreeNode(unit, List.of(1, 1), false), leaf), 1));
        assertThrows(IllegalArgumentException.class,
                () -> new RTreeIndexData(List.of(leaf, leaf), 2));
        assertThrows(IllegalArgumentException.class,
                () -> new RTreeIndexData(List.of(new RTreeNode(unit, List.of(1), false),
                        new RTreeNode(box(2, 3), List.of(), true)), 1));
        assertThrows(IllegalArgumentException.class,
                () -> new RTreeIndexData(List.of(leaf), 2));
        List<List<Comparable<?>>> points = List.of(List.of(Double.NEGATIVE_INFINITY, 1.0));
        assertThrows(IllegalArgumentException.class, () -> provider.build(points.iterator(), Map.of()));
    }

    @Test
    void boundedWireDecoderRejectsCorruptLengthsNaNAndTrailingData() {
        var codec = new RTreeSerializer();
        var valid = codec.serialize(new RTreeIndexData(List.of(new RTreeNode(box(0, 1), List.of(), true)), 1));
        assertEquals(1, codec.deserialize(valid).leafCount());
        assertThrows(IllegalArgumentException.class,
                () -> codec.deserialize(ByteBuffer.allocate(8).putInt(1).putInt(Integer.MAX_VALUE).array()));
        assertThrows(IllegalArgumentException.class, () -> codec.deserialize(Arrays.copyOf(valid, valid.length + 1)));
        var dimensions = valid.clone();
        ByteBuffer.wrap(dimensions).putInt(9, Integer.MAX_VALUE);
        assertThrows(IllegalArgumentException.class, () -> codec.deserialize(dimensions));
        var nan = valid.clone();
        ByteBuffer.wrap(nan).putDouble(13, Double.NaN);
        assertThrows(IllegalArgumentException.class, () -> codec.deserialize(nan));
        var children = valid.clone();
        ByteBuffer.wrap(children).putInt(children.length - Integer.BYTES, Integer.MAX_VALUE);
        assertThrows(IllegalArgumentException.class, () -> codec.deserialize(children));
    }

    @Test
    void deepValidTopologyDoesNotRecurseOrDropBoundary() {
        var nodes = new ArrayList<RTreeNode>();
        var bounds = box(0, 1);
        for (int i = 0; i < 10000; i++) {
            nodes.add(new RTreeNode(bounds, List.of(i + 1), false));
        }
        nodes.add(new RTreeNode(bounds, List.of(), true));
        var codec = new RTreeSerializer();
        var tree = codec.deserialize(codec.serialize(new RTreeIndexData(nodes, 1)));
        assertEquals(IndexEvalResult.KEEP, provider.evaluate(tree,
                new SpatialQuery("geo", 1, 1, 2, 2, SpatialOp.WITHIN)));
    }

    private static BoundingBox box(double low, double high) {
        return new BoundingBox(new double[]{low, low}, new double[]{high, high});
    }
}
