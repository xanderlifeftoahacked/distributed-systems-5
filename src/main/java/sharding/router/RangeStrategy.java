package sharding.router;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

public class RangeStrategy implements ShardingStrategy {
    private final List<String> boundaries = new ArrayList<>();

    @Override
    public synchronized Node determineNode(String key, List<Node> nodes) {
        List<Node> orderedNodes = sortNodes(nodes);
        if (orderedNodes.isEmpty()) {
            return null;
        }
        if (orderedNodes.size() == 1) {
            return orderedNodes.get(0);
        }
        if (boundaries.size() != orderedNodes.size() - 1) {
            return null;
        }

        for (int i = 0; i < boundaries.size(); i++) {
            if (key.compareTo(boundaries.get(i)) < 0) {
                return orderedNodes.get(i);
            }
        }
        return orderedNodes.get(orderedNodes.size() - 1);
    }

    @Override
    public synchronized void setRanges(List<String> newBoundaries, List<Node> nodes) {
        List<Node> orderedNodes = sortNodes(nodes);
        if (orderedNodes.size() < 2) {
            throw new IllegalArgumentException("Range strategy requires at least two nodes");
        }
        if (newBoundaries.size() != orderedNodes.size() - 1) {
            throw new IllegalArgumentException("Number of boundaries must equal nodes - 1");
        }
        boundaries.clear();
        boundaries.addAll(newBoundaries);
        Collections.sort(boundaries);
    }

    public synchronized List<String> snapshotBoundaries() {
        return new ArrayList<>(boundaries);
    }

    private static List<Node> sortNodes(List<Node> nodes) {
        List<Node> ordered = new ArrayList<>(nodes);
        ordered.sort(Comparator.comparing(node -> node.id));
        return ordered;
    }
}
