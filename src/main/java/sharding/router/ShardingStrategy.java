package sharding.router;

import java.util.List;
import java.util.Map;

public interface ShardingStrategy {
    Node determineNode(String key, List<Node> nodes);

    default void rebuild(List<Node> nodes) {
    }

    default void setRanges(List<String> boundaries, List<Node> nodes) {
        throw new UnsupportedOperationException("Strategy does not support ranges");
    }

    default void setVnodes(int count, List<Node> nodes) {
        throw new UnsupportedOperationException("Strategy does not support vnodes");
    }

    default void setWeight(String nodeId, int weight, List<Node> nodes) {
        throw new UnsupportedOperationException("Strategy does not support node weights");
    }

    default Map<Long, String> ringInfo() {
        return Map.of();
    }

    default String name() {
        return getClass().getSimpleName();
    }
}
