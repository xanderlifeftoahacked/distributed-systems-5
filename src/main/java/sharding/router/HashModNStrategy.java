package sharding.router;

import sharding.utils.SHA256Hash;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class HashModNStrategy implements ShardingStrategy {
    @Override
    public Node determineNode(String key, List<Node> allNodes) {
        List<Node> ordered = new ArrayList<>(allNodes);
        ordered.sort(Comparator.comparing(node -> node.id));
        if (ordered.isEmpty()) {
            return null;
        }
        long hash = SHA256Hash.hash(key);
        int index = (int) Math.floorMod(hash, ordered.size());
        return ordered.get(index);
    }
}
