package sharding.router;

import sharding.utils.SHA256Hash;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public class ConsistentHashingStrategy implements ShardingStrategy {
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Map<String, List<Long>> nodeToTokens = new LinkedHashMap<>();
    private final Map<String, Integer> weights = new LinkedHashMap<>();
    private int vnodesPerNode = 3;

    @Override
    public synchronized Node determineNode(String key, List<Node> nodes) {
        if (ring.isEmpty()) {
            rebuild(nodes);
        }
        if (ring.isEmpty()) {
            return null;
        }

        long hash = SHA256Hash.hash(key);
        Map.Entry<Long, String> entry = ring.ceilingEntry(hash);
        if (entry == null) {
            entry = ring.firstEntry();
        }
        String nodeId = entry.getValue();
        return nodes.stream().filter(node -> node.id.equals(nodeId)).findFirst().orElse(null);
    }

    @Override
    public synchronized void rebuild(List<Node> nodes) {
        ring.clear();
        nodeToTokens.clear();

        List<Node> ordered = new ArrayList<>(nodes);
        ordered.sort(Comparator.comparing(node -> node.id));
        weights.keySet().retainAll(ordered.stream().map(node -> node.id).toList());

        for (Node node : ordered) {
            int weight = Math.max(1, weights.getOrDefault(node.id, 1));
            List<Long> tokens = new ArrayList<>();
            int vnodeCount = vnodesPerNode * weight;
            for (int i = 0; i < vnodeCount; i++) {
                long position = token(node.id, i);
                while (ring.containsKey(position)) {
                    position++;
                }
                ring.put(position, node.id);
                tokens.add(position);
            }
            nodeToTokens.put(node.id, tokens);
        }
    }

    @Override
    public synchronized void setVnodes(int count, List<Node> nodes) {
        if (count < 1) {
            throw new IllegalArgumentException("vnodes must be >= 1");
        }
        vnodesPerNode = count;
        rebuild(nodes);
    }

    @Override
    public synchronized void setWeight(String nodeId, int weight, List<Node> nodes) {
        if (nodeId == null || nodeId.isBlank() || weight < 1) {
            throw new IllegalArgumentException("weight must be >= 1");
        }
        weights.put(nodeId, weight);
        rebuild(nodes);
    }

    @Override
    public synchronized Map<Long, String> ringInfo() {
        return new LinkedHashMap<>(ring);
    }

    public synchronized int getVnodesPerNode() {
        return vnodesPerNode;
    }

    public synchronized Map<String, List<Long>> getNodeToTokens() {
        Map<String, List<Long>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, List<Long>> entry : nodeToTokens.entrySet()) {
            copy.put(entry.getKey(), new ArrayList<>(entry.getValue()));
        }
        return copy;
    }

    private static long token(String nodeId, int vnodeIndex) {
        return SHA256Hash.hash(nodeId + "#" + vnodeIndex);
    }
}
