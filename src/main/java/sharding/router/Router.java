package sharding.router;

import sharding.protocol.ErrorCode;
import sharding.protocol.Message;
import sharding.protocol.MessageType;
import sharding.protocol.Status;
import sharding.utils.JsonUtil;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Router {
    private static final int DEFAULT_PORT = 8080;
    private static final int SHARD_TIMEOUT_MS = 2000;
    private static final int HEALTHCHECK_TIMEOUT_MS = 1000;

    private final ConcurrentHashMap<String, Node> nodeRegistry = new ConcurrentHashMap<>();
    private volatile ShardingStrategy currentStrategy = new HashModNStrategy();
    private final Object migrationLock = new Object();

    public Router(List<Node> nodes) {
        for (Node node : nodes) {
            nodeRegistry.put(node.id, node);
        }
        currentStrategy.rebuild(snapshotNodes());
    }

    public static void main(String[] args) throws IOException {
        int port = DEFAULT_PORT;
        String nodesArg = null;

        for (int i = 0; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if ("--nodes".equals(args[i]) && i + 1 < args.length) {
                nodesArg = args[++i];
            }
        }

        List<Node> nodes = nodesArg == null || nodesArg.isBlank() ? List.of() : parseNodes(nodesArg);
        Router router = new Router(nodes);
        HealthCheck healthCheck = new HealthCheck(router.nodeRegistry.values(), HEALTHCHECK_TIMEOUT_MS);
        healthCheck.start();

        router.start(port);
    }

    private void start(int port) throws IOException {
        ExecutorService pool = Executors.newCachedThreadPool();
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.printf("[%s] [Router] Listening on port %d%n", Instant.now(), port);
            while (true) {
                Socket client = serverSocket.accept();
                pool.submit(() -> handleClient(client));
            }
        }
    }

    private void handleClient(Socket client) {
        try (Socket socket = client;
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                System.out.printf("[%s] [Router] <- CLIENT %s%n", Instant.now(), line);
                Message response = handleRequest(line);
                System.out.printf("[%s] [Router] -> CLIENT %s%n", Instant.now(), JsonUtil.writeMessage(response));
                writer.write(JsonUtil.writeMessage(response));
                writer.write("\n");
                writer.flush();
            }
        } catch (IOException e) {
            System.err.printf("[%s] [Router] Client error: %s%n", Instant.now(), e.getMessage());
        }
    }

    private Message handleRequest(String line) {
        Message request;
        try {
            request = JsonUtil.readMessage(line);
        } catch (IOException e) {
            return JsonUtil.error(null, ErrorCode.BAD_REQUEST);
        }

        if (request.type == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        MessageType type;
        try {
            type = MessageType.valueOf(request.type.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        return switch (type) {
            case CLIENT_PUT -> requireKeyValue(request)
                    ? forwardToShard(request, MessageType.SHARD_PUT)
                    : JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
            case CLIENT_GET -> request.key == null
                    ? JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST)
                    : forwardToShard(request, MessageType.SHARD_GET);
            case CLIENT_GET_RANGE -> requireRange(request)
                    ? handleGetRange(request)
                    : JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
            case CLIENT_DELETE -> request.key == null
                    ? JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST)
                    : forwardToShard(request, MessageType.SHARD_DELETE);
            case ADD_NODE -> handleAddNode(request);
            case REMOVE_NODE -> handleRemoveNode(request);
            case LIST_NODES, CLUSTER_INFO -> handleListNodes(request);
            case SET_STRATEGY -> handleSetStrategy(request);
            case SET_RANGES -> handleSetRanges(request);
            case SET_VNODES -> handleSetVnodes(request);
            case SET_WEIGHT -> handleSetWeight(request);
            case MIGRATE_DATA -> handleMigrateData(request);
            case STATS -> handleStats(request);
            case RING_INFO -> handleRingInfo(request);
            case DUMP -> handleDump(request);
            default -> JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        };
    }

    private boolean requireKeyValue(Message request) {
        return request.key != null && request.value != null;
    }

    private boolean requireRange(Message request) {
        return request.fromKey != null && request.toKey != null;
    }

    private Message handleAddNode(Message request) {
        if (request.nodeId == null || request.host == null || request.port == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        List<Node> before = snapshotNodes();
        Node node = new Node(request.nodeId, request.host, request.port);
        Node existing = nodeRegistry.putIfAbsent(node.id, node);
        if (existing != null) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }

        List<Node> after = snapshotNodes();
        if (currentStrategy instanceof ConsistentHashingStrategy consistentHashingStrategy) {
            consistentHashingStrategy.rebuild(after);
        }
        if (isAutoRebalancingStrategy()) {
            return rebalanceClusterData(request.requestId, before, after, true);
        }
        return ok(request.requestId, "node added");
    }

    private Message handleRemoveNode(Message request) {
        if (request.nodeId == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        List<Node> before = snapshotNodes();
        Node removed = nodeRegistry.get(request.nodeId);
        if (removed == null) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        nodeRegistry.remove(request.nodeId);

        List<Node> after = snapshotNodes();
        if (currentStrategy instanceof ConsistentHashingStrategy consistentHashingStrategy) {
            consistentHashingStrategy.rebuild(after);
        }
        if (isAutoRebalancingStrategy()) {
            Message response = rebalanceClusterData(request.requestId, before, after, true);
            if (response.errorCode != null) {
                return response;
            }
            return ok(request.requestId, "node removed");
        }
        return ok(request.requestId, "node removed");
    }

    private Message handleListNodes(Message request) {
        Map<String, String> data = new LinkedHashMap<>();
        for (Node node : snapshotNodes()) {
            data.put(node.id, node.host + ":" + node.port + " alive=" + node.isAlive());
        }
        return okData(request.requestId, data);
    }

    private Message handleSetStrategy(Message request) {
        if (request.strategy == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        boolean force = Boolean.TRUE.equals(request.force);
        if (!force && !clusterIsEmpty()) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }

        if (force) {
            clearAllData();
        }

        currentStrategy = switch (request.strategy.toLowerCase(Locale.ROOT)) {
            case "hash_mod_n" -> new HashModNStrategy();
            case "range" -> new RangeStrategy();
            case "consistent_hashing" -> new ConsistentHashingStrategy();
            default -> null;
        };
        if (currentStrategy == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        currentStrategy.rebuild(snapshotNodes());
        return ok(request.requestId, "strategy set to " + request.strategy);
    }

    private Message handleSetRanges(Message request) {
        if (!(currentStrategy instanceof RangeStrategy rangeStrategy)) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        if (request.boundaries == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        try {
            rangeStrategy.setRanges(request.boundaries, snapshotNodes());
            return ok(request.requestId, "ranges configured");
        } catch (IllegalArgumentException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
    }

    private Message handleSetVnodes(Message request) {
        if (!(currentStrategy instanceof ConsistentHashingStrategy consistentHashingStrategy)) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        if (request.count == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        List<Node> before = snapshotNodes();
        try {
            consistentHashingStrategy.setVnodes(request.count, before);
        } catch (IllegalArgumentException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        List<Node> after = snapshotNodes();
        return rebalanceClusterData(request.requestId, before, after, true);
    }

    private Message handleSetWeight(Message request) {
        if (!(currentStrategy instanceof ConsistentHashingStrategy consistentHashingStrategy)) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        if (request.nodeId == null || request.weight == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        List<Node> before = snapshotNodes();
        try {
            consistentHashingStrategy.setWeight(request.nodeId, request.weight, before);
        } catch (IllegalArgumentException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        List<Node> after = snapshotNodes();
        return rebalanceClusterData(request.requestId, before, after, true);
    }

    private Message handleMigrateData(Message request) {
        List<Node> before = snapshotNodes();
        return rebalanceClusterData(request.requestId, before, before, false);
    }

    private Message handleGetRange(Message request) {
        if (!(currentStrategy instanceof RangeStrategy rangeStrategy)) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        if (request.fromKey.compareTo(request.toKey) > 0) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        List<Node> allNodes = snapshotNodes();
        List<String> boundaries = rangeStrategy.snapshotBoundaries();
        if (allNodes.size() > 1 && boundaries.size() != allNodes.size() - 1) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }

        List<Node> nodes = rangeNodesForQuery(rangeStrategy, allNodes, request.fromKey, request.toKey);
        Map<String, String> data = new TreeMap<>();
        for (Node node : nodes) {
            Map<String, String> dump = fetchDump(node);
            for (Map.Entry<String, String> entry : dump.entrySet()) {
                String key = entry.getKey();
                if (key.compareTo(request.fromKey) >= 0 && key.compareTo(request.toKey) <= 0) {
                    data.put(key, entry.getValue());
                }
            }
        }
        return okData(request.requestId, data);
    }

    private Message handleStats(Message request) {
        List<Node> nodes = snapshotNodes();
        Map<String, String> data = new LinkedHashMap<>();
        List<Integer> counts = new ArrayList<>();
        int total = 0;
        int aliveCount = 0;
        for (Node node : nodes) {
            Map<String, String> dump = fetchDump(node);
            int count = dump.size();
            data.put(node.id, Integer.toString(count));
            counts.add(count);
            total += count;
            if (node.isAlive()) {
                aliveCount++;
            }
        }
        double mean = counts.isEmpty() ? 0.0 : (double) total / counts.size();
        double variance = 0.0;
        int max = 0;
        for (Integer count : counts) {
            max = Math.max(max, count);
            variance += Math.pow(count - mean, 2);
        }
        double stddev = counts.isEmpty() ? 0.0 : Math.sqrt(variance / counts.size());
        data.put("totalKeys", Integer.toString(total));
        data.put("aliveNodes", Integer.toString(aliveCount));
        data.put("mean", String.format(Locale.ROOT, "%.2f", mean));
        data.put("stddev", String.format(Locale.ROOT, "%.2f", stddev));
        data.put("maxToAvg", mean == 0.0 ? "0.00" : String.format(Locale.ROOT, "%.2f", max / mean));
        return okData(request.requestId, data);
    }

    private Message handleRingInfo(Message request) {
        if (!(currentStrategy instanceof ConsistentHashingStrategy consistentHashingStrategy)) {
            return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
        }
        Map<String, String> data = new LinkedHashMap<>();
        for (Map.Entry<Long, String> entry : consistentHashingStrategy.ringInfo().entrySet()) {
            data.put(Long.toString(entry.getKey()), entry.getValue());
        }
        data.put("vnodesPerNode", Integer.toString(consistentHashingStrategy.getVnodesPerNode()));
        return okData(request.requestId, data);
    }

    private Message handleDump(Message request) {
        if (request.nodeId != null) {
            Node target = nodeRegistry.get(request.nodeId);
            if (target == null) {
                return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            }
            Map<String, String> dump = fetchDump(target);
            if (dump.isEmpty() && !target.isAlive()) {
                return JsonUtil.error(request.requestId, ErrorCode.NODE_UNAVAILABLE);
            }
            return okData(request.requestId, dump);
        }

        Map<String, String> data = new LinkedHashMap<>();
        for (Node node : snapshotNodes()) {
            Map<String, String> dump = fetchDump(node);
            for (Map.Entry<String, String> entry : dump.entrySet()) {
                data.put(node.id + ":" + entry.getKey(), entry.getValue());
            }
        }
        return okData(request.requestId, data);
    }

    private Message forwardToShard(Message clientRequest, MessageType shardType) {
        Node owner = currentStrategy.determineNode(clientRequest.key, snapshotNodes());
        if (owner == null) {
            return JsonUtil.error(clientRequest.requestId, ErrorCode.NO_AVAILABLE_NODES);
        }
        if (!owner.isAlive()) {
            return JsonUtil.error(clientRequest.requestId, ErrorCode.NODE_UNAVAILABLE);
        }

        Message shardRequest = new Message();
        shardRequest.requestId = clientRequest.requestId;
        shardRequest.type = shardType.name();
        shardRequest.key = clientRequest.key;
        shardRequest.value = clientRequest.value;

        Message response = sendToNode(owner, shardRequest);
        if (response == null) {
            owner.setAlive(false);
            return JsonUtil.error(clientRequest.requestId, ErrorCode.NODE_UNAVAILABLE);
        }
        return response;
    }

    private Message rebalanceClusterData(String requestId, List<Node> sourceNodes, List<Node> targetNodes, boolean autoMode) {
        synchronized (migrationLock) {
            Map<String, KeyRecord> records = collectClusterData(sourceNodes);
            int migrated = 0;
            int failed = 0;

            for (KeyRecord record : records.values()) {
                Node target = currentStrategy.determineNode(record.key, targetNodes);
                if (target == null) {
                    failed++;
                    continue;
                }
                if (record.source != null && record.source.id.equals(target.id)) {
                    continue;
                }
                if (!target.isAlive()) {
                    failed++;
                    continue;
                }

                Message put = new Message();
                put.requestId = requestId;
                put.type = MessageType.SHARD_PUT.name();
                put.key = record.key;
                put.value = record.value;
                Message putResponse = sendToNode(target, put);
                if (putResponse == null || !Status.OK.name().equals(putResponse.status)) {
                    failed++;
                    continue;
                }

                if (record.source != null && !record.source.id.equals(target.id)) {
                    Message delete = new Message();
                    delete.requestId = requestId;
                    delete.type = MessageType.SHARD_DELETE.name();
                    delete.key = record.key;
                    sendToNode(record.source, delete);
                }
                migrated++;
            }

            Map<String, String> data = new LinkedHashMap<>();
            data.put("migrated", Integer.toString(migrated));
            data.put("failed", Integer.toString(failed));
            data.put("mode", autoMode ? "auto" : "manual");
            return okData(requestId, data);
        }
    }

    private Map<String, KeyRecord> collectClusterData(List<Node> nodes) {
        Map<String, KeyRecord> records = new LinkedHashMap<>();
        for (Node node : nodes) {
            Map<String, String> dump = fetchDump(node);
            for (Map.Entry<String, String> entry : dump.entrySet()) {
                records.putIfAbsent(entry.getKey(), new KeyRecord(node, entry.getKey(), entry.getValue()));
            }
        }
        return records;
    }

    private Map<String, String> fetchDump(Node node) {
        Message request = new Message();
        request.requestId = "dump-" + node.id + "-" + System.nanoTime();
        request.type = MessageType.SHARD_DUMP.name();
        Message response = sendToNode(node, request);
        if (response == null || response.data == null) {
            return Map.of();
        }
        return new LinkedHashMap<>(response.data);
    }

    private Message sendToNode(Node node, Message request) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(node.host, node.port), SHARD_TIMEOUT_MS);
            socket.setSoTimeout(SHARD_TIMEOUT_MS);

            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            System.out.printf("[%s] [Router] -> SHARD:%s %s%n", Instant.now(), node.id, JsonUtil.writeMessage(request));
            writer.write(JsonUtil.writeMessage(request));
            writer.write("\n");
            writer.flush();

            String responseLine = reader.readLine();
            if (responseLine == null) {
                return null;
            }
            System.out.printf("[%s] [Router] <- SHARD:%s %s%n", Instant.now(), node.id, responseLine);
            return JsonUtil.readMessage(responseLine);
        } catch (IOException e) {
            return null;
        }
    }

    private void clearAllData() {
        for (Node node : snapshotNodes()) {
            Map<String, String> dump = fetchDump(node);
            for (String key : dump.keySet()) {
                Message delete = new Message();
                delete.requestId = "clear-" + System.nanoTime();
                delete.type = MessageType.SHARD_DELETE.name();
                delete.key = key;
                sendToNode(node, delete);
            }
        }
    }

    private boolean clusterIsEmpty() {
        return collectClusterData(snapshotNodes()).isEmpty();
    }

    private boolean isAutoRebalancingStrategy() {
        return currentStrategy instanceof HashModNStrategy || currentStrategy instanceof ConsistentHashingStrategy;
    }

    private List<Node> rangeNodesForQuery(RangeStrategy rangeStrategy, List<Node> nodes, String fromKey, String toKey) {
        List<Node> ordered = new ArrayList<>(nodes);
        ordered.sort(Comparator.comparing(node -> node.id));
        List<String> boundaries = rangeStrategy.snapshotBoundaries();
        if (ordered.isEmpty()) {
            return List.of();
        }
        if (ordered.size() > 1 && boundaries.isEmpty()) {
            return ordered;
        }
        List<Node> result = new ArrayList<>();
        for (int i = 0; i < ordered.size(); i++) {
            String start = i == 0 ? null : (i - 1 < boundaries.size() ? boundaries.get(i - 1) : boundaries.get(boundaries.size() - 1));
            String end = i < boundaries.size() ? boundaries.get(i) : null;
            if (intersectsRange(start, end, fromKey, toKey)) {
                result.add(ordered.get(i));
            }
        }
        return result;
    }

    private boolean intersectsRange(String startExclusive, String endExclusive, String fromKey, String toKey) {
        if (startExclusive != null && toKey.compareTo(startExclusive) < 0) {
            return false;
        }
        if (endExclusive != null && fromKey.compareTo(endExclusive) >= 0) {
            return false;
        }
        return true;
    }

    private List<Node> snapshotNodes() {
        List<Node> nodes = new ArrayList<>(nodeRegistry.values());
        nodes.sort(Comparator.comparing(node -> node.id));
        return nodes;
    }

    private Message ok(String requestId, String text) {
        Message response = new Message();
        response.requestId = requestId;
        response.status = Status.OK.name();
        response.value = text;
        return response;
    }

    private Message okData(String requestId, Map<String, String> data) {
        Message response = new Message();
        response.requestId = requestId;
        response.status = Status.OK.name();
        response.data = data;
        return response;
    }

    private static List<Node> parseNodes(String nodesArg) {
        List<Node> nodes = new ArrayList<>();
        String[] entries = nodesArg.split(",");
        for (String entry : entries) {
            String trimmed = entry.trim();
            String id;
            String host;
            int port;

            if (trimmed.contains("=")) {
                String[] parts = trimmed.split("=", 2);
                if (parts.length != 2) {
                    throw new IllegalArgumentException("Invalid node entry: " + entry);
                }
                id = parts[0].trim();
                String[] hostPort = parts[1].split(":");
                if (hostPort.length != 2) {
                    throw new IllegalArgumentException("Invalid host:port entry: " + entry);
                }
                host = hostPort[0].trim();
                port = Integer.parseInt(hostPort[1].trim());
            } else {
                String[] parts = trimmed.split(":");
                if (parts.length != 3) {
                    throw new IllegalArgumentException("Invalid node entry: " + entry);
                }
                id = parts[0].trim();
                host = parts[1].trim();
                port = Integer.parseInt(parts[2].trim());
            }

            nodes.add(new Node(id, host, port));
        }
        return nodes;
    }

    private static final class KeyRecord {
        private final Node source;
        private final String key;
        private final String value;

        private KeyRecord(Node source, String key, String value) {
            this.source = source;
            this.key = key;
            this.value = value;
        }
    }
}

