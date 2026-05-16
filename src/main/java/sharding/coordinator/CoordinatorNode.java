package sharding.coordinator;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import sharding.protocol.ErrorCode;
import sharding.protocol.Message;
import sharding.protocol.MessageType;
import sharding.protocol.Status;
import sharding.utils.JsonUtil;
import sharding.wal.DurableLog;
import sharding.wal.FileDurableLog;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class CoordinatorNode {
    private static final int DEFAULT_PORT = 9200;
    private static final int DEFAULT_RPC_TIMEOUT_MS = 2000;
    private static final int DEFAULT_RPC_RETRIES = 3;

    private static final String HOOK_AFTER_BEGIN = "after-begin";
    private static final String HOOK_BEFORE_DECISION = "before-decision";
    private static final String HOOK_AFTER_DECISION = "after-decision";

    private final int port;
    private final Map<String, ParticipantInfo> participants = new ConcurrentHashMap<>();
    private final Map<String, List<PlanEntry>> plans = new ConcurrentHashMap<>();
    private final Map<String, String> states = new ConcurrentHashMap<>();
    private final Set<String> activeDecisionDeliveries = ConcurrentHashMap.newKeySet();
    private final ExecutorService rpcPool = Executors.newCachedThreadPool();
    private final ExecutorService phase2Pool = Executors.newCachedThreadPool();

    private final DurableLog wal;
    private final Path walPath;
    private final ObjectMapper mapper = new ObjectMapper();

    private final Map<String, Long> delayHooks = new ConcurrentHashMap<>();
    private volatile String crashHook;

    private volatile int rpcTimeoutMs = DEFAULT_RPC_TIMEOUT_MS;
    private volatile int rpcRetries = DEFAULT_RPC_RETRIES;

    public CoordinatorNode(int port, Path dataDir, List<ParticipantInfo> initialParticipants) throws IOException {
        this.port = port;
        for (ParticipantInfo p : initialParticipants) {
            participants.put(p.id, p);
        }
        this.walPath = dataDir.resolve("coordinator").resolve("wal.log");
        this.wal = new FileDurableLog(walPath);
    }

    public static void main(String[] args) throws IOException {
        int port = DEFAULT_PORT;
        String dataDir = "data";
        String participantsArg = "";

        for (int i = 0; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) port = Integer.parseInt(args[++i]);
            if ("--data-dir".equals(args[i]) && i + 1 < args.length) dataDir = args[++i];
            if ("--participants".equals(args[i]) && i + 1 < args.length) participantsArg = args[++i];
        }

        List<ParticipantInfo> participants = parseParticipants(participantsArg);
        CoordinatorNode node = new CoordinatorNode(port, Path.of(dataDir), participants);
        node.recover();
        node.start();
    }

    private void start() throws IOException {
        ExecutorService pool = Executors.newCachedThreadPool();
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.printf("[%s] [Coordinator] Listening on %d%n", Instant.now(), port);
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
                System.out.printf("[%s] [Coordinator] <- %s%n", Instant.now(), line);
                Message request = JsonUtil.readMessage(line);
                Message response = handleRequest(request);
                String out = JsonUtil.writeMessage(response);
                System.out.printf("[%s] [Coordinator] -> %s%n", Instant.now(), out);
                writer.write(out);
                writer.write("\n");
                writer.flush();
            }
        } catch (IOException e) {
            System.err.printf("[%s] [Coordinator] Client error: %s%n", Instant.now(), e.getMessage());
        }
    }

    private Message handleRequest(Message request) {
        if (request.type == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        MessageType type;
        try {
            type = MessageType.valueOf(request.type);
        } catch (IllegalArgumentException e) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        return switch (type) {
            case CLIENT_TRANSFER -> handleTransfer(request);
            case CLIENT_BALANCE -> handleBalance(request);
            case CLIENT_LIST_TX -> handleListTx(request);
            case CLIENT_TX_LOG -> handleTxLog(request);
            case CLIENT_CLUSTER_DUMP -> handleClusterDump(request);
            case CLIENT_SET_BALANCE -> handleSetBalance(request);
            case CLIENT_SET_DELAY -> handleSetDelay(request);
            case CLIENT_ARM_CRASH -> handleArmCrash(request);
            case CLIENT_SET_RPC_TIMEOUT -> handleSetRpcTimeout(request);
            case CLIENT_SET_RPC_RETRIES -> handleSetRpcRetries(request);
            case CLIENT_COMPACT_WAL -> handleCompactWal(request);
            case CLIENT_STATS -> handleStats(request);
            case CLIENT_SET_BLOCKED_THRESHOLD -> handleSetBlockedThreshold(request);
            case STATUS_QUERY -> handleStatusQuery(request);
            default -> JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        };
    }

    private Message handleTransfer(Message request) {
        if (request.fromAccount == null || request.toAccount == null || request.amount == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        if (participants.isEmpty()) {
            return JsonUtil.error(request.requestId, ErrorCode.NO_AVAILABLE_NODES);
        }
        if (request.amount < 0) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        ParticipantInfo debitNode = shardForAccount(request.fromAccount);
        ParticipantInfo creditNode = shardForAccount(request.toAccount);
        if (debitNode == null || creditNode == null) {
            return JsonUtil.error(request.requestId, ErrorCode.NO_AVAILABLE_NODES);
        }
        if (debitNode.id.equals(creditNode.id)) {
            Message localTransfer = new Message();
            localTransfer.requestId = request.requestId;
            localTransfer.type = MessageType.CLIENT_LOCAL_TRANSFER.name();
            localTransfer.fromAccount = request.fromAccount;
            localTransfer.toAccount = request.toAccount;
            localTransfer.amount = request.amount;
            Message response = sendWithRetries(debitNode, localTransfer);
            if (response == null) {
                return JsonUtil.error(request.requestId, ErrorCode.NODE_UNAVAILABLE);
            }
            if (response.status == null || !Status.OK.name().equals(response.status)) {
                return response;
            }
            Map<String, String> data = new LinkedHashMap<>();
            data.put("node", debitNode.id);
            response.data = data;
            return response;
        }

        String txId = UUID.randomUUID().toString();
        List<PlanEntry> plan = List.of(
                new PlanEntry(debitNode.id, "DEBIT " + request.fromAccount + " " + request.amount),
                new PlanEntry(creditNode.id, "CREDIT " + request.toAccount + " " + request.amount)
        );

        try {
            wal.append(JsonUtil.writeObject(Map.of(
                    "txId", txId,
                    "event", "BEGIN",
                    "plan", plan
            )));
        } catch (IOException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
        }
        plans.put(txId, plan);
        states.put(txId, "BEGUN");
        applyHook(HOOK_AFTER_BEGIN);

        boolean voteCommit = collectPrepareVotes(request.requestId, txId, plan);

        applyHook(HOOK_BEFORE_DECISION);
        String decision = voteCommit ? "COMMIT" : "ABORT";
        try {
            wal.append(JsonUtil.writeObject(Map.of(
                    "txId", txId,
                    "event", "DECISION",
                    "decision", decision
            )));
        } catch (IOException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
        }
        states.put(txId, voteCommit ? "DECIDED_COMMIT" : "DECIDED_ABORT");
        applyHook(HOOK_AFTER_DECISION);

        startDecisionDelivery(txId, plan, decision, request.requestId);

        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.value = decision;
        response.txId = txId;
        Map<String, String> data = new LinkedHashMap<>();
        data.put("debitNode", debitNode.id);
        data.put("creditNode", creditNode.id);
        response.data = data;
        return response;
    }

    private Message handleBalance(Message request) {
        if (request.account == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        ParticipantInfo node = shardForAccount(request.account);
        if (node == null) return JsonUtil.error(request.requestId, ErrorCode.NO_AVAILABLE_NODES);
        Message query = new Message();
        query.requestId = request.requestId;
        query.type = MessageType.CLIENT_BALANCE.name();
        query.account = request.account;
        Message response = sendWithRetries(node, query);
        return response == null ? JsonUtil.error(request.requestId, ErrorCode.NODE_UNAVAILABLE) : response;
    }

    private Message handleSetBalance(Message request) {
        if (request.account == null || request.amount == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        ParticipantInfo node = shardForAccount(request.account);
        if (node == null) return JsonUtil.error(request.requestId, ErrorCode.NO_AVAILABLE_NODES);
        Message msg = new Message();
        msg.requestId = request.requestId;
        msg.type = MessageType.CLIENT_SET_BALANCE.name();
        msg.account = request.account;
        msg.amount = request.amount;
        Message response = sendWithRetries(node, msg);
        return response == null ? JsonUtil.error(request.requestId, ErrorCode.NODE_UNAVAILABLE) : response;
    }

    private Message handleClusterDump(Message request) {
        Map<String, String> data = new LinkedHashMap<>();
        for (ParticipantInfo p : participants.values()) {
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.SHARD_DUMP.name();
            Message response = sendWithRetries(p, msg);
            if (response != null && response.data != null) {
                for (Map.Entry<String, String> e : response.data.entrySet()) {
                    data.put(p.id + ":" + e.getKey(), e.getValue());
                }
            }
        }
        return okData(request.requestId, data);
    }

    private Message handleListTx(Message request) {
        Map<String, String> data = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : states.entrySet()) {
            data.put(entry.getKey(), entry.getValue());
        }
        return okData(request.requestId, data);
    }

    private Message handleTxLog(Message request) {
        if (request.nodeId != null) {
            ParticipantInfo participant = participants.get(request.nodeId);
            if (participant == null) return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_TX_LOG.name();
            return sendWithRetries(participant, msg);
        }
        try {
            List<String> lines = wal.readAll();
            Map<String, String> data = new LinkedHashMap<>();
            for (int i = 0; i < lines.size(); i++) {
                data.put(Integer.toString(i + 1), lines.get(i));
            }
            return okData(request.requestId, data);
        } catch (IOException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
        }
    }

    private Message handleSetDelay(Message request) {
        if (request.hook == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        if (request.nodeId != null) {
            ParticipantInfo participant = participants.get(request.nodeId);
            if (participant == null) return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_SET_DELAY.name();
            msg.hook = request.hook;
            msg.delayMs = request.delayMs;
            return sendWithRetries(participant, msg);
        }
        if (request.delayMs == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        delayHooks.put(request.hook, request.delayMs);
        return ok(request.requestId, "delay set");
    }

    private Message handleArmCrash(Message request) {
        if (request.hook == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        if (request.nodeId != null) {
            ParticipantInfo participant = participants.get(request.nodeId);
            if (participant == null) return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_ARM_CRASH.name();
            msg.hook = request.hook;
            return sendWithRetries(participant, msg);
        }
        if ("off".equalsIgnoreCase(request.hook) || "clear".equalsIgnoreCase(request.hook)) {
            crashHook = null;
            return ok(request.requestId, "crash cleared");
        }
        crashHook = request.hook;
        return ok(request.requestId, "crash armed");
    }

    private Message handleSetRpcTimeout(Message request) {
        if (request.rpcTimeoutMs == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        rpcTimeoutMs = request.rpcTimeoutMs;
        return ok(request.requestId, "rpc timeout set");
    }

    private Message handleSetRpcRetries(Message request) {
        if (request.rpcRetries == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        rpcRetries = request.rpcRetries;
        return ok(request.requestId, "rpc retries set");
    }

    private Message handleCompactWal(Message request) {
        if (request.nodeId != null) {
            ParticipantInfo participant = participants.get(request.nodeId);
            if (participant == null) return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_COMPACT_WAL.name();
            return sendWithRetries(participant, msg);
        }
        try {
            compactWal();
            return ok(request.requestId, "wal compacted");
        } catch (IOException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
        }
    }

    private Message handleStats(Message request) {
        long blockedTotal = 0;
        long totalTotal = 0;
        Map<String, String> data = new LinkedHashMap<>();
        for (ParticipantInfo participant : participants.values()) {
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_STATS.name();
            Message response = sendWithRetries(participant, msg);
            if (response == null) {
                data.put(participant.id, "unavailable");
                continue;
            }
            blockedTotal += response.blockedTxCount == null ? 0 : response.blockedTxCount;
            totalTotal += response.totalTxCount == null ? 0 : response.totalTxCount;
            data.put(participant.id, "blocked=" + response.blockedTxCount + ",total=" + response.totalTxCount
                    + ",thresholdMs=" + response.blockedThresholdMs + ",replayMs=" + response.walReplayMs);
        }
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.blockedTxCount = blockedTotal;
        response.totalTxCount = totalTotal;
        response.data = data;
        return response;
    }

    private Message handleSetBlockedThreshold(Message request) {
        if (request.blockedThresholdMs == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        if (request.nodeId != null) {
            ParticipantInfo participant = participants.get(request.nodeId);
            if (participant == null) return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_SET_BLOCKED_THRESHOLD.name();
            msg.blockedThresholdMs = request.blockedThresholdMs;
            return sendWithRetries(participant, msg);
        }
        for (ParticipantInfo participant : participants.values()) {
            Message msg = new Message();
            msg.requestId = request.requestId;
            msg.type = MessageType.CLIENT_SET_BLOCKED_THRESHOLD.name();
            msg.blockedThresholdMs = request.blockedThresholdMs;
            sendWithRetries(participant, msg);
        }
        return ok(request.requestId, "blocked threshold set");
    }

    private Message handleStatusQuery(Message request) {
        Message response = new Message();
        response.requestId = request.requestId;
        response.type = MessageType.STATUS_RESPONSE.name();
        response.status = Status.OK.name();
        String txId = request.txId;
        String state = states.get(txId);
        if (state == null) {
            response.decision = "UNKNOWN";
        } else if ("DECIDED_COMMIT".equals(state)) {
            response.decision = "COMMIT";
        } else if ("DECIDED_ABORT".equals(state)) {
            response.decision = "ABORT";
        } else {
            response.decision = "UNKNOWN";
        }
        return response;
    }

    private void recover() throws IOException {
        Map<String, List<PlanEntry>> recoveredPlans = new HashMap<>();
        Map<String, String> decisions = new HashMap<>();

        for (String line : wal.readAll()) {
            try {
                Map<String, Object> m = mapper.readValue(line, new TypeReference<Map<String, Object>>() {});
                String txId = (String) m.get("txId");
                String event = (String) m.get("event");
                if (txId == null || event == null) continue;
                if ("BEGIN".equals(event)) {
                    recoveredPlans.put(txId, parsePlan(m.get("plan")));
                } else if ("DECISION".equals(event)) {
                    String decision = (String) m.get("decision");
                    decisions.put(txId, decision);
                }
            } catch (Exception e) {
                throw new IOException("cannot replay coordinator WAL line: " + line, e);
            }
        }

        for (Map.Entry<String, List<PlanEntry>> entry : recoveredPlans.entrySet()) {
            String txId = entry.getKey();
            List<PlanEntry> plan = entry.getValue();
            plans.put(txId, plan);
            if (!decisions.containsKey(txId)) {
                String decision = "ABORT";
                try {
                    wal.append(JsonUtil.writeObject(Map.of(
                            "txId", txId,
                            "event", "DECISION",
                            "decision", decision
                    )));
                } catch (IOException e) {
                    continue;
                }
                states.put(txId, "DECIDED_ABORT");
                startDecisionDelivery(txId, plan, decision, "recovery-" + txId);
            } else {
                String decision = decisions.get(txId);
                if ("COMMIT".equals(decision)) {
                    states.put(txId, "DECIDED_COMMIT");
                } else {
                    states.put(txId, "DECIDED_ABORT");
                }
                startDecisionDelivery(txId, plan, decision, "recovery-" + txId);
            }
        }
    }

    private boolean collectPrepareVotes(String requestId, String txId, List<PlanEntry> plan) {
        List<CompletableFuture<Boolean>> votes = new ArrayList<>();
        for (PlanEntry entry : plan) {
            ParticipantInfo participant = participants.get(entry.nodeId);
            if (participant == null) {
                votes.add(CompletableFuture.completedFuture(false));
                continue;
            }
            Message prepare = new Message();
            prepare.requestId = requestId;
            prepare.type = MessageType.PREPARE.name();
            prepare.txId = txId;
            prepare.operation = entry.operation;
            votes.add(CompletableFuture.supplyAsync(() -> {
                Message response = sendWithRetries(participant, prepare);
                return response != null
                        && Status.OK.name().equals(response.status)
                        && "COMMIT".equalsIgnoreCase(response.vote);
            }, rpcPool));
        }

        boolean allCommit = true;
        for (CompletableFuture<Boolean> vote : votes) {
            allCommit &= vote.join();
        }
        return allCommit;
    }

    private void startDecisionDelivery(String txId, List<PlanEntry> plan, String decision, String requestId) {
        Set<String> remaining = sendDecisionRound(txId, plan, decision, requestId, null);
        if (remaining.isEmpty()) {
            return;
        }

        String deliveryKey = txId + ":" + decision;
        if (!activeDecisionDeliveries.add(deliveryKey)) {
            return;
        }

        phase2Pool.submit(() -> {
            Set<String> pending = remaining;
            try {
                while (!pending.isEmpty()) {
                    sleepBeforeRetry();
                    pending = sendDecisionRound(txId, plan, decision, "phase2-" + txId, pending);
                }
            } finally {
                activeDecisionDeliveries.remove(deliveryKey);
            }
        });
    }

    private Set<String> sendDecisionRound(String txId, List<PlanEntry> plan, String decision, String requestId, Set<String> onlyNodes) {
        Set<String> remaining = new HashSet<>();
        Message msg = new Message();
        msg.requestId = requestId;
        msg.type = "COMMIT".equals(decision) ? MessageType.COMMIT.name() : MessageType.ABORT.name();
        msg.txId = txId;
        String expectedKind = "COMMIT".equals(decision) ? "COMMITTED" : "ABORTED";
        for (PlanEntry entry : plan) {
            if (onlyNodes != null && !onlyNodes.contains(entry.nodeId)) {
                continue;
            }
            ParticipantInfo participant = participants.get(entry.nodeId);
            if (participant == null) {
                remaining.add(entry.nodeId);
                continue;
            }
            Message response = sendWithRetries(participant, msg);
            if (response == null
                    || !MessageType.ACK.name().equals(response.type)
                    || !Status.OK.name().equals(response.status)
                    || !expectedKind.equals(response.kind)) {
                remaining.add(entry.nodeId);
            }
        }
        return remaining;
    }

    private void sleepBeforeRetry() {
        try {
            Thread.sleep(Math.max(100L, rpcTimeoutMs));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void compactWal() throws IOException {
        Map<String, List<PlanEntry>> begins = new HashMap<>();
        Map<String, String> decisions = new HashMap<>();

        for (String line : wal.readAll()) {
            try {
                Map<String, Object> m = mapper.readValue(line, new TypeReference<Map<String, Object>>() {});
                String txId = (String) m.get("txId");
                String event = (String) m.get("event");
                if (txId == null || event == null) continue;
                if ("BEGIN".equals(event)) {
                    begins.put(txId, parsePlan(m.get("plan")));
                } else if ("DECISION".equals(event)) {
                    decisions.put(txId, (String) m.get("decision"));
                }
            } catch (Exception ignored) {
            }
        }

        Path temp = walPath.resolveSibling("wal.log.compact");
        try (BufferedWriter writer = java.nio.file.Files.newBufferedWriter(temp)) {
            for (Map.Entry<String, List<PlanEntry>> entry : begins.entrySet()) {
                if (decisions.containsKey(entry.getKey())) {
                    continue;
                }
                writer.write(JsonUtil.writeObject(Map.of(
                        "txId", entry.getKey(),
                        "event", "BEGIN",
                        "plan", entry.getValue()
                )));
                writer.write("\n");
            }
        }
        java.nio.file.Files.move(temp, walPath, java.nio.file.StandardCopyOption.ATOMIC_MOVE, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private List<PlanEntry> parsePlan(Object rawPlan) {
        if (rawPlan == null) {
            return List.of();
        }
        List<PlanEntry> plan = mapper.convertValue(rawPlan, new TypeReference<List<PlanEntry>>() {});
        return plan.stream()
                .filter(entry -> entry.nodeId != null && entry.operation != null)
                .toList();
    }

    private void applyHook(String hook) {
        Long delay = delayHooks.get(hook);
        if (delay != null && delay > 0) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        if (hook.equals(crashHook)) {
            System.err.printf("[%s] [Coordinator] Crash hook triggered: %s%n", Instant.now(), hook);
            System.exit(2);
        }
    }

    private Message sendWithRetries(ParticipantInfo participant, Message request) {
        for (int i = 0; i <= rpcRetries; i++) {
            Message response = sendOnce(participant, request);
            if (response != null) {
                return response;
            }
        }
        return null;
    }

    private Message sendOnce(ParticipantInfo participant, Message request) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(participant.host, participant.port), rpcTimeoutMs);
            socket.setSoTimeout(rpcTimeoutMs);
            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            writer.write(JsonUtil.writeMessage(request));
            writer.write("\n");
            writer.flush();
            String responseLine = reader.readLine();
            if (responseLine == null) return null;
            return JsonUtil.readMessage(responseLine);
        } catch (IOException e) {
            return null;
        }
    }

    private ParticipantInfo shardForAccount(String account) {
        List<ParticipantInfo> list = new ArrayList<>(participants.values());
        if (list.isEmpty()) return null;
        list.sort((a, b) -> a.id.compareTo(b.id));
        int idx = Math.abs(account.hashCode()) % list.size();
        return list.get(idx);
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

    private static List<ParticipantInfo> parseParticipants(String participantsArg) {
        if (participantsArg == null || participantsArg.isBlank()) return List.of();
        List<ParticipantInfo> out = new ArrayList<>();
        String[] entries = participantsArg.split(",");
        for (String entry : entries) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) continue;
            String[] parts = trimmed.split("=");
            if (parts.length != 2) continue;
            String id = parts[0].trim();
            String[] hostPort = parts[1].split(":");
            if (hostPort.length != 2) continue;
            String host = hostPort[0].trim();
            int port = Integer.parseInt(hostPort[1].trim());
            out.add(new ParticipantInfo(id, host, port));
        }
        return out;
    }

    private static class ParticipantInfo {
        final String id;
        final String host;
        final int port;

        ParticipantInfo(String id, String host, int port) {
            this.id = id;
            this.host = host;
            this.port = port;
        }
    }

    private static class PlanEntry {
        public String nodeId;
        public String operation;

        PlanEntry() {
        }

        PlanEntry(String nodeId, String operation) {
            this.nodeId = nodeId;
            this.operation = operation;
        }
    }
}
