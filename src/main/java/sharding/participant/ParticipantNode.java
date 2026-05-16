package sharding.participant;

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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public class ParticipantNode {
    private static final int DEFAULT_PORT = 9100;

    private static final String STATE_INIT = "INIT";
    private static final String STATE_PREPARED = "PREPARED";
    private static final String STATE_COMMITTED = "COMMITTED";
    private static final String STATE_ABORTED = "ABORTED";

    private static final String HOOK_AFTER_PREPARED = "after-prepared";
    private static final String HOOK_AFTER_COMMITTED = "after-committed";

    private final String nodeId;
    private final int port;
    private final String coordHost;
    private final int coordPort;

    private final Map<String, Long> balances = new HashMap<>();
    private final Map<String, Reservation> reservations = new HashMap<>();
    private final Map<String, String> records = new HashMap<>();
    private final Map<String, String> operations = new HashMap<>();

    private final Map<String, Long> delayHooks = new ConcurrentHashMap<>();
    private volatile String crashHook;
    private final Map<String, Long> preparedAt = new HashMap<>();
    private long blockedTxCount = 0;
    private long totalTxCount = 0;
    private long blockedThresholdMs = 1000;
    private long walReplayMs = 0;
    private final Path walPath;

    private final DurableLog wal;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Object stateLock = new Object();

    public ParticipantNode(String nodeId, int port, Path dataDir, String coordHost, int coordPort) throws IOException {
        this.nodeId = nodeId;
        this.port = port;
        this.coordHost = coordHost;
        this.coordPort = coordPort;
        Path nodeDir = dataDir.resolve(nodeId);
        this.walPath = nodeDir.resolve("wal.log");
        this.wal = new FileDurableLog(walPath);
    }

    public static void main(String[] args) throws IOException {
        String id = "shardA";
        int port = DEFAULT_PORT;
        String dataDir = "data";
        String coord = "localhost:9200";

        for (int i = 0; i < args.length; i++) {
            if ("--id".equals(args[i]) && i + 1 < args.length) id = args[++i];
            if ("--port".equals(args[i]) && i + 1 < args.length) port = Integer.parseInt(args[++i]);
            if ("--data-dir".equals(args[i]) && i + 1 < args.length) dataDir = args[++i];
            if ("--coordinator".equals(args[i]) && i + 1 < args.length) coord = args[++i];
        }
        String[] parts = coord.split(":");
        String coordHost = parts[0];
        int coordPort = parts.length > 1 ? Integer.parseInt(parts[1]) : 9200;

        ParticipantNode node = new ParticipantNode(id, port, Path.of(dataDir), coordHost, coordPort);
        node.recover();
        node.start();
    }

    private void start() throws IOException {
        ExecutorService pool = Executors.newCachedThreadPool();
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.printf("[%s] [Participant:%s] Listening on %d%n", Instant.now(), nodeId, port);
            while (running.get()) {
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
                System.out.printf("[%s] [Participant:%s] <- %s%n", Instant.now(), nodeId, line);
                Message request = JsonUtil.readMessage(line);
                Message response = handleRequest(request);
                String out = JsonUtil.writeMessage(response);
                System.out.printf("[%s] [Participant:%s] -> %s%n", Instant.now(), nodeId, out);
                writer.write(out);
                writer.write("\n");
                writer.flush();
            }
        } catch (IOException e) {
            System.err.printf("[%s] [Participant:%s] Client error: %s%n", Instant.now(), nodeId, e.getMessage());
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
            case PREPARE -> handlePrepare(request);
            case COMMIT -> handleCommit(request);
            case ABORT -> handleAbort(request);
            case STATUS_QUERY -> handleStatusQuery(request);
            case SHARD_DUMP -> handleDump(request);
            case CLIENT_LOCAL_TRANSFER -> handleLocalTransfer(request);
            case CLIENT_BALANCE -> handleBalance(request);
            case CLIENT_TX_LOG -> handleTxLog(request);
            case CLIENT_SET_BALANCE -> handleSetBalance(request);
            case CLIENT_SET_DELAY -> handleSetDelay(request);
            case CLIENT_ARM_CRASH -> handleArmCrash(request);
            case CLIENT_COMPACT_WAL -> handleCompactWal(request);
            case CLIENT_STATS -> handleStats(request);
            case CLIENT_SET_BLOCKED_THRESHOLD -> handleSetBlockedThreshold(request);
            default -> JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        };
    }

    private Message handleBalance(Message request) {
        if (request.account == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        long balance;
        synchronized (stateLock) {
            balance = balances.getOrDefault(request.account, 0L);
        }
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.value = Long.toString(balance);
        return response;
    }

    private Message handleTxLog(Message request) {
        try {
            List<String> lines = wal.readAll();
            Map<String, String> data = new HashMap<>();
            for (int i = 0; i < lines.size(); i++) {
                data.put(Integer.toString(i + 1), lines.get(i));
            }
            return okData(request.requestId, data);
        } catch (IOException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
        }
    }

    private Message handleSetBalance(Message request) {
        if (request.account == null || request.amount == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        synchronized (stateLock) {
            try {
                wal.append(JsonUtil.writeObject(Map.of(
                        "event", "SET_BALANCE",
                        "account", request.account,
                        "amount", request.amount
                )));
                balances.put(request.account, request.amount);
            } catch (IOException e) {
                return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
            }
        }
        return ok(request.requestId, "balance set");
    }

    private Message handleLocalTransfer(Message request) {
        if (request.fromAccount == null || request.toAccount == null || request.amount == null || request.amount < 0) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        synchronized (stateLock) {
            long balance = balances.getOrDefault(request.fromAccount, 0L);
            if (balance < request.amount) {
                return ok(request.requestId, "ABORT");
            }
            try {
                wal.append(JsonUtil.writeObject(Map.of(
                        "event", "LOCAL_TRANSFER",
                        "fromAccount", request.fromAccount,
                        "toAccount", request.toAccount,
                        "amount", request.amount
                )));
                applyLocalTransfer(request.fromAccount, request.toAccount, request.amount);
                return ok(request.requestId, "COMMIT");
            } catch (IOException e) {
                return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
            }
        }
    }

    private Message handleSetDelay(Message request) {
        if (request.hook == null || request.delayMs == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        String normalized = normalizeHook(request.hook);
        delayHooks.put(normalized, request.delayMs);
        return ok(request.requestId, "delay set");
    }

    private Message handleArmCrash(Message request) {
        if (request.hook == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        String normalized = normalizeHook(request.hook);
        if ("off".equalsIgnoreCase(normalized) || "clear".equalsIgnoreCase(normalized)) {
            crashHook = null;
            System.out.printf("[%s] [Participant:%s] Crash hook cleared%n", Instant.now(), nodeId);
            return ok(request.requestId, "crash cleared");
        }
        crashHook = normalized;
        System.out.printf("[%s] [Participant:%s] Crash hook armed: %s%n", Instant.now(), nodeId, crashHook);
        return ok(request.requestId, "crash armed");
    }

    private Message handleDump(Message request) {
        Map<String, String> data = new HashMap<>();
        synchronized (stateLock) {
            for (Map.Entry<String, Long> e : balances.entrySet()) {
                data.put(e.getKey(), Long.toString(e.getValue()));
            }
            for (Reservation r : reservations.values()) {
                data.put("resv:" + r.txId + ":" + r.account, Long.toString(r.amount));
            }
        }
        return okData(request.requestId, data);
    }

    private Message handleStatusQuery(Message request) {
        String txId = request.txId;
        Message out = new Message();
        out.requestId = request.requestId;
        out.type = MessageType.STATUS_RESPONSE.name();
        out.status = Status.OK.name();
        String state;
        synchronized (stateLock) {
            state = records.get(txId);
        }
        if (state == null) {
            out.decision = "UNKNOWN";
        } else if (STATE_PREPARED.equals(state)) {
            out.decision = "UNKNOWN";
        } else if (STATE_COMMITTED.equals(state)) {
            out.decision = "COMMIT";
        } else if (STATE_ABORTED.equals(state)) {
            out.decision = "ABORT";
        } else {
            out.decision = "UNKNOWN";
        }
        return out;
    }

    private Message handlePrepare(Message request) {
        Message out = new Message();
        out.requestId = request.requestId;
        out.type = MessageType.VOTE.name();
        out.status = Status.OK.name();
        String txId = request.txId;
        String op = request.operation;
        if (txId == null || op == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        synchronized (stateLock) {
            String existing = records.getOrDefault(txId, STATE_INIT);
            if (STATE_PREPARED.equals(existing)) {
                applyHook(HOOK_AFTER_PREPARED);
                out.vote = "COMMIT";
                return out;
            }
            if (STATE_ABORTED.equals(existing)) {
                out.vote = "ABORT";
                return out;
            }
            if (STATE_COMMITTED.equals(existing)) {
                out.vote = "COMMIT";
                return out;
            }

            Operation operation = parseOperation(op);
            if (operation == null) {
                out.vote = "ABORT";
                return out;
            }

            boolean voteCommit = true;
            if (operation.isDebit) {
                long balance = balances.getOrDefault(operation.account, 0L);
                long activeReserved = reservations.values().stream()
                        .filter(r -> r.account.equals(operation.account))
                        .mapToLong(r -> r.amount)
                        .sum();
                if (balance - activeReserved < operation.amount) {
                    voteCommit = false;
                }
            }

            try {
                if (voteCommit) {
                    wal.append(JsonUtil.writeObject(Map.of(
                            "txId", txId,
                            "event", "PREPARED",
                            "operation", op
                    )));
                    records.put(txId, STATE_PREPARED);
                    operations.put(txId, op);
                    preparedAt.putIfAbsent(txId, System.nanoTime());
                    if (operation.isDebit) {
                        reservations.put(txId, new Reservation(txId, operation.account, operation.amount));
                    }
                    applyHook(HOOK_AFTER_PREPARED);
                    out.vote = "COMMIT";
                } else {
                    wal.append(JsonUtil.writeObject(Map.of(
                            "txId", txId,
                            "event", "ABORTED",
                            "operation", op
                    )));
                    records.put(txId, STATE_ABORTED);
                    operations.put(txId, op);
                    out.vote = "ABORT";
                }
            } catch (IOException e) {
                return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
            }
        }
        return out;
    }

    private Message handleCommit(Message request) {
        String txId = request.txId;
        Message out = new Message();
        out.requestId = request.requestId;
        out.type = MessageType.ACK.name();
        out.status = Status.OK.name();
        if (txId == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);

        synchronized (stateLock) {
            String state = records.getOrDefault(txId, STATE_INIT);
            if (STATE_COMMITTED.equals(state)) {
                applyHook(HOOK_AFTER_COMMITTED);
                out.kind = "COMMITTED";
                return out;
            }
            if (STATE_ABORTED.equals(state)) {
                return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            }
            if (!STATE_PREPARED.equals(state)) {
                out.kind = "UNKNOWN";
                return out;
            }

            String op = operations.get(txId);
            if (op == null) {
                op = loadOperationFromWal(txId);
            }
            Operation operation = parseOperation(op);
            if (operation == null) {
                out.kind = "UNKNOWN";
                return out;
            }

            try {
                if (operation.isDebit) {
                    balances.compute(operation.account, (k, v) -> (v == null ? 0L : v) - operation.amount);
                    reservations.remove(txId);
                } else {
                    balances.compute(operation.account, (k, v) -> (v == null ? 0L : v) + operation.amount);
                }
                wal.append(JsonUtil.writeObject(Map.of(
                        "txId", txId,
                        "event", "COMMITTED",
                        "operation", op
                )));
                records.put(txId, STATE_COMMITTED);
                operations.put(txId, op);
                recordCompletion(txId);
                applyHook(HOOK_AFTER_COMMITTED);
                out.kind = "COMMITTED";
                return out;
            } catch (IOException e) {
                return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
            }
        }
    }

    private Message handleAbort(Message request) {
        String txId = request.txId;
        Message out = new Message();
        out.requestId = request.requestId;
        out.type = MessageType.ACK.name();
        out.status = Status.OK.name();
        if (txId == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);

        synchronized (stateLock) {
            String state = records.getOrDefault(txId, STATE_INIT);
            if (STATE_ABORTED.equals(state)) {
                out.kind = "ABORTED";
                return out;
            }
            if (STATE_COMMITTED.equals(state)) {
                return JsonUtil.error(request.requestId, ErrorCode.INVALID_CONFIG);
            }
            if (STATE_INIT.equals(state)) {
                String op = operations.get(txId);
                if (op == null) {
                    op = loadOperationFromWal(txId);
                }
                try {
                    wal.append(JsonUtil.writeObject(Map.of(
                            "txId", txId,
                            "event", "ABORTED",
                            "operation", op == null ? "" : op
                    )));
                    records.put(txId, STATE_ABORTED);
                    out.kind = "ABORTED";
                    return out;
                } catch (IOException e) {
                    return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
                }
            }
            if (!STATE_PREPARED.equals(state)) {
                out.kind = "UNKNOWN";
                return out;
            }

            String op = operations.get(txId);
            if (op == null) {
                op = loadOperationFromWal(txId);
            }
            if (op == null) op = "";
            try {
                wal.append(JsonUtil.writeObject(Map.of(
                        "txId", txId,
                        "event", "ABORTED",
                        "operation", op
                )));
                reservations.remove(txId);
                records.put(txId, STATE_ABORTED);
                operations.put(txId, op);
                recordCompletion(txId);
                out.kind = "ABORTED";
                return out;
            } catch (IOException e) {
                return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
            }
        }
    }

    private void recover() throws IOException {
        long start = System.nanoTime();
        List<String> lines = wal.readAll();
        for (String line : lines) {
            try {
                Map<String, Object> m = mapper.readValue(line, new TypeReference<Map<String, Object>>() {});
                String event = (String) m.get("event");
                if (event == null) continue;
                if ("SET_BALANCE".equals(event)) {
                    String account = (String) m.get("account");
                    Object amountObj = m.get("amount");
                    if (account != null && amountObj != null) {
                        long amount = ((Number) amountObj).longValue();
                        synchronized (stateLock) {
                            balances.put(account, amount);
                        }
                    }
                    continue;
                }
                if ("LOCAL_TRANSFER".equals(event)) {
                    String fromAccount = (String) m.get("fromAccount");
                    String toAccount = (String) m.get("toAccount");
                    Object amountObj = m.get("amount");
                    if (fromAccount != null && toAccount != null && amountObj != null) {
                        long amount = ((Number) amountObj).longValue();
                        synchronized (stateLock) {
                            applyLocalTransfer(fromAccount, toAccount, amount);
                        }
                    }
                    continue;
                }
                String txId = (String) m.get("txId");
                String op = (String) m.get("operation");
                if (txId == null) continue;

                synchronized (stateLock) {
                    if ("PREPARED".equals(event)) {
                        records.put(txId, STATE_PREPARED);
                        operations.put(txId, op);
                        preparedAt.putIfAbsent(txId, System.nanoTime());
                        Operation operation = parseOperation(op);
                        if (operation != null && operation.isDebit) {
                            reservations.put(txId, new Reservation(txId, operation.account, operation.amount));
                        }
                    } else if ("COMMITTED".equals(event)) {
                        if (!STATE_COMMITTED.equals(records.get(txId))) {
                            Operation operation = parseOperation(op);
                            if (operation != null) {
                                if (operation.isDebit) {
                                    balances.compute(operation.account, (k, v) -> (v == null ? 0L : v) - operation.amount);
                                    reservations.remove(txId);
                                } else {
                                    balances.compute(operation.account, (k, v) -> (v == null ? 0L : v) + operation.amount);
                                }
                            }
                            records.put(txId, STATE_COMMITTED);
                        }
                    } else if ("ABORTED".equals(event)) {
                        reservations.remove(txId);
                        records.put(txId, STATE_ABORTED);
                    }
                }
            } catch (Exception e) {
                throw new IOException("cannot replay WAL line: " + line, e);
            }
        }
        walReplayMs = (System.nanoTime() - start) / 1_000_000L;

        for (String txId : snapshotPreparedTx()) {
            try {
                Message q = new Message();
                q.requestId = "status-" + txId;
                q.type = MessageType.STATUS_QUERY.name();
                q.txId = txId;
                Message resp = sendToCoordinator(q);
                if (resp != null && resp.decision != null) {
                    if ("COMMIT".equals(resp.decision)) {
                        Message commitMsg = new Message();
                        commitMsg.requestId = "commit-" + txId;
                        commitMsg.type = MessageType.COMMIT.name();
                        commitMsg.txId = txId;
                        handleCommit(commitMsg);
                    } else if ("ABORT".equals(resp.decision)) {
                        Message abortMsg = new Message();
                        abortMsg.requestId = "abort-" + txId;
                        abortMsg.type = MessageType.ABORT.name();
                        abortMsg.txId = txId;
                        handleAbort(abortMsg);
                    }
                }
            } catch (Exception e) {
                System.err.printf("[%s] [Participant:%s] Recovery status query failed for %s: %s%n",
                        Instant.now(), nodeId, txId, e.getMessage());
            }
        }
    }

    private List<String> snapshotPreparedTx() {
        synchronized (stateLock) {
            return records.entrySet().stream()
                    .filter(e -> STATE_PREPARED.equals(e.getValue()))
                    .map(Map.Entry::getKey)
                    .toList();
        }
    }

    private Message sendToCoordinator(Message req) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(coordHost, coordPort), 2000);
            socket.setSoTimeout(2000);
            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            writer.write(JsonUtil.writeMessage(req));
            writer.write("\n");
            writer.flush();
            String respLine = reader.readLine();
            if (respLine == null) return null;
            return JsonUtil.readMessage(respLine);
        } catch (IOException e) {
            return null;
        }
    }

    private void applyHook(String hook) {
        String normalized = normalizeHook(hook);
        Long delay = delayHooks.get(normalized);
        if (delay != null && delay > 0) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        if (crashHook != null) {
            System.out.printf("[%s] [Participant:%s] Hook=%s armed=%s%n", Instant.now(), nodeId, normalized, crashHook);
        }
        if (normalized.equals(crashHook)) {
            System.err.printf("[%s] [Participant:%s] Crash hook triggered: %s%n", Instant.now(), nodeId, normalized);
            System.exit(2);
        }
    }

    private Message handleStats(Message request) {
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.blockedTxCount = blockedTxCount;
        response.totalTxCount = totalTxCount;
        response.blockedThresholdMs = blockedThresholdMs;
        response.walReplayMs = walReplayMs;
        return response;
    }

    private Message handleSetBlockedThreshold(Message request) {
        if (request.blockedThresholdMs == null) return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        blockedThresholdMs = request.blockedThresholdMs;
        return ok(request.requestId, "blocked threshold set");
    }

    private Message handleCompactWal(Message request) {
        try {
            compactWal();
            return ok(request.requestId, "wal compacted");
        } catch (IOException e) {
            return JsonUtil.error(request.requestId, ErrorCode.INTERNAL_ERROR);
        }
    }

    private void recordCompletion(String txId) {
        Long startedAt = preparedAt.remove(txId);
        if (startedAt == null) {
            return;
        }
        totalTxCount++;
        long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
        if (elapsedMs >= blockedThresholdMs) {
            blockedTxCount++;
        }
    }

    private void compactWal() throws IOException {
        Map<String, String> preparedOps = new HashMap<>();
        Map<String, String> status = new HashMap<>();
        Map<String, Long> replayBalances = new HashMap<>();

        for (String line : wal.readAll()) {
            try {
                Map<String, Object> m = mapper.readValue(line, new TypeReference<Map<String, Object>>() {});
                String event = (String) m.get("event");
                if (event == null) continue;
                if ("SET_BALANCE".equals(event)) {
                    String account = (String) m.get("account");
                    Object amountObj = m.get("amount");
                    if (account != null && amountObj != null) {
                        replayBalances.put(account, ((Number) amountObj).longValue());
                    }
                    continue;
                }
                if ("LOCAL_TRANSFER".equals(event)) {
                    String fromAccount = (String) m.get("fromAccount");
                    String toAccount = (String) m.get("toAccount");
                    Object amountObj = m.get("amount");
                    if (fromAccount != null && toAccount != null && amountObj != null) {
                        long amount = ((Number) amountObj).longValue();
                        replayBalances.put(fromAccount, replayBalances.getOrDefault(fromAccount, 0L) - amount);
                        replayBalances.put(toAccount, replayBalances.getOrDefault(toAccount, 0L) + amount);
                    }
                    continue;
                }
                String txId = (String) m.get("txId");
                String op = (String) m.get("operation");
                if (txId == null) continue;
                if ("PREPARED".equals(event)) {
                    status.put(txId, "PREPARED");
                    preparedOps.put(txId, op);
                } else if ("COMMITTED".equals(event)) {
                    status.put(txId, "COMMITTED");
                    preparedOps.remove(txId);
                    Operation operation = parseOperation(op);
                    if (operation != null) {
                        if (operation.isDebit) {
                            replayBalances.put(operation.account, replayBalances.getOrDefault(operation.account, 0L) - operation.amount);
                        } else {
                            replayBalances.put(operation.account, replayBalances.getOrDefault(operation.account, 0L) + operation.amount);
                        }
                    }
                } else if ("ABORTED".equals(event)) {
                    status.put(txId, "ABORTED");
                    preparedOps.remove(txId);
                }
            } catch (Exception ignored) {
            }
        }

        Path temp = walPath.resolveSibling("wal.log.compact");
        try (BufferedWriter writer = java.nio.file.Files.newBufferedWriter(temp)) {
            List<String> accounts = replayBalances.keySet().stream().sorted().toList();
            for (String account : accounts) {
                writer.write(JsonUtil.writeObject(Map.of(
                        "event", "SET_BALANCE",
                        "account", account,
                        "amount", replayBalances.get(account)
                )));
                writer.write("\n");
            }
            for (Map.Entry<String, String> entry : preparedOps.entrySet()) {
                String op = entry.getValue();
                if (op == null) continue;
                writer.write(JsonUtil.writeObject(Map.of(
                        "txId", entry.getKey(),
                        "event", "PREPARED",
                        "operation", op
                )));
                writer.write("\n");
            }
        }
        java.nio.file.Files.move(temp, walPath, java.nio.file.StandardCopyOption.ATOMIC_MOVE, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private void applyLocalTransfer(String fromAccount, String toAccount, long amount) {
        balances.put(fromAccount, balances.getOrDefault(fromAccount, 0L) - amount);
        balances.put(toAccount, balances.getOrDefault(toAccount, 0L) + amount);
    }

    private Operation parseOperation(String op) {
        if (op == null) return null;
        String[] parts = op.split(" ");
        if (parts.length != 3) return null;
        String cmd = parts[0];
        String account = parts[1];
        long amount;
        try {
            amount = Long.parseLong(parts[2]);
        } catch (NumberFormatException e) {
            return null;
        }
        if (amount < 0) return null;
        boolean isDebit;
        if ("DEBIT".equalsIgnoreCase(cmd)) {
            isDebit = true;
        } else if ("CREDIT".equalsIgnoreCase(cmd)) {
            isDebit = false;
        } else {
            return null;
        }
        return new Operation(isDebit, account, amount);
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

    private String normalizeHook(String hook) {
        if (hook == null) return null;
        String normalized = hook.trim().toLowerCase();
        if ("after-commited".equals(normalized)) {
            return HOOK_AFTER_COMMITTED;
        }
        return normalized;
    }

    private String loadOperationFromWal(String txId) {
        try {
            for (String line : wal.readAll()) {
                Map<String, Object> m = mapper.readValue(line, new TypeReference<Map<String, Object>>() {});
                String lineTx = (String) m.get("txId");
                if (txId.equals(lineTx) && m.get("operation") != null) {
                    return (String) m.get("operation");
                }
            }
        } catch (IOException ignored) {
        }
        return null;
    }

    private static class Operation {
        final boolean isDebit;
        final String account;
        final long amount;

        Operation(boolean isDebit, String account, long amount) {
            this.isDebit = isDebit;
            this.account = account;
            this.amount = amount;
        }
    }
}
