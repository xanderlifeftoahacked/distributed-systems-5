package sharding.cli;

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
import java.net.Socket;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

public class CoordinatorCLI {
    private static final int DEFAULT_COORD_PORT = 9200;

    public static void main(String[] args) throws IOException {
        String host = "localhost";
        int port = DEFAULT_COORD_PORT;

        for (int i = 0; i < args.length; i++) {
            if ("--coordinator".equals(args[i]) && i + 1 < args.length) {
                String[] parts = args[++i].split(":");
                host = parts[0];
                if (parts.length > 1) {
                    port = Integer.parseInt(parts[1]);
                }
            }
        }

        new CoordinatorCLI().run(host, port);
    }

    private void run(String host, int port) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 2000);
            BufferedReader socketReader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            BufferedWriter socketWriter = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
            BufferedReader console = new BufferedReader(new InputStreamReader(System.in));

            System.out.printf("Connected to coordinator %s:%d%n", host, port);
            System.out.println("Type 'help' for commands.");

            String line;
            while ((line = console.readLine()) != null) {
                String trimmed = line.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if ("exit".equalsIgnoreCase(trimmed)) {
                    break;
                }
                if ("help".equalsIgnoreCase(trimmed)) {
                    printHelp();
                    continue;
                }

                Message request = parseCommand(trimmed);
                if (request == null) {
                    System.out.println("Bad command. Type 'help'.");
                    continue;
                }

                socketWriter.write(JsonUtil.writeMessage(request));
                socketWriter.write("\n");
                socketWriter.flush();

                String responseLine = socketReader.readLine();
                if (responseLine == null) {
                    System.out.println("Coordinator disconnected.");
                    break;
                }

                Message response = JsonUtil.readMessage(responseLine);
                renderResponse(response);
            }
        }
    }

    private Message parseCommand(String line) {
        String lower = line.toLowerCase(Locale.ROOT);

        if (lower.startsWith("transfer ")) {
            String[] parts = line.split(" ");
            if (parts.length != 4) return null;
            Long amount = parseLong(parts[3]);
            if (amount == null) return null;
            Message req = baseRequest(MessageType.CLIENT_TRANSFER);
            req.fromAccount = parts[1];
            req.toAccount = parts[2];
            req.amount = amount;
            return req;
        }
        if (lower.startsWith("balance ")) {
            String[] parts = line.split(" ");
            if (parts.length != 2) return null;
            Message req = baseRequest(MessageType.CLIENT_BALANCE);
            req.account = parts[1];
            return req;
        }
        if ("clusterdump".equals(lower)) {
            return baseRequest(MessageType.CLIENT_CLUSTER_DUMP);
        }
        if (lower.startsWith("setbalance ")) {
            String[] parts = line.split(" ");
            if (parts.length != 3) return null;
            Long amount = parseLong(parts[2]);
            if (amount == null) return null;
            Message req = baseRequest(MessageType.CLIENT_SET_BALANCE);
            req.account = parts[1];
            req.amount = amount;
            return req;
        }
        if ("listtransactions".equals(lower)) {
            return baseRequest(MessageType.CLIENT_LIST_TX);
        }
        if (lower.startsWith("txlog")) {
            String[] parts = line.split(" ");
            Message req = baseRequest(MessageType.CLIENT_TX_LOG);
            if (parts.length == 3 && "--participant".equalsIgnoreCase(parts[1])) {
                req.nodeId = parts[2];
            } else if (parts.length != 1) {
                return null;
            }
            return req;
        }
        if (lower.startsWith("setdelay ")) {
            String[] parts = line.split(" ");
            if (parts.length != 4) return null;
            Long delay = parseLong(parts[3]);
            if (delay == null) return null;
            Message req = baseRequest(MessageType.CLIENT_SET_DELAY);
            String component = parts[1];
            req.hook = parts[2];
            req.delayMs = delay;
            if (!"coord".equalsIgnoreCase(component)) {
                req.nodeId = component;
            }
            return req;
        }
        if (lower.startsWith("crashcoordinator ")) {
            String[] parts = line.split(" ");
            if (parts.length != 2) return null;
            Message req = baseRequest(MessageType.CLIENT_ARM_CRASH);
            req.hook = parts[1];
            return req;
        }
        if (lower.startsWith("crashparticipant ")) {
            String[] parts = line.split(" ");
            if (parts.length != 3) return null;
            Message req = baseRequest(MessageType.CLIENT_ARM_CRASH);
            req.nodeId = parts[1];
            req.hook = parts[2];
            return req;
        }
        if (lower.startsWith("setrpctimeout ")) {
            String[] parts = line.split(" ");
            if (parts.length != 2) return null;
            Integer timeout = parseInt(parts[1]);
            if (timeout == null) return null;
            Message req = baseRequest(MessageType.CLIENT_SET_RPC_TIMEOUT);
            req.rpcTimeoutMs = timeout;
            return req;
        }
        if (lower.startsWith("setrpcretries ")) {
            String[] parts = line.split(" ");
            if (parts.length != 2) return null;
            Integer retries = parseInt(parts[1]);
            if (retries == null) return null;
            Message req = baseRequest(MessageType.CLIENT_SET_RPC_RETRIES);
            req.rpcRetries = retries;
            return req;
        }
        if (lower.startsWith("compactwal")) {
            String[] parts = line.split(" ");
            Message req = baseRequest(MessageType.CLIENT_COMPACT_WAL);
            if (parts.length == 3 && "--participant".equalsIgnoreCase(parts[1])) {
                req.nodeId = parts[2];
            } else if (parts.length != 1) {
                return null;
            }
            return req;
        }
        if (lower.startsWith("stats")) {
            return baseRequest(MessageType.CLIENT_STATS);
        }
        if (lower.startsWith("setblockedthreshold ")) {
            String[] parts = line.split(" ");
            if (parts.length < 2) return null;
            Long threshold = parseLong(parts[1]);
            if (threshold == null) return null;
            Message req = baseRequest(MessageType.CLIENT_SET_BLOCKED_THRESHOLD);
            req.blockedThresholdMs = threshold;
            if (parts.length == 4 && "--participant".equalsIgnoreCase(parts[2])) {
                req.nodeId = parts[3];
            } else if (parts.length != 2) {
                return null;
            }
            return req;
        }

        return null;
    }

    private Long parseLong(String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private Integer parseInt(String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private Message baseRequest(MessageType type) {
        Message request = new Message();
        request.requestId = UUID.randomUUID().toString();
        request.type = type.name();
        return request;
    }

    private void renderResponse(Message response) {
        if (response == null) {
            System.out.println("Empty response.");
            return;
        }
        if (Status.OK.name().equals(response.status)) {
            if (response.txId != null) {
                System.out.println("txId=" + response.txId);
            }
            if (response.value != null) {
                System.out.println(response.value);
            }
            if (response.blockedTxCount != null || response.totalTxCount != null || response.walReplayMs != null) {
                System.out.println("blockedTxCount=" + response.blockedTxCount + " totalTxCount=" + response.totalTxCount
                        + " walReplayMs=" + response.walReplayMs);
            }
            if (response.data != null && !response.data.isEmpty()) {
                for (Map.Entry<String, String> entry : response.data.entrySet()) {
                    System.out.println(entry.getKey() + " = " + entry.getValue());
                }
            }
            if (response.value == null && (response.data == null || response.data.isEmpty()) && response.txId == null
                    && response.blockedTxCount == null && response.totalTxCount == null && response.walReplayMs == null) {
                System.out.println("OK");
            }
            return;
        }
        if (response.errorCode != null) {
            System.out.println("ERROR " + response.errorCode);
            return;
        }
        System.out.println("ERROR " + ErrorCode.BAD_REQUEST.name());
    }

    private void printHelp() {
        System.out.println("Commands:");
        System.out.println("  transfer <from> <to> <amount>");
        System.out.println("  balance <account>");
        System.out.println("  setBalance <account> <amount>");
        System.out.println("  listTransactions");
        System.out.println("  txLog [--participant <nodeId>]");
        System.out.println("  clusterDump");
        System.out.println("  setDelay <coord|nodeId> <hook> <ms>");
        System.out.println("  crashCoordinator <hook|off>");
        System.out.println("  crashParticipant <nodeId> <hook|off>");
        System.out.println("  setRpcTimeout <ms>");
        System.out.println("  setRpcRetries <n>");
        System.out.println("  compactWal [--participant <nodeId>]");
        System.out.println("  stats");
        System.out.println("  setBlockedThreshold <ms> [--participant <nodeId>]");
        System.out.println("  help");
        System.out.println("  exit");
    }
}
