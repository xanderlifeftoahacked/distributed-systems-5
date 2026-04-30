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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

public class CLI {
    private static final int DEFAULT_ROUTER_PORT = 8080;

    public static void main(String[] args) throws IOException {
        String routerHost = "localhost";
        int routerPort = DEFAULT_ROUTER_PORT;

        for (int i = 0; i < args.length; i++) {
            if ("--router".equals(args[i]) && i + 1 < args.length) {
                String[] parts = args[++i].split(":");
                routerHost = parts[0];
                if (parts.length > 1) {
                    routerPort = Integer.parseInt(parts[1]);
                }
            }
        }

        new CLI().run(routerHost, routerPort);
    }

    private void run(String host, int port) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 2000);
            BufferedReader socketReader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            BufferedWriter socketWriter = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
            BufferedReader console = new BufferedReader(new InputStreamReader(System.in));

            System.out.printf("Connected to router %s:%d%n", host, port);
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
                    System.out.println("Router disconnected.");
                    break;
                }

                Message response = JsonUtil.readMessage(responseLine);
                renderResponse(response);
            }
        }
    }

    private Message parseCommand(String line) {
        String lower = line.toLowerCase(Locale.ROOT);

        if (lower.startsWith("put ")) {
            String[] parts = line.split(" ", 3);
            if (parts.length < 3) {
                return null;
            }
            Message request = baseRequest(MessageType.CLIENT_PUT);
            request.key = parts[1];
            request.value = parts[2];
            return request;
        }
        if (lower.startsWith("get ")) {
            String[] parts = line.split(" ", 2);
            if (parts.length < 2) {
                return null;
            }
            Message request = baseRequest(MessageType.CLIENT_GET);
            request.key = parts[1];
            return request;
        }
        if (lower.startsWith("getrange ") || lower.startsWith("get_range ")) {
            String[] parts = line.split(" ");
            if (parts.length != 3) {
                return null;
            }
            Message request = baseRequest(MessageType.CLIENT_GET_RANGE);
            request.fromKey = parts[1];
            request.toKey = parts[2];
            return request;
        }
        if (lower.startsWith("delete ")) {
            String[] parts = line.split(" ", 2);
            if (parts.length < 2) {
                return null;
            }
            Message request = baseRequest(MessageType.CLIENT_DELETE);
            request.key = parts[1];
            return request;
        }
        if (lower.startsWith("addnode ")) {
            String[] parts = line.split(" ");
            if (parts.length != 4) {
                return null;
            }
            Message request = baseRequest(MessageType.ADD_NODE);
            request.nodeId = parts[1];
            request.host = parts[2];
            request.port = Integer.parseInt(parts[3]);
            return request;
        }
        if (lower.startsWith("removenode ")) {
            String[] parts = line.split(" ");
            if (parts.length != 2) {
                return null;
            }
            Message request = baseRequest(MessageType.REMOVE_NODE);
            request.nodeId = parts[1];
            return request;
        }
        if ("listnodes".equals(lower) || "clusterinfo".equals(lower)) {
            return baseRequest(MessageType.LIST_NODES);
        }
        if (lower.startsWith("setstrategy ")) {
            String[] parts = line.split(" ");
            if (parts.length < 2) {
                return null;
            }
            Message request = baseRequest(MessageType.SET_STRATEGY);
            request.strategy = parts[1];
            request.force = Arrays.stream(parts).anyMatch(p -> "--force".equalsIgnoreCase(p));
            return request;
        }
        if (lower.startsWith("setranges ")) {
            String[] parts = line.split(" ");
            if (parts.length < 2) {
                return null;
            }
            Message request = baseRequest(MessageType.SET_RANGES);
            request.boundaries = Arrays.asList(Arrays.copyOfRange(parts, 1, parts.length));
            return request;
        }
        if (lower.startsWith("setvnodes ")) {
            String[] parts = line.split(" ");
            if (parts.length != 2) {
                return null;
            }
            Message request = baseRequest(MessageType.SET_VNODES);
            request.count = Integer.parseInt(parts[1]);
            return request;
        }
        if (lower.startsWith("setweight ")) {
            String[] parts = line.split(" ");
            if (parts.length != 3) {
                return null;
            }
            Message request = baseRequest(MessageType.SET_WEIGHT);
            request.nodeId = parts[1];
            request.weight = Integer.parseInt(parts[2]);
            return request;
        }
        if ("migratedata".equals(lower)) {
            return baseRequest(MessageType.MIGRATE_DATA);
        }
        if ("stats".equals(lower)) {
            return baseRequest(MessageType.STATS);
        }
        if ("ringinfo".equals(lower)) {
            return baseRequest(MessageType.RING_INFO);
        }
        if (lower.startsWith("dump")) {
            String[] parts = line.split(" ");
            Message request = baseRequest(MessageType.DUMP);
            if (parts.length == 3 && "--target".equalsIgnoreCase(parts[1])) {
                request.nodeId = parts[2];
            } else if (parts.length != 1) {
                return null;
            }
            return request;
        }
        if ("clusterdump".equals(lower)) {
            return baseRequest(MessageType.DUMP);
        }
        return null;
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
            if (response.value != null) {
                System.out.println(response.value);
            }
            if (response.keys != null && !response.keys.isEmpty()) {
                System.out.println("keys=" + response.keys);
            }
            if (response.data != null && !response.data.isEmpty()) {
                for (Map.Entry<String, String> entry : response.data.entrySet()) {
                    System.out.println(entry.getKey() + " = " + entry.getValue());
                }
            }
            if (response.value == null && (response.keys == null || response.keys.isEmpty()) && (response.data == null || response.data.isEmpty())) {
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
        System.out.println("  put <key> <value>");
        System.out.println("  get <key>");
        System.out.println("  getRange <fromKey> <toKey>");
        System.out.println("  delete <key>");
        System.out.println("  addNode <id> <host> <port>");
        System.out.println("  removeNode <id>");
        System.out.println("  listNodes");
        System.out.println("  setStrategy <range|hash_mod_n|consistent_hashing> [--force]");
        System.out.println("  setRanges <b1> <b2> ...");
        System.out.println("  setVnodes <count>");
        System.out.println("  setWeight <nodeId> <weight>");
        System.out.println("  migrateData");
        System.out.println("  stats");
        System.out.println("  ringInfo");
        System.out.println("  dump [--target <nodeId>]");
        System.out.println("  clusterDump");
        System.out.println("  help");
        System.out.println("  exit");
    }
}
