package sharding.shard;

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
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ShardNode {
    private static final int DEFAULT_PORT = 9001;

    private final ConcurrentHashMap<String, String> storage = new ConcurrentHashMap<>();

    public static void main(String[] args) throws IOException {
        int port = DEFAULT_PORT;
        for (int i = 0; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            }
        }

        ShardNode node = new ShardNode();
        node.start(port);
    }

    private void start(int port) throws IOException {
        ExecutorService pool = Executors.newCachedThreadPool();
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.printf("[%s] [ShardNode:%d] Listening%n", Instant.now(), port);
            while (true) {
                Socket client = serverSocket.accept();
                pool.submit(() -> handleClient(client, port));
            }
        }
    }

    private void handleClient(Socket client, int port) {
        try (Socket socket = client;
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                System.out.printf("[%s] [ShardNode:%d] <- %s%n", Instant.now(), port, line);
                Message response = handleRequest(line);
                String responseJson = JsonUtil.writeMessage(response);
                System.out.printf("[%s] [ShardNode:%d] -> %s%n", Instant.now(), port, responseJson);
                writer.write(responseJson);
                writer.write("\n");
                writer.flush();
            }
        } catch (IOException e) {
            System.err.printf("[%s] [ShardNode] Client error: %s%n", Instant.now(), e.getMessage());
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
            type = MessageType.valueOf(request.type);
        } catch (IllegalArgumentException e) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }

        switch (type) {
            case SHARD_PUT:
                return handlePut(request);
            case SHARD_GET:
                return handleGet(request);
            case SHARD_DELETE:
                return handleDelete(request);
            case SHARD_GET_KEYS:
                return handleGetKeys(request);
            case SHARD_DUMP:
                return handleDump(request);
            default:
                return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
    }

    private Message handlePut(Message request) {
        if (request.key == null || request.value == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        storage.put(request.key, request.value);
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        return response;
    }

    private Message handleGet(Message request) {
        if (request.key == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        String value = storage.get(request.key);
        if (value == null) {
            return JsonUtil.error(request.requestId, ErrorCode.KEY_NOT_FOUND);
        }
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.value = value;
        return response;
    }

    private Message handleDelete(Message request) {
        if (request.key == null) {
            return JsonUtil.error(request.requestId, ErrorCode.BAD_REQUEST);
        }
        String removed = storage.remove(request.key);
        if (removed == null) {
            return JsonUtil.error(request.requestId, ErrorCode.KEY_NOT_FOUND);
        }
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        return response;
    }

    private Message handleGetKeys(Message request) {
        List<String> keys = new ArrayList<>(storage.keySet());
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.keys = keys;
        return response;
    }

    private Message handleDump(Message request) {
        Map<String, String> data = new HashMap<>(storage);
        Message response = new Message();
        response.requestId = request.requestId;
        response.status = Status.OK.name();
        response.data = data;
        return response;
    }
}
