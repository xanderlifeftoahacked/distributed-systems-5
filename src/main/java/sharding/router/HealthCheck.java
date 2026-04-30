package sharding.router;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Instant;
import java.util.Collection;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class HealthCheck {
    private final Collection<Node> nodes;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final int timeoutMillis;

    public HealthCheck(Collection<Node> nodes, int timeoutMillis) {
        this.nodes = nodes;
        this.timeoutMillis = timeoutMillis;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkNodes, 0, 5, TimeUnit.SECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    private void checkNodes() {
        System.out.printf("[%s] [HealthCheck] Starting health check cycle%n", Instant.now());
        for (Node node : nodes) {
            System.out.printf("[%s] [HealthCheck] Probing Node %s (%s:%d)%n", Instant.now(), node.id, node.host, node.port);
            boolean alive = canConnect(node);
            boolean wasAlive = node.isAlive();
            node.setAlive(alive);

            String result = alive ? "ALIVE" : "DEAD";
            System.out.printf("[%s] [HealthCheck] Node %s -> %s%n", Instant.now(), node.id, result);

            if (alive != wasAlive) {
                String state = alive ? "recovered" : "died";
                System.out.printf("[%s] [HealthCheck] Node %s %s%n", Instant.now(), node.id, state);
            }
        }
    }

    private boolean canConnect(Node node) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(node.host, node.port), timeoutMillis);
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
