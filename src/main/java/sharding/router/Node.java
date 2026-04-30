package sharding.router;

import java.util.concurrent.atomic.AtomicBoolean;

public class Node {
    public final String id;
    public final String host;
    public final int port;
    private final AtomicBoolean alive = new AtomicBoolean(true);

    public Node(String id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
    }

    public boolean isAlive() {
        return alive.get();
    }

    public void setAlive(boolean value) {
        alive.set(value);
    }
}

