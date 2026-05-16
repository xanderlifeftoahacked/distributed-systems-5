package sharding.wal;

import java.io.IOException;
import java.util.List;

public interface DurableLog {
    void append(String line) throws IOException;
    List<String> readAll() throws IOException;
}

