package sharding.protocol;

import java.util.List;
import java.util.Map;

public class Message {
    public String requestId;
    public String type;
    public String status;
    public String errorCode;
    public String key;
    public String value;
    public List<String> keys;
    public Map<String, String> data;

    public String nodeId;
    public String host;
    public Integer port;

    public String fromKey;
    public String toKey;
    public List<String> boundaries;
    public Integer count;
    public String strategy;
    public Integer weight;
    public Boolean force;
}
