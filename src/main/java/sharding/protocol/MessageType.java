package sharding.protocol;

public enum MessageType {
    CLIENT_PUT,
    CLIENT_GET,
    CLIENT_GET_RANGE,
    CLIENT_DELETE,
    SHARD_PUT,
    SHARD_GET,
    SHARD_DELETE,
    SHARD_GET_KEYS,
    SHARD_DUMP,
    ADD_NODE,
    REMOVE_NODE,
    LIST_NODES,
    SET_STRATEGY,
    SET_RANGES,
    SET_VNODES,
    SET_WEIGHT,
    MIGRATE_DATA,
    STATS,
    RING_INFO,
    DUMP,
    CLUSTER_INFO
}
