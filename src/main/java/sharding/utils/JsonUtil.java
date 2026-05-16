package sharding.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import sharding.protocol.ErrorCode;
import sharding.protocol.Message;
import sharding.protocol.Status;

import java.io.IOException;

public final class JsonUtil {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private JsonUtil() {
    }

    public static Message readMessage(String line) throws IOException {
        return MAPPER.readValue(line, Message.class);
    }

    public static String writeMessage(Message message) throws JsonProcessingException {
        return MAPPER.writeValueAsString(message);
    }

    public static String writeObject(Object obj) throws JsonProcessingException {
        return MAPPER.writeValueAsString(obj);
    }

    public static Message error(String requestId, ErrorCode errorCode) {
        Message message = new Message();
        message.requestId = requestId;
        message.status = Status.ERROR.name();
        message.errorCode = errorCode.name();
        return message;
    }
}

