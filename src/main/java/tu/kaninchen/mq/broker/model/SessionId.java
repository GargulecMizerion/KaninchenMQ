package tu.kaninchen.mq.broker.model;

import tu.kaninchen.mq.broker.exception.BrokerException;

public record SessionId(String value) {

    private static final int MAX_LENGTH = 128;

    public SessionId {
        if (value == null || value.isBlank() || value.length() > MAX_LENGTH) {
            throw new BrokerException(BrokerException.Code.INVALID_SESSION_ID);
        }
    }
}
