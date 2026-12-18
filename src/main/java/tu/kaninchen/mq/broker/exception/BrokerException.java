package tu.kaninchen.mq.broker.exception;

public final class BrokerException extends RuntimeException {
    public enum Code {
        QUEUE_NOT_FOUND,
        QUEUE_IN_USE,
        INVALID_EXCHANGE_TYPE,
        EXCHANGE_NOT_FOUND,
        EXCHANGE_TYPE_MISMATCH,
        SUBSCRIPTION_EXISTS,
        INVALID_PREFETCH,
        DELIVERY_NOT_FOUND,
        INVALID_RESOURCE_NAME,
        INVALID_RESOURCE_NAME_LENGTH,
        INVALID_BINDING_KEY,
        INVALID_MESSAGE,
        INVALID_SESSION_ID,
        INVALID_SUBSCRIPTION_ID
    }

    private final Code code;

    public BrokerException(Code code) {
        super(code.name());
        this.code = code;
    }

    public BrokerException(Code code, String message) {
        super(message);
        this.code = code;
    }

    public Code code() {
        return code;
    }
}
