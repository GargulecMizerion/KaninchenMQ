package tu.kaninchen.mq.client;

public final class BrokerErrorException extends RuntimeException {
    private final String code;

    public BrokerErrorException(String code) {
        super("Broker rejected request: " + code);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
