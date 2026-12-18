package tu.kaninchen.mq.broker.model;

import tu.kaninchen.mq.broker.exception.BrokerException;

import java.util.regex.Pattern;

public record SubscriptionId(String value) {

    private static final Pattern VALID_PATTERN =
        Pattern.compile("^[a-zA-Z0-9._-]+$");

    private static final int MAX_LENGTH = 128;

    public SubscriptionId {
        if (value == null || value.length() > MAX_LENGTH) {
            throw new BrokerException(BrokerException.Code.INVALID_SUBSCRIPTION_ID);
        }
        if (!VALID_PATTERN.matcher(value).matches()) {
            throw new BrokerException(BrokerException.Code.INVALID_SUBSCRIPTION_ID);
        }
    }
}
