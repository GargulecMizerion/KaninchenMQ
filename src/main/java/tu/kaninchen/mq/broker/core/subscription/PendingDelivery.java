package tu.kaninchen.mq.broker.core.subscription;

import tu.kaninchen.mq.broker.core.queue.Message;
import java.util.Objects;

public class PendingDelivery {

    private final long deliveryTag;
    private final Subscription subscription;
    private final Message message;

    public PendingDelivery(long deliveryTag, Subscription subscription, Message message) {
        this.deliveryTag = deliveryTag;
        this.subscription = Objects.requireNonNull(subscription);
        this.message = Objects.requireNonNull(message);
    }

    public long getDeliveryTag() {
        return deliveryTag;
    }

    public Subscription getSubscription() {
        return subscription;
    }

    public Message getMessage() {
        return message;
    }
}
