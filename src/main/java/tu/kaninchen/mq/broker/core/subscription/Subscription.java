package tu.kaninchen.mq.broker.core.subscription;


import tu.kaninchen.mq.broker.api.Delivery;
import tu.kaninchen.mq.broker.core.queue.Queue;
import tu.kaninchen.mq.broker.model.SessionId;
import tu.kaninchen.mq.broker.model.SubscriptionId;

import java.util.Objects;
import java.util.function.Consumer;

public class Subscription {

    private final SessionId sessionId;
    private final SubscriptionId subscriptionId;
    private final Queue queue;
    private final int prefetch;
    private final Consumer<Delivery> onDelivery;
    private int unackedCount;

    public Subscription(SessionId sessionId, SubscriptionId subscriptionId, Queue queue,
                        int prefetch, Consumer<Delivery> onDelivery) {
        this.sessionId = Objects.requireNonNull(sessionId);
        this.subscriptionId = Objects.requireNonNull(subscriptionId);
        this.queue = Objects.requireNonNull(queue);
        this.prefetch = prefetch;
        this.onDelivery = Objects.requireNonNull(onDelivery);
        this.unackedCount = 0;
    }

    public SessionId getSessionId() {
        return sessionId;
    }

    public SubscriptionId getSubscriptionId() {
        return subscriptionId;
    }

    public Queue getQueue() {
        return queue;
    }

    public int getPrefetch() {
        return prefetch;
    }

    public Consumer<Delivery> getOnDelivery() {
        return onDelivery;
    }

    public int getUnackedCount() {
        return unackedCount;
    }

    public boolean hasCapacity() {
        return unackedCount < prefetch;
    }

    public void registerDelivery() {
        if (!hasCapacity()) {
            throw new IllegalStateException("Subscription prefetch limit exceeded");
        }
        unackedCount++;
    }

    public void releaseDelivery() {
        if (unackedCount <= 0) {
            throw new IllegalStateException("No pending deliveries to release");
        }
        unackedCount--;
    }
}
