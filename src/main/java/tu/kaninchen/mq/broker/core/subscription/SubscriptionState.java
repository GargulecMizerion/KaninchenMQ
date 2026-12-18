package tu.kaninchen.mq.broker.core.subscription;

import tu.kaninchen.mq.broker.core.queue.Queue;
import tu.kaninchen.mq.broker.model.SessionId;
import tu.kaninchen.mq.broker.model.SubscriptionId;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class SubscriptionState {

    private final Map<SessionId, Map<SubscriptionId, Subscription>> subscriptions;
    private final Map<Long, PendingDelivery> pendingDeliveries;

    public SubscriptionState() {
        this.subscriptions = new HashMap<>();
        this.pendingDeliveries = new HashMap<>();
    }

    public Optional<Subscription> addSubscription(Subscription subscription) {
        Map<SubscriptionId, Subscription> sessionSubscriptions = subscriptions.computeIfAbsent(
            subscription.getSessionId(), _ -> new HashMap<>());
        return Optional.ofNullable(sessionSubscriptions.putIfAbsent(
            subscription.getSubscriptionId(), subscription));
    }

    public Optional<Subscription> getSubscription(SessionId sessionId, SubscriptionId subscriptionId) {
        Map<SubscriptionId, Subscription> sessionSubscriptions = subscriptions.get(sessionId);
        if (sessionSubscriptions == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(sessionSubscriptions.get(subscriptionId));
    }

    public Optional<Subscription> removeSubscription(SessionId sessionId, SubscriptionId subscriptionId) {
        Map<SubscriptionId, Subscription> sessionSubscriptions = subscriptions.get(sessionId);
        if (sessionSubscriptions == null) {
            return Optional.empty();
        }
        Subscription removed = sessionSubscriptions.remove(subscriptionId);
        if (sessionSubscriptions.isEmpty()) {
            subscriptions.remove(sessionId);
        }
        return Optional.ofNullable(removed);
    }

    public List<Subscription> removeSubscriptionsForSession(SessionId sessionId) {
        Map<SubscriptionId, Subscription> removed = subscriptions.remove(sessionId);
        return removed == null ? List.of() : List.copyOf(removed.values());
    }

    public Optional<PendingDelivery> addPendingDelivery(PendingDelivery pendingDelivery) {
        return Optional.ofNullable(pendingDeliveries.putIfAbsent(
            pendingDelivery.getDeliveryTag(), pendingDelivery));
    }

    public Optional<PendingDelivery> getPendingDelivery(long deliveryTag) {
        return Optional.ofNullable(pendingDeliveries.get(deliveryTag));
    }

    public Optional<PendingDelivery> removePendingDelivery(long deliveryTag) {
        return Optional.ofNullable(pendingDeliveries.remove(deliveryTag));
    }

    public List<PendingDelivery> getPendingDeliveriesForSession(SessionId sessionId) {
        return pendingDeliveries.values().stream()
            .filter(pending -> pending.getSubscription().getSessionId().equals(sessionId))
            .toList();
    }

    public List<Subscription> getSubscriptionsForQueue(Queue queue) {
        return subscriptions.values().stream()
            .flatMap(sessionSubscriptions -> sessionSubscriptions.values().stream())
            .filter(subscription -> subscription.getQueue() == queue)
            .toList();
    }
}
