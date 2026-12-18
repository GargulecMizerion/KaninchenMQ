package tu.kaninchen.mq.broker.core.subscription;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tu.kaninchen.mq.broker.core.queue.Message;
import tu.kaninchen.mq.broker.core.queue.Queue;
import tu.kaninchen.mq.broker.model.BrokerResourceName;
import tu.kaninchen.mq.broker.model.SessionId;
import tu.kaninchen.mq.broker.model.SubscriptionId;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class SubscriptionStateTest {

    private SubscriptionState subscriptionState;

    @BeforeEach
    void setUp() {
        subscriptionState = new SubscriptionState();
    }

    private SessionId session(String value) {
        return new SessionId(value);
    }

    private SubscriptionId subscriptionId(String value) {
        return new SubscriptionId(value);
    }

    private Subscription createSubscription(SessionId sessionId, SubscriptionId subscriptionId) {
        Queue queue = new Queue(new BrokerResourceName("orders"));
        return createSubscription(sessionId, subscriptionId, queue);
    }

    private Subscription createSubscription(SessionId sessionId, SubscriptionId subscriptionId, Queue queue) {
        return new Subscription(sessionId, subscriptionId, queue, 5, _ -> {});
    }

    private PendingDelivery createPendingDelivery(long deliveryTag, Subscription subscription) {
        Message message = new Message(1L, new byte[]{1, 2, 3});
        return new PendingDelivery(deliveryTag, subscription, message);
    }

    // =========================
    // Subscription operations
    // =========================

    @Test
    void shouldAddSubscription() {
        // Given
        SessionId sessionId = session("session-1");
        SubscriptionId subscriptionId = subscriptionId("sub-1");
        Subscription subscription = createSubscription(sessionId, subscriptionId);

        // When
        Optional<Subscription> result = subscriptionState.addSubscription(subscription);

        // Then
        assertTrue(result.isEmpty());
        assertSame(subscription, subscriptionState.getSubscription(sessionId, subscriptionId).orElseThrow());
    }

    @Test
    void shouldNotAddDuplicateSubscriptionWithinSameSession() {
        // Given
        SessionId sessionId = session("session-1");
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        Subscription first = createSubscription(sessionId, subscriptionId);
        Subscription second = createSubscription(sessionId, subscriptionId);

        subscriptionState.addSubscription(first);

        // When
        Optional<Subscription> result = subscriptionState.addSubscription(second);

        // Then
        assertTrue(result.isPresent());
        assertSame(first, result.get());
        assertSame(first, subscriptionState.getSubscription(sessionId, subscriptionId).orElseThrow());
    }

    @Test
    void shouldAllowSameSubscriptionIdInDifferentSessions() {
        // Given
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        SessionId firstSession = session("session-1");
        SessionId secondSession = session("session-2");

        Subscription first = createSubscription(firstSession, subscriptionId);
        Subscription second = createSubscription(secondSession, subscriptionId);

        subscriptionState.addSubscription(first);

        // When
        Optional<Subscription> result = subscriptionState.addSubscription(second);

        // Then
        assertTrue(result.isEmpty());
        assertSame(first, subscriptionState.getSubscription(firstSession, subscriptionId).orElseThrow());
        assertSame(second, subscriptionState.getSubscription(secondSession, subscriptionId).orElseThrow());
    }

    @Test
    void shouldReturnEmptyWhenSubscriptionDoesNotExist() {
        // Given
        SessionId sessionId = session("session-1");
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        // When
        Optional<Subscription> result = subscriptionState.getSubscription(sessionId, subscriptionId);

        // Then
        assertTrue(result.isEmpty());
    }

    @Test
    void shouldReturnEmptyWhenSessionDoesNotExist() {
        // Given
        SessionId sessionId = session("unknown-session");
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        // When
        Optional<Subscription> result = subscriptionState.getSubscription(sessionId, subscriptionId);

        // Then
        assertTrue(result.isEmpty());
    }

    @Test
    void shouldRemoveSubscription() {
        // Given
        SessionId sessionId = session("session-1");
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        Subscription subscription = createSubscription(sessionId, subscriptionId);
        subscriptionState.addSubscription(subscription);

        // When
        Optional<Subscription> result = subscriptionState.removeSubscription(sessionId, subscriptionId);

        // Then
        assertTrue(result.isPresent());
        assertSame(subscription, result.get());
        assertTrue(subscriptionState.getSubscription(sessionId, subscriptionId).isEmpty());
    }

    @Test
    void shouldReturnEmptyWhenRemovingNonExistingSubscription() {
        // Given
        SessionId sessionId = session("session-1");
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        // When
        Optional<Subscription> result = subscriptionState.removeSubscription(sessionId, subscriptionId);

        // Then
        assertTrue(result.isEmpty());
    }

    @Test
    void shouldRemoveSessionEntryWhenLastSubscriptionIsRemoved() {
        // Given
        SessionId sessionId = session("session-1");
        SubscriptionId subscriptionId = subscriptionId("sub-1");

        Subscription subscription = createSubscription(sessionId, subscriptionId);
        subscriptionState.addSubscription(subscription);

        // When
        subscriptionState.removeSubscription(sessionId, subscriptionId);

        // Then
        assertTrue(subscriptionState.getSubscription(sessionId, subscriptionId).isEmpty());
    }

    @Test
    void shouldRemoveAllSubscriptionsForSession() {
        // Given
        SessionId firstSession = session("session-1");
        SessionId secondSession = session("session-2");

        Subscription first = createSubscription(firstSession, subscriptionId("sub-1"));
        Subscription second = createSubscription(firstSession, subscriptionId("sub-2"));
        Subscription otherSession = createSubscription(secondSession, subscriptionId("sub-1"));

        subscriptionState.addSubscription(first);
        subscriptionState.addSubscription(second);
        subscriptionState.addSubscription(otherSession);

        // When
        List<Subscription> removed = subscriptionState.removeSubscriptionsForSession(firstSession);

        // Then
        assertEquals(2, removed.size());
        assertTrue(removed.contains(first));
        assertTrue(removed.contains(second));

        assertTrue(subscriptionState.getSubscription(firstSession, subscriptionId("sub-1")).isEmpty());
        assertTrue(subscriptionState.getSubscription(firstSession, subscriptionId("sub-2")).isEmpty());
        assertTrue(subscriptionState.getSubscription(secondSession, subscriptionId("sub-1")).isPresent());
    }

    @Test
    void shouldReturnEmptyListWhenRemovingSubscriptionsForUnknownSession() {
        // Given
        SessionId sessionId = session("unknown-session");

        // When
        List<Subscription> removed = subscriptionState.removeSubscriptionsForSession(sessionId);

        // Then
        assertTrue(removed.isEmpty());
    }

    // =========================
    // getSubscriptionsForQueue
    // =========================

    @Test
    void shouldReturnAllSubscriptionsAssignedToQueue() {
        // Given
        Queue ordersQueue = new Queue(new BrokerResourceName("orders"));
        Queue paymentsQueue = new Queue(new BrokerResourceName("payments"));

        Subscription first = createSubscription(session("session-1"), subscriptionId("sub-1"), ordersQueue);
        Subscription second = createSubscription(session("session-2"), subscriptionId("sub-1"), ordersQueue);
        Subscription third = createSubscription(session("session-3"), subscriptionId("sub-1"), paymentsQueue);

        subscriptionState.addSubscription(first);
        subscriptionState.addSubscription(second);
        subscriptionState.addSubscription(third);

        // When
        List<Subscription> result = subscriptionState.getSubscriptionsForQueue(ordersQueue);

        // Then
        assertEquals(2, result.size());
        assertTrue(result.contains(first));
        assertTrue(result.contains(second));
        assertFalse(result.contains(third));
    }

    @Test
    void shouldReturnEmptyListWhenQueueHasNoSubscriptions() {
        // Given
        Queue queue = new Queue(new BrokerResourceName("orders"));

        // When
        List<Subscription> result = subscriptionState.getSubscriptionsForQueue(queue);

        // Then
        assertTrue(result.isEmpty());
    }

    @Test
    void shouldReturnSubscriptionsFromDifferentSessionsAssignedToSameQueue() {
        // Given
        Queue queue = new Queue(new BrokerResourceName("orders"));

        Subscription first = createSubscription(session("session-1"), subscriptionId("sub-1"), queue);
        Subscription second = createSubscription(session("session-2"), subscriptionId("sub-2"), queue);

        subscriptionState.addSubscription(first);
        subscriptionState.addSubscription(second);

        // When
        List<Subscription> result = subscriptionState.getSubscriptionsForQueue(queue);

        // Then
        assertEquals(2, result.size());
        assertTrue(result.contains(first));
        assertTrue(result.contains(second));
    }

    // =========================
    // PendingDelivery operations
    // =========================

    @Test
    void shouldAddPendingDelivery() {
        // Given
        Subscription subscription = createSubscription(session("session-1"), subscriptionId("sub-1"));
        PendingDelivery pendingDelivery = createPendingDelivery(1L, subscription);

        // When
        Optional<PendingDelivery> result = subscriptionState.addPendingDelivery(pendingDelivery);

        // Then
        assertTrue(result.isEmpty());
        assertSame(pendingDelivery, subscriptionState.getPendingDelivery(1L).orElseThrow());
    }

    @Test
    void shouldNotAddPendingDeliveryWithDuplicateDeliveryTag() {
        // Given
        Subscription subscription = createSubscription(session("session-1"), subscriptionId("sub-1"));

        PendingDelivery first = createPendingDelivery(1L, subscription);
        PendingDelivery second = createPendingDelivery(1L, subscription);

        subscriptionState.addPendingDelivery(first);

        // When
        Optional<PendingDelivery> result = subscriptionState.addPendingDelivery(second);

        // Then
        assertTrue(result.isPresent());
        assertSame(first, result.get());
        assertSame(first, subscriptionState.getPendingDelivery(1L).orElseThrow());
    }

    @Test
    void shouldReturnEmptyWhenPendingDeliveryDoesNotExist() {
        // Given
        long deliveryTag = 1L;

        // When
        Optional<PendingDelivery> result = subscriptionState.getPendingDelivery(deliveryTag);

        // Then
        assertTrue(result.isEmpty());
    }

    @Test
    void shouldRemovePendingDelivery() {
        // Given
        Subscription subscription = createSubscription(session("session-1"), subscriptionId("sub-1"));
        PendingDelivery pendingDelivery = createPendingDelivery(1L, subscription);

        subscriptionState.addPendingDelivery(pendingDelivery);

        // When
        Optional<PendingDelivery> result = subscriptionState.removePendingDelivery(1L);

        // Then
        assertTrue(result.isPresent());
        assertSame(pendingDelivery, result.get());
        assertTrue(subscriptionState.getPendingDelivery(1L).isEmpty());
    }

    @Test
    void shouldReturnEmptyWhenRemovingNonExistingPendingDelivery() {
        // Given
        long deliveryTag = 1L;

        // When
        Optional<PendingDelivery> result = subscriptionState.removePendingDelivery(deliveryTag);

        // Then
        assertTrue(result.isEmpty());
    }

    @Test
    void shouldReturnPendingDeliveriesForSession() {
        // Given
        SessionId firstSession = session("session-1");
        SessionId secondSession = session("session-2");

        Subscription firstSubscription = createSubscription(firstSession, subscriptionId("sub-1"));
        Subscription secondSubscription = createSubscription(firstSession, subscriptionId("sub-2"));
        Subscription otherSession = createSubscription(secondSession, subscriptionId("sub-1"));

        PendingDelivery first = createPendingDelivery(1L, firstSubscription);
        PendingDelivery second = createPendingDelivery(2L, secondSubscription);
        PendingDelivery third = createPendingDelivery(3L, otherSession);

        subscriptionState.addPendingDelivery(first);
        subscriptionState.addPendingDelivery(second);
        subscriptionState.addPendingDelivery(third);

        // When
        List<PendingDelivery> result = subscriptionState.getPendingDeliveriesForSession(firstSession);

        // Then
        assertEquals(2, result.size());
        assertTrue(result.contains(first));
        assertTrue(result.contains(second));
        assertFalse(result.contains(third));
    }

    @Test
    void shouldReturnEmptyListWhenSessionHasNoPendingDeliveries() {
        // Given
        SessionId sessionId = session("session-1");

        // When
        List<PendingDelivery> result = subscriptionState.getPendingDeliveriesForSession(sessionId);

        // Then
        assertTrue(result.isEmpty());
    }
}