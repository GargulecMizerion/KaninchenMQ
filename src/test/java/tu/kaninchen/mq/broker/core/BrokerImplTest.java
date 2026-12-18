package tu.kaninchen.mq.broker.core;

import org.junit.jupiter.api.Test;
import tu.kaninchen.mq.broker.core.queue.Message;
import tu.kaninchen.mq.broker.core.queue.Queue;
import tu.kaninchen.mq.broker.core.subscription.SubscriptionState;
import tu.kaninchen.mq.broker.exception.BrokerException;
import tu.kaninchen.mq.broker.model.BrokerResourceName;

import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BrokerImplTest {

    @Test
    void removingNonEmptyQueueKeepsItAvailable() {
        BrokerState brokerState = new BrokerState();
        SubscriptionState subscriptionState = new SubscriptionState();
        BrokerResourceName name = new BrokerResourceName("orders");
        Queue queue = new Queue(name);
        queue.enqueue(new Message(1, new byte[]{1}));
        brokerState.addQueue(queue);

        BrokerImpl broker = new BrokerImpl(brokerState, subscriptionState);
        CompletionException failure = assertThrows(CompletionException.class,
                () -> broker.removeQueue(name).toCompletableFuture().join());

        BrokerException cause = (BrokerException) failure.getCause();
        assertNotNull(cause);
        assertEquals(BrokerException.Code.QUEUE_IN_USE, cause.code());
        assertTrue(brokerState.getQueue(name).isPresent());
    }
}
