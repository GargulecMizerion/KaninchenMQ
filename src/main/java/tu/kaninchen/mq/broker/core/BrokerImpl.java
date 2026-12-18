package tu.kaninchen.mq.broker.core;

import tu.kaninchen.mq.broker.api.Broker;
import tu.kaninchen.mq.broker.api.Delivery;
import tu.kaninchen.mq.broker.api.PublishResult;
import tu.kaninchen.mq.broker.core.exchange.Binding;
import tu.kaninchen.mq.broker.core.exchange.Exchange;
import tu.kaninchen.mq.broker.core.exchange.ExchangeType;
import tu.kaninchen.mq.broker.core.queue.Message;
import tu.kaninchen.mq.broker.core.queue.Queue;
import tu.kaninchen.mq.broker.core.subscription.SubscriptionState;
import tu.kaninchen.mq.broker.exception.BrokerException;
import tu.kaninchen.mq.broker.model.BrokerResourceName;
import tu.kaninchen.mq.broker.model.SessionId;
import tu.kaninchen.mq.broker.model.SubscriptionId;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.function.Consumer;


public class BrokerImpl implements Broker {

    private final Executor brokerExecutor;
    private final BrokerState brokerState;
    private final SubscriptionState subscriptionState;
    private long nextMessageId = 1L;
    private long nextDeliveryTag = 1L;

    public BrokerImpl(BrokerState brokerState, SubscriptionState subscriptionState) {
        this.brokerExecutor = Executors.newSingleThreadExecutor();
        this.brokerState = brokerState;
        this.subscriptionState = subscriptionState;
    }

    @Override
    public CompletionStage<Void> declareQueue(BrokerResourceName queueName) {
        if (queueName == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_RESOURCE_NAME)
            );
        }
        return CompletableFuture.runAsync(
            () -> brokerState.addQueue(new Queue(queueName)),
            brokerExecutor
        );
    }

    @Override
    public CompletionStage<Void> removeQueue(BrokerResourceName queueName) {
        if (queueName == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_RESOURCE_NAME)
            );
        }
        return CompletableFuture.runAsync(() -> {
            Optional<Queue> queueOptional = brokerState.getQueue(queueName);
            if (queueOptional.isEmpty()) {
                throw new BrokerException(BrokerException.Code.QUEUE_NOT_FOUND);
            }
            Queue queue = queueOptional.get();
            if (!queue.isEmpty()) {
                throw new BrokerException(BrokerException.Code.QUEUE_IN_USE);
            }
            brokerState.removeQueue(queueName);
        }, brokerExecutor);
    }

    public CompletionStage<Void> declareExchange(BrokerResourceName exchangeName, ExchangeType type) {
        if (exchangeName == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_RESOURCE_NAME)
            );
        }
        if (type == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_EXCHANGE_TYPE)
            );
        }
        return CompletableFuture.runAsync(() -> {
            Optional<Exchange> existingExchange = brokerState.addExchange(new Exchange(exchangeName, type));
            if (existingExchange.isPresent() && existingExchange.get().getType() != type) {
                throw new BrokerException(BrokerException.Code.EXCHANGE_TYPE_MISMATCH);
            }
        }, brokerExecutor);
    }

    @Override
    public CompletionStage<Void> removeExchange(BrokerResourceName exchangeName) {
        if (exchangeName == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_RESOURCE_NAME)
            );
        }
        return CompletableFuture.runAsync(() -> {
            Optional<Exchange> removedExchange = brokerState.removeExchange(exchangeName);
            if (removedExchange.isEmpty()) {
                throw new BrokerException(BrokerException.Code.EXCHANGE_NOT_FOUND);
            }
        }, brokerExecutor);
    }

    @Override
    public CompletionStage<Void> bind(BrokerResourceName exchangeName, BrokerResourceName queueName, String bindingKey) {
        if (exchangeName == null || queueName == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_RESOURCE_NAME)
            );
        }
        if (bindingKey == null) {
            return CompletableFuture.failedFuture(
                new BrokerException(BrokerException.Code.INVALID_BINDING_KEY)
            );
        }
        return CompletableFuture.runAsync(() -> {
            Exchange exchange = brokerState.getExchange(exchangeName)
                .orElseThrow(() -> new BrokerException(BrokerException.Code.EXCHANGE_NOT_FOUND));
            Queue queue = brokerState.getQueue(queueName)
                .orElseThrow(() -> new BrokerException(BrokerException.Code.QUEUE_NOT_FOUND));
            exchange.addBinding(new Binding(bindingKey, queue));
        }, brokerExecutor);
    }

    @Override
    public CompletionStage<PublishResult> publish(BrokerResourceName exchangeName, String routingKey, byte[] body) {
        if (exchangeName == null) {
            return CompletableFuture.failedFuture(new BrokerException(BrokerException.Code.INVALID_RESOURCE_NAME));
        }
        if (routingKey == null || body == null) {
            return CompletableFuture.failedFuture(new BrokerException(BrokerException.Code.INVALID_MESSAGE));
        }
        return CompletableFuture.supplyAsync(() -> {
            Exchange exchange = brokerState.getExchange(exchangeName)
                .orElseThrow(() -> new BrokerException(BrokerException.Code.EXCHANGE_NOT_FOUND));
            Set<Queue> matchingQueues = exchange.getMatchingQueues(routingKey);
            if (matchingQueues.isEmpty()) {
                return new PublishResult(0);
            }
            Message message = new Message(nextMessageId++, body);
            matchingQueues.forEach(queue -> queue.enqueue(message));
            return new PublishResult(matchingQueues.size());
        }, brokerExecutor);
    }

    @Override
    public CompletionStage<Void> subscribe(SessionId sessionId, SubscriptionId subscriptionId, BrokerResourceName queue, int prefetch, Consumer<Delivery> onDelivery) {
        return null;
    }

    @Override
    public CompletionStage<Void> ack(SessionId sessionId, long deliveryTag) {
        return null;
    }

    @Override
    public CompletionStage<Void> nack(SessionId sessionId, long deliveryTag, boolean requeue) {
        return null;
    }

    @Override
    public CompletionStage<Void> closeSession(SessionId sessionId) {
        return null;
    }
}
