package tu.kaninchen.mq.broker.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tu.kaninchen.mq.broker.api.Broker;
import tu.kaninchen.mq.broker.api.Delivery;
import tu.kaninchen.mq.broker.api.PublishResult;
import tu.kaninchen.mq.broker.core.exchange.Binding;
import tu.kaninchen.mq.broker.core.exchange.Exchange;
import tu.kaninchen.mq.broker.core.exchange.ExchangeType;
import tu.kaninchen.mq.broker.core.queue.Message;
import tu.kaninchen.mq.broker.core.queue.Queue;
import tu.kaninchen.mq.broker.exception.BrokerException;
import tu.kaninchen.mq.broker.model.BrokerResourceName;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.function.Consumer;


public class BrokerImpl implements Broker {

    private static final Logger log = LoggerFactory.getLogger(BrokerImpl.class);
    private final Executor brokerExecutor;
    private final BrokerState brokerState;
    private long nextMessageId = 1L;

    public BrokerImpl(BrokerState brokerState) {
        this.brokerExecutor = Executors.newSingleThreadExecutor();
        this.brokerState = brokerState;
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
            log.info(new String(body));
            Message message = new Message(nextMessageId++, body);
            matchingQueues.forEach(queue -> queue.enqueue(message));
            return new PublishResult(matchingQueues.size());
        }, brokerExecutor);
    }

    @Override
    public CompletionStage<Void> subscribe(String sessionId, String subscriptionId, BrokerResourceName queue, int prefetch, Consumer<Delivery> onDelivery) {
        return null;
    }

    @Override
    public CompletionStage<Void> ack(String sessionId, long deliveryTag) {
        return null;
    }

    @Override
    public CompletionStage<Void> nack(String sessionId, long deliveryTag, boolean requeue) {
        return null;
    }

    @Override
    public CompletionStage<Void> closeSession(String sessionId) {
        return CompletableFuture.completedFuture(null);
    }
}
