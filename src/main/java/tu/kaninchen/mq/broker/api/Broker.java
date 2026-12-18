package tu.kaninchen.mq.broker.api;

import tu.kaninchen.mq.broker.core.exchange.ExchangeType;
import tu.kaninchen.mq.broker.model.BrokerResourceName;
import tu.kaninchen.mq.broker.model.SessionId;
import tu.kaninchen.mq.broker.model.SubscriptionId;

import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * Asynchroniczne operacje rdzenia. Metody mogą być wywoływane równolegle z wielu
 * połączeń i zwracają wynik przyszłej operacji przed rozpoczęciem pracy blokującej.
 */
public interface Broker {
    CompletionStage<Void> declareQueue(BrokerResourceName queue);
    CompletionStage<Void> removeQueue(BrokerResourceName queue);
    CompletionStage<Void> declareExchange(BrokerResourceName exchange, ExchangeType type);
    CompletionStage<Void> removeExchange(BrokerResourceName exchange);
    CompletionStage<Void> bind(BrokerResourceName exchange, BrokerResourceName queue, String bindingKey);
    CompletionStage<PublishResult> publish(BrokerResourceName exchange, String routingKey, byte[] body);
    CompletionStage<Void> subscribe(SessionId sessionId, SubscriptionId subscriptionId, BrokerResourceName queue, int prefetch, Consumer<Delivery> onDelivery);
    CompletionStage<Void> ack(SessionId sessionId, long deliveryTag);
    CompletionStage<Void> nack(SessionId sessionId, long deliveryTag, boolean requeue);
    CompletionStage<Void> closeSession(SessionId sessionId);
}
