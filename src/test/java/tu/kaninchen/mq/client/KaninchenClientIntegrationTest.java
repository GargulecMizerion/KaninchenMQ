package tu.kaninchen.mq.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tu.kaninchen.mq.broker.api.Broker;
import tu.kaninchen.mq.broker.api.PublishResult;
import tu.kaninchen.mq.broker.core.BrokerImpl;
import tu.kaninchen.mq.broker.core.BrokerState;
import tu.kaninchen.mq.broker.model.BrokerResourceName;
import tu.kaninchen.mq.server.BrokerServer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Timeout(value = 10, unit = TimeUnit.SECONDS)
class KaninchenClientIntegrationTest {

    @Test
    void publishesThroughNettyIntoRealBrokerQueue() throws Exception {
        BrokerState state = new BrokerState();
        BrokerServer server = new BrokerServer(new BrokerImpl(state));
        int port = server.start(0);
        try (KaninchenClient client = KaninchenClient.connect("localhost", port)) {
            ExecutionException missingExchange = assertThrows(ExecutionException.class,
                    () -> client.publish("missing", "created", new byte[]{1})
                            .toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals("EXCHANGE_NOT_FOUND", ((BrokerErrorException) missingExchange.getCause()).code());

            client.declareExchange("events", ExchangeType.DIRECT).toCompletableFuture().get(2, TimeUnit.SECONDS);
            client.declareQueue("orders").toCompletableFuture().get(2, TimeUnit.SECONDS);
            client.bind("events", "orders", "created").toCompletableFuture().get(2, TimeUnit.SECONDS);

            byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
            assertEquals(new PublishReceipt(1), client.publish("events", "created", body)
                    .toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertArrayEquals(body, state.getQueue(new BrokerResourceName("orders"))
                    .orElseThrow().dequeue().orElseThrow().body());
        } finally {
            server.stop();
        }
    }

    @Test
    void talksToNettyServerForProducerCommands() throws Exception {
        AtomicReference<byte[]> publishedBody = new AtomicReference<>();
        Broker broker = (Broker) Proxy.newProxyInstance(Broker.class.getClassLoader(), new Class<?>[]{Broker.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("publish")) {
                        publishedBody.set((byte[]) args[2]);
                        return CompletableFuture.completedFuture(new PublishResult(1));
                    }
                    return CompletableFuture.completedFuture(null);
                });
        BrokerServer server = new BrokerServer(broker);
        int port = server.start(0);
        try (KaninchenClient client = KaninchenClient.connect("localhost", port)) {
            client.ping().toCompletableFuture().get(2, TimeUnit.SECONDS);
            client.declareQueue("orders").toCompletableFuture().get(2, TimeUnit.SECONDS);
            client.declareExchange("events", ExchangeType.DIRECT).toCompletableFuture().get(2, TimeUnit.SECONDS);
            client.bind("events", "orders", "created").toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(new PublishReceipt(1), client.publish("events", "created", "hello".getBytes(StandardCharsets.UTF_8))
                    .toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertArrayEquals("hello".getBytes(StandardCharsets.UTF_8), publishedBody.get());
            client.deleteQueue("orders").toCompletableFuture().get(2, TimeUnit.SECONDS);
            client.deleteExchange("events").toCompletableFuture().get(2, TimeUnit.SECONDS);
        } finally {
            server.stop();
        }
    }
}
