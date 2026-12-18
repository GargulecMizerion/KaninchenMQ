package tu.kaninchen.mq.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tu.kaninchen.mq.broker.api.Broker;
import tu.kaninchen.mq.broker.api.PublishResult;
import tu.kaninchen.mq.server.BrokerServer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(value = 10, unit = TimeUnit.SECONDS)
class KaninchenClientIntegrationTest {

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
