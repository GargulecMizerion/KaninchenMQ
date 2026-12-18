package tu.kaninchen.mq.testClients;

import tu.kaninchen.mq.client.ExchangeType;
import tu.kaninchen.mq.client.KaninchenClient;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

public class Producers {
    public static void main(String[] args) throws Exception {
        try (var first = KaninchenClient.connect("localhost", 5680);
             var second = KaninchenClient.connect("localhost", 5680);
             var third = KaninchenClient.connect("localhost", 5680)) {

            first.declareExchange("events", ExchangeType.DIRECT)
                    .toCompletableFuture().join();
            first.declareQueue("orders").toCompletableFuture().join();
            first.bind("events", "orders", "created")
                    .toCompletableFuture().join();

            var one = first.publish("events", "created", bytes("od klienta 1"));
            var two = second.publish("events", "created", bytes("od klienta 2"));
            var three = third.publish("events", "created", bytes("od klienta 3"));

            CompletableFuture.allOf(
                    one.toCompletableFuture(),
                    two.toCompletableFuture(),
                    three.toCompletableFuture()
            ).join();

            System.out.println("Wysłano 3 wiadomości");
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}