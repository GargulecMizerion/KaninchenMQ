# Klient Java dla producenta

`tu.kaninchen.mq.client.KaninchenClient` obsługuje część protokołu używaną przez producenta: `PING`, deklarowanie i usuwanie kolejek oraz exchange'ów, bindingi i `PUBLISH`. Na razie klasa jest w artefakcie `kaninchen-mq`; nie ma osobnego modułu Maven dla klienta.

```java
import tu.kaninchen.mq.client.ExchangeType;
import tu.kaninchen.mq.client.KaninchenClient;

import java.nio.charset.StandardCharsets;

try (KaninchenClient client = KaninchenClient.connect("localhost", 5680)) {
    client.ping().toCompletableFuture().join();
    client.declareExchange("events", ExchangeType.DIRECT).toCompletableFuture().join();
    client.declareQueue("orders").toCompletableFuture().join();
    client.bind("events", "orders", "created").toCompletableFuture().join();

    var receipt = client.publish("events", "created", "hello".getBytes(StandardCharsets.UTF_8))
            .toCompletableFuture().join();
    System.out.println("Dostarczono do kolejek: " + receipt.routedQueues());
}
```

Każda metoda zwraca `CompletionStage`, więc wiele żądań może oczekiwać równocześnie. Klient nadaje im różne `requestId` i dopasowuje odpowiedzi także wtedy, gdy wrócą w innej kolejności. Domyślne timeouty połączenia i żądania wynoszą 5 sekund; można je ustawić przez `connect(host, port, connectTimeout, requestTimeout)`.

Błąd `ERROR` z brokera kończy żądanie wyjątkiem `BrokerErrorException`, który udostępnia `code()`. Timeout kończy je `TimeoutException`, a zerwane połączenie lub zamknięcie klienta kończy oczekujące żądania błędem I/O. Niepoprawna odpowiedź protokołu kończy połączenie `ProtocolException`. Przy użyciu `join()` te błędy są opakowane w `CompletionException`.

Klient nie obsługuje jeszcze `SUBSCRIBE`, `DELIVERY`, `ACK` ani `NACK`. Ponadto obecny `Main` uruchamia serwer bez implementacji brokera, dlatego przykład wymaga serwera z podpiętym `Broker`.
