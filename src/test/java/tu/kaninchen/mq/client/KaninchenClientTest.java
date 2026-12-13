package tu.kaninchen.mq.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tu.kaninchen.mq.broker.api.Broker;
import tu.kaninchen.mq.broker.api.PublishResult;
import tu.kaninchen.mq.server.BrokerServer;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 10, unit = TimeUnit.SECONDS)
class KaninchenClientTest {
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Test
    void correlatesOutOfOrderResponsesAndEncodesPublishBody() throws Exception {
        try (ServerSocket listener = new ServerSocket(0);
             KaninchenClient client = KaninchenClient.connect("localhost", listener.getLocalPort());
             Socket peer = listener.accept()) {
            peer.setSoTimeout(2000);
            BufferedReader input = reader(peer);
            BufferedWriter output = writer(peer);

            CompletableFuture<Void> ping = client.ping().toCompletableFuture();
            CompletableFuture<Void> declare = client.declareExchange("orders", ExchangeType.DIRECT).toCompletableFuture();
            CompletableFuture<PublishReceipt> publish = client.publish("orders", "created", new byte[]{0, (byte) 255})
                    .toCompletableFuture();

            JsonNode pingFrame = JSON.readTree(input.readLine());
            JsonNode declareFrame = JSON.readTree(input.readLine());
            JsonNode publishFrame = JSON.readTree(input.readLine());
            assertEquals("PING", pingFrame.path("type").asString());
            assertEquals("DECLARE_EXCHANGE", declareFrame.path("type").asString());
            assertEquals("orders", declareFrame.path("exchange").asString());
            assertEquals("DIRECT", declareFrame.path("exchangeType").asString());
            assertEquals("PUBLISH", publishFrame.path("type").asString());
            assertArrayEquals(new byte[]{0, (byte) 255},
                    Base64.getDecoder().decode(publishFrame.path("bodyBase64").asString()));

            reply(output, "{\"type\":\"OK\",\"requestId\":\"%s\",\"routedQueues\":2}"
                    .formatted(publishFrame.path("requestId").asString()));
            reply(output, "{\"type\":\"PONG\",\"requestId\":\"%s\"}"
                    .formatted(pingFrame.path("requestId").asString()));
            reply(output, "{\"type\":\"OK\",\"requestId\":\"%s\"}"
                    .formatted(declareFrame.path("requestId").asString()));

            assertEquals(new PublishReceipt(2), publish.get(2, TimeUnit.SECONDS));
            ping.get(2, TimeUnit.SECONDS);
            declare.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void reportsBrokerErrorsAndKeepsConnectionUsable() throws Exception {
        try (ServerSocket listener = new ServerSocket(0);
             KaninchenClient client = KaninchenClient.connect("localhost", listener.getLocalPort());
             Socket peer = listener.accept()) {
            peer.setSoTimeout(2000);
            BufferedReader input = reader(peer);
            BufferedWriter output = writer(peer);

            CompletableFuture<Void> declaration = client.declareQueue("orders").toCompletableFuture();
            JsonNode request = JSON.readTree(input.readLine());
            reply(output, "{\"type\":\"ERROR\",\"requestId\":\"%s\",\"code\":\"QUEUE_IN_USE\"}"
                    .formatted(request.path("requestId").asString()));
            CompletionException failure = assertThrows(CompletionException.class, declaration::join);
            BrokerErrorException error = assertInstanceOf(BrokerErrorException.class, failure.getCause());
            assertEquals("QUEUE_IN_USE", error.code());

            CompletableFuture<Void> ping = client.ping().toCompletableFuture();
            JsonNode pingFrame = JSON.readTree(input.readLine());
            reply(output, "{\"type\":\"PONG\",\"requestId\":\"%s\"}"
                    .formatted(pingFrame.path("requestId").asString()));
            ping.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void timesOutOneRequestWithoutLosingLaterReplies() throws Exception {
        try (ServerSocket listener = new ServerSocket(0);
             KaninchenClient client = KaninchenClient.connect("localhost", listener.getLocalPort(),
                     Duration.ofSeconds(2), Duration.ofMillis(500));
             Socket peer = listener.accept()) {
            peer.setSoTimeout(2000);
            BufferedReader input = reader(peer);
            BufferedWriter output = writer(peer);

            CompletableFuture<Void> declaration = client.declareQueue("orders").toCompletableFuture();
            JsonNode first = JSON.readTree(input.readLine());
            CompletionException failure = assertThrows(CompletionException.class, declaration::join);
            assertInstanceOf(TimeoutException.class, failure.getCause());
            reply(output, "{\"type\":\"OK\",\"requestId\":\"%s\"}"
                    .formatted(first.path("requestId").asString()));

            CompletableFuture<Void> ping = client.ping().toCompletableFuture();
            JsonNode second = JSON.readTree(input.readLine());
            reply(output, "{\"type\":\"PONG\",\"requestId\":\"%s\"}"
                    .formatted(second.path("requestId").asString()));
            ping.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void closesPendingRequests() throws Exception {
        try (ServerSocket listener = new ServerSocket(0);
             KaninchenClient client = KaninchenClient.connect("localhost", listener.getLocalPort());
             Socket peer = listener.accept()) {
            peer.setSoTimeout(2000);
            CompletableFuture<Void> request = client.ping().toCompletableFuture();
            reader(peer).readLine();
            client.close();
            assertTrue(request.isCompletedExceptionally());
            assertThrows(CompletionException.class, request::join);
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

    private static BufferedReader reader(Socket socket) throws Exception {
        return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
    }

    private static BufferedWriter writer(Socket socket) throws Exception {
        return new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
    }

    private static void reply(BufferedWriter output, String frame) throws Exception {
        output.write(frame);
        output.write('\n');
        output.flush();
    }
}
