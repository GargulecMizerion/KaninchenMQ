package tu.kaninchen.mq.client;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.BufferedInputStream;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** A producer client for the newline-delimited JSON broker protocol. */
public final class KaninchenClient implements AutoCloseable {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final int MAX_FRAME_BYTES = 1024 * 1024;
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);

    private final Socket socket;
    private final InputStream input;
    private final BufferedWriter output;
    private final long requestTimeoutMillis;
    private final AtomicLong nextRequestId = new AtomicLong();
    private final ConcurrentHashMap<String, PendingRequest> pending = new ConcurrentHashMap<>();
    private final ScheduledExecutorService timeouts = Executors.newSingleThreadScheduledExecutor(
            task -> Thread.ofPlatform().daemon().name("kaninchen-client-timeouts").unstarted(task));
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object writeLock = new Object();

    private record PendingRequest(String expectedType, CompletableFuture<ObjectNode> future) {}

    private KaninchenClient(Socket socket, Duration requestTimeout) throws IOException {
        this.socket = socket;
        this.input = new BufferedInputStream(socket.getInputStream());
        this.output = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
        this.requestTimeoutMillis = positiveMillis(requestTimeout, "requestTimeout");
        Thread.ofVirtual().name("kaninchen-client-reader").start(this::readResponses);
    }

    public static KaninchenClient connect(String host, int port) throws IOException {
        return connect(host, port, DEFAULT_TIMEOUT, DEFAULT_TIMEOUT);
    }

    public static KaninchenClient connect(String host, int port, Duration connectTimeout,
                                          Duration requestTimeout) throws IOException {
        Objects.requireNonNull(host, "host");
        int connectMillis = Math.toIntExact(positiveMillis(connectTimeout, "connectTimeout"));
        positiveMillis(requestTimeout, "requestTimeout");
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), connectMillis);
            socket.setTcpNoDelay(true);
            return new KaninchenClient(socket, requestTimeout);
        } catch (IOException | RuntimeException error) {
            socket.close();
            throw error;
        }
    }

    public CompletionStage<Void> ping() {
        return request("PING", JSON.createObjectNode()).thenApply(ignored -> null);
    }

    public CompletionStage<Void> declareQueue(String queue) {
        return request("DECLARE_QUEUE", JSON.createObjectNode().put("queue", Objects.requireNonNull(queue)))
                .thenApply(ignored -> null);
    }

    public CompletionStage<Void> deleteQueue(String queue) {
        return request("DELETE_QUEUE", JSON.createObjectNode().put("queue", Objects.requireNonNull(queue)))
                .thenApply(ignored -> null);
    }

    public CompletionStage<Void> declareExchange(String exchange, ExchangeType type) {
        return request("DECLARE_EXCHANGE", JSON.createObjectNode()
                .put("exchange", Objects.requireNonNull(exchange))
                .put("exchangeType", Objects.requireNonNull(type).name())).thenApply(ignored -> null);
    }

    public CompletionStage<Void> deleteExchange(String exchange) {
        return request("DELETE_EXCHANGE", JSON.createObjectNode().put("exchange", Objects.requireNonNull(exchange)))
                .thenApply(ignored -> null);
    }

    public CompletionStage<Void> bind(String exchange, String queue, String bindingKey) {
        return request("BIND", JSON.createObjectNode()
                .put("exchange", Objects.requireNonNull(exchange))
                .put("queue", Objects.requireNonNull(queue))
                .put("bindingKey", Objects.requireNonNull(bindingKey))).thenApply(ignored -> null);
    }

    public CompletionStage<PublishReceipt> publish(String exchange, String routingKey, byte[] body) {
        return request("PUBLISH", JSON.createObjectNode()
                .put("exchange", Objects.requireNonNull(exchange))
                .put("routingKey", Objects.requireNonNull(routingKey))
                .put("bodyBase64", Base64.getEncoder().encodeToString(Objects.requireNonNull(body))))
                .thenApply(response -> {
                    JsonNode count = response.path("routedQueues");
                    if (!count.isIntegralNumber() || !count.canConvertToInt() || count.intValue() < 0) {
                        throw new ProtocolException("Invalid routedQueues in PUBLISH response");
                    }
                    return new PublishReceipt(count.intValue());
                });
    }

    private CompletableFuture<ObjectNode> request(String type, ObjectNode frame) {
        CompletableFuture<ObjectNode> result = new CompletableFuture<>();
        if (closed.get()) {
            result.completeExceptionally(new IOException("Client is closed"));
            return result;
        }
        String requestId = Long.toString(nextRequestId.incrementAndGet());
        frame.put("type", type).put("requestId", requestId);
        String encoded = JSON.writeValueAsString(frame);
        if (encoded.getBytes(StandardCharsets.UTF_8).length > MAX_FRAME_BYTES) {
            result.completeExceptionally(new IllegalArgumentException("Request exceeds 1 MiB"));
            return result;
        }
        PendingRequest request = new PendingRequest(type.equals("PING") ? "PONG" : "OK", result);
        pending.put(requestId, request);
        ScheduledFuture<?> deadline;
        try {
            deadline = timeouts.schedule(() -> {
                if (pending.remove(requestId, request)) {
                    result.completeExceptionally(new TimeoutException("Request " + requestId + " timed out"));
                }
            }, requestTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException error) {
            pending.remove(requestId, request);
            result.completeExceptionally(new IOException("Client is closed", error));
            return result;
        }
        result.whenComplete((ignored, error) -> deadline.cancel(false));

        try {
            synchronized (writeLock) {
                if (closed.get()) {
                    throw new IOException("Client is closed");
                }
                output.write(encoded);
                output.write('\n');
                output.flush();
            }
        } catch (IOException | RuntimeException error) {
            closeWithCause(error);
        }
        return result;
    }

    private void readResponses() {
        try {
            String frame;
            while ((frame = readFrame()) != null) {
                JsonNode parsed = JSON.readTree(frame);
                if (!(parsed instanceof ObjectNode response)) {
                    throw new ProtocolException("Response must be a JSON object");
                }
                String type = requiredText(response, "type");
                String requestId = requiredText(response, "requestId");
                if (!type.equals("OK") && !type.equals("PONG") && !type.equals("ERROR")) {
                    throw new ProtocolException("Unknown response type: " + type);
                }
                String errorCode = type.equals("ERROR") ? requiredText(response, "code") : null;
                PendingRequest request = pending.get(requestId);
                if (request == null) {
                    continue; // A response may arrive after its request timed out.
                }
                if (!type.equals("ERROR") && !type.equals(request.expectedType())) {
                    throw new ProtocolException("Unexpected " + type + " for request " + requestId);
                }
                if (!pending.remove(requestId, request)) {
                    continue;
                }
                if (type.equals("ERROR")) {
                    request.future().completeExceptionally(new BrokerErrorException(errorCode));
                } else {
                    request.future().complete(response);
                }
            }
            closeWithCause(new EOFException("Broker closed the connection"));
        } catch (IOException | RuntimeException error) {
            closeWithCause(error);
        }
    }

    private String readFrame() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int next;
        while ((next = input.read()) != -1) {
            if (next == '\n') {
                try {
                    return StandardCharsets.UTF_8.newDecoder()
                            .onMalformedInput(CodingErrorAction.REPORT)
                            .onUnmappableCharacter(CodingErrorAction.REPORT)
                            .decode(ByteBuffer.wrap(bytes.toByteArray())).toString();
                } catch (CharacterCodingException error) {
                    throw new ProtocolException("Response is not valid UTF-8", error);
                }
            }
            if (bytes.size() == MAX_FRAME_BYTES) {
                throw new ProtocolException("Response exceeds 1 MiB");
            }
            bytes.write(next);
        }
        if (bytes.size() != 0) {
            throw new EOFException("Broker closed in the middle of a response");
        }
        return null;
    }

    private static String requiredText(JsonNode response, String field) {
        JsonNode value = response.path(field);
        if (!value.isString() || value.asString().isBlank()) {
            throw new ProtocolException("Missing or invalid " + field + " in response");
        }
        return value.asString();
    }

    private static long positiveMillis(Duration duration, String name) {
        Objects.requireNonNull(duration, name);
        long millis = duration.toMillis();
        if (millis < 1) {
            throw new IllegalArgumentException(name + " must be at least 1 ms");
        }
        return millis;
    }

    private void closeWithCause(Throwable cause) {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // The original failure is reported to pending requests.
        }
        timeouts.shutdownNow();
        pending.forEach((requestId, request) -> {
            if (pending.remove(requestId, request)) {
                request.future().completeExceptionally(cause);
            }
        });
    }

    @Override
    public void close() {
        closeWithCause(new IOException("Client is closed"));
    }
}
