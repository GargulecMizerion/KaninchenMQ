package tu.kaninchen.mq;

import tu.kaninchen.mq.broker.core.BrokerImpl;
import tu.kaninchen.mq.broker.core.BrokerState;
import tu.kaninchen.mq.server.BrokerServer;


public class Main {

    private static final int DEFAULT_PORT = 5680;

    public static void main(String[] args) throws InterruptedException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT;

        BrokerServer server = new BrokerServer(new BrokerImpl(new BrokerState()));
        server.start(port);

        // Ctrl+C
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "shutdown-hook"));

        server.awaitTermination();
    }
}