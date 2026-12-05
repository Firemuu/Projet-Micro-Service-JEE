package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import com.sun.net.httpserver.HttpServer;

/** Tests de résilience : P1 communique avec un faux P2 dont on provoque les pannes. */
class PeerResilienceTest {

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final AtomicInteger calls = new AtomicInteger();
    private HttpServer fakePeer;

    @AfterEach
    void tearDown() {
        if (fakePeer != null) {
            fakePeer.stop(0);
        }
        executor.shutdownNow();
    }

    /** Démarre un faux P2 : les premiers appels échouent, et chaque réponse peut être retardée. */
    private int startPeer(int failures, int failureStatus, long delayMillis) throws IOException {
        fakePeer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        fakePeer.setExecutor(executor);
        fakePeer.createContext("/", exchange -> {
            int call = calls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
            int status = call <= failures ? failureStatus : 200;
            byte[] body = "{\"requestId\":\"r1\",\"philosopherId\":2}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        fakePeer.start();
        return fakePeer.getAddress().getPort();
    }

    private HttpPeerTransport transportTo(int port, int readTimeoutMillis) {
        ClusterProperties cluster = new ClusterProperties(
                1, "1=http://localhost:1,2=http://localhost:" + port);
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(2_000);
        factory.setReadTimeout(readTimeoutMillis);
        RestClient client = RestClient.builder().requestFactory(factory).build();
        return new HttpPeerTransport(cluster, client, executor, new TraceService(), 3, 10);
    }

    private static RequestMessage request() {
        return new RequestMessage("r1", 1, 1, List.of(1, 2));
    }

    @Test
    void slowAnswerWithinTheTimeoutSucceeds() throws Exception {
        HttpPeerTransport transport = transportTo(startPeer(0, 200, 200), 3_000);

        RequestAck ack = transport.requestPermission(2, request()).get(10, TimeUnit.SECONDS);

        assertEquals("r1", ack.requestId());
        assertEquals(1, calls.get());
    }

    @Test
    void tooSlowAnswerFailsAfterThreeAttempts() throws Exception {
        HttpPeerTransport transport = transportTo(startPeer(0, 200, 1_000), 200);

        CompletionException failure = assertThrows(CompletionException.class,
                () -> transport.requestPermission(2, request()).join());

        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals(3, calls.get());
    }

    @Test
    void unavailablePeerMakesTheRequestFail() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        HttpPeerTransport transport = transportTo(closedPort, 500);

        CompletionException failure = assertThrows(CompletionException.class,
                () -> transport.requestPermission(2, request()).join());

        assertInstanceOf(IllegalStateException.class, failure.getCause());
    }

    @Test
    void temporaryServerErrorIsRetried() throws Exception {
        HttpPeerTransport transport = transportTo(startPeer(2, 500, 0), 3_000);

        transport.requestPermission(2, request()).get(10, TimeUnit.SECONDS);

        assertEquals(3, calls.get());
    }

    @Test
    void rejectedRequestIsNotRetried() throws Exception {
        HttpPeerTransport transport = transportTo(startPeer(10, 400, 0), 3_000);

        assertThrows(CompletionException.class,
                () -> transport.requestPermission(2, request()).join());

        assertEquals(1, calls.get());
    }

    @Test
    void tokenDeliveryResumesWhenThePeerComesBack() throws Exception {
        HttpPeerTransport transport = transportTo(startPeer(5, 503, 0), 3_000);

        transport.deliverToken(2, new TokenTransfer("t1", 1, 1, 2));

        assertEquals(6, calls.get());
    }

    @Test
    void tokenDeliveryBlocksWhileThePeerStaysDown() throws Exception {
        HttpPeerTransport transport = transportTo(startPeer(Integer.MAX_VALUE, 503, 0), 3_000);

        Future<?> delivery = executor.submit(
                () -> transport.deliverToken(2, new TokenTransfer("t1", 1, 1, 2)));

        assertThrows(TimeoutException.class, () -> delivery.get(1, TimeUnit.SECONDS));
        delivery.cancel(true);
    }
}
