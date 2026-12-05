package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests unitaires des demandes horodatées du philosophe P2, avec un réseau simulé. */
class RicartAgrawalaServiceTest {

    private PeerTransport transport;
    private RicartAgrawalaService service;

    @BeforeEach
    void setUp() {
        ClusterProperties cluster = new ClusterProperties(
                2, "1=http://localhost:8081,2=http://localhost:8082,3=http://localhost:8083");
        transport = mock(PeerTransport.class);
        service = new RicartAgrawalaService(cluster, transport, new TraceService());
    }

    private static RequestMessage request(String id, int requesterId, long timestamp) {
        return new RequestMessage(id, requesterId, timestamp, List.of(1, 3));
    }

    @Test
    void idlePhilosopherAnswersImmediately() {
        CompletableFuture<RequestAck> answer = service.receiveRequest(request("r1", 1, 5));

        assertTrue(answer.isDone());
        assertEquals("r1", answer.join().requestId());
    }

    @Test
    void receivingARequestAdvancesTheLamportClock() {
        service.receiveRequest(request("r1", 1, 10));

        assertEquals(11, service.logicalClock());
    }

    @Test
    void defersAnswerWhileEatingThenAnswersAfterRelease() throws Exception {
        when(transport.requestPermission(anyInt(), any())).thenAnswer(call -> {
            int peerId = call.getArgument(0);
            RequestMessage sent = call.getArgument(1);
            return CompletableFuture.completedFuture(new RequestAck(sent.requestId(), peerId));
        });
        ForkLease lease = service.acquire(List.of(2, 3));

        CompletableFuture<RequestAck> answer = service.receiveRequest(request("r1", 1, 100));
        assertFalse(answer.isDone());

        lease.close();
        assertTrue(answer.isDone());
    }

    @Test
    void equalTimestampsAreOrderedByPhilosopherId() throws Exception {
        Map<Integer, CompletableFuture<RequestAck>> pending = new ConcurrentHashMap<>();
        Map<Integer, String> sentIds = new ConcurrentHashMap<>();
        CountDownLatch broadcast = new CountDownLatch(2);
        when(transport.requestPermission(anyInt(), any())).thenAnswer(call -> {
            int peerId = call.getArgument(0);
            RequestMessage sent = call.getArgument(1);
            CompletableFuture<RequestAck> future = new CompletableFuture<>();
            pending.put(peerId, future);
            sentIds.put(peerId, sent.requestId());
            broadcast.countDown();
            return future;
        });
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            // P2 demande à manger (horodatage 1) et attend les réponses.
            Future<?> meal = executor.submit(() -> {
                try (ForkLease lease = service.acquire(List.of(2, 3))) {
                    return null;
                }
            });
            assertTrue(broadcast.await(5, TimeUnit.SECONDS));

            CompletableFuture<RequestAck> toP1 = service.receiveRequest(request("p1", 1, 1));
            CompletableFuture<RequestAck> toP3 = service.receiveRequest(request("p3", 3, 1));

            assertTrue(toP1.isDone(), "P1 est prioritaire sur P2");
            assertFalse(toP3.isDone(), "P2 est prioritaire sur P3");

            pending.forEach((peerId, future) ->
                    future.complete(new RequestAck(sentIds.get(peerId), peerId)));
            meal.get(5, TimeUnit.SECONDS);
            assertTrue(toP3.isDone());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void retransmittedRequestGetsTheSameAnswer() {
        RequestMessage message = request("r1", 1, 5);

        assertSame(service.receiveRequest(message), service.receiveRequest(message));
    }

    @Test
    void cancelledRequestIsRefused() {
        service.cancelRequest("r1");

        assertTrue(service.receiveRequest(request("r1", 1, 5)).isCompletedExceptionally());
    }

    @Test
    void rejectsInvalidRequests() {
        RequestMessage sameForks = new RequestMessage("r1", 1, 5, List.of(1, 1));

        assertThrows(IllegalArgumentException.class, () -> service.receiveRequest(sameForks));
        assertThrows(IllegalArgumentException.class,
                () -> service.receiveRequest(request("r2", 2, 5)));
    }
}
