package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

class TokenForkProtocolTest {

    @Test
    void concurrentPhilosophersExchangeUniqueTokensAndAllFinish() throws Exception {
        int philosopherCount = 5;
        ExecutorService peerExecutor = Executors.newVirtualThreadPerTaskExecutor();
        ExecutorService mealExecutor = Executors.newFixedThreadPool(philosopherCount);
        InMemoryPeerTransport transport = new InMemoryPeerTransport(peerExecutor);
        List<Node> nodes = createCluster(philosopherCount, transport);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger activeMeals = new AtomicInteger();
        AtomicInteger maximumConcurrentMeals = new AtomicInteger();
        List<Future<?>> meals = new ArrayList<>();
        List<List<Integer>> requestedForks = List.of(
                List.of(2, 5), List.of(1, 3), List.of(2, 4), List.of(1, 5), List.of(3, 4));

        try {
            for (int index = 0; index < philosopherCount; index++) {
                Node node = nodes.get(index);
                List<Integer> forks = requestedForks.get(index);
                meals.add(mealExecutor.submit(() -> {
                    start.await();
                    try (ForkLease lease = node.protocol().acquire(forks)) {
                        assertTrue(node.tokens().owns(forks.get(0)));
                        assertTrue(node.tokens().owns(forks.get(1)));
                        int active = activeMeals.incrementAndGet();
                        maximumConcurrentMeals.accumulateAndGet(active, Math::max);
                        Thread.sleep(15);
                        activeMeals.decrementAndGet();
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> meal : meals) {
                meal.get(15, TimeUnit.SECONDS);
            }

            assertEquals(1, maximumConcurrentMeals.get());
            for (int id = 1; id <= philosopherCount; id++) {
                assertEquals(List.of(id), nodes.get(id - 1).tokens().ownedForkIds());
                assertTrue(nodes.get(id - 1).permissions().logicalClock() > 0);
                assertTrue(nodes.get(id - 1).permissions().requestHistory().size() > 0);
            }
        } finally {
            mealExecutor.shutdownNow();
            peerExecutor.shutdownNow();
        }
    }

    private List<Node> createCluster(int count, InMemoryPeerTransport transport) {
        StringBuilder members = new StringBuilder();
        for (int id = 1; id <= count; id++) {
            if (!members.isEmpty()) {
                members.append(',');
            }
            members.append(id).append("=http://localhost:").append(8080 + id);
        }

        List<Node> nodes = new ArrayList<>();
        for (int id = 1; id <= count; id++) {
            ClusterProperties cluster = new ClusterProperties(id, members.toString());
            TraceService trace = new TraceService();
            RicartAgrawalaService permissions =
                    new RicartAgrawalaService(cluster, transport, trace);
            ForkTokenService tokens = new ForkTokenService(cluster, transport, trace);
            TokenForkProtocol protocol =
                    new TokenForkProtocol(cluster, permissions, tokens, transport, trace);
            nodes.add(new Node(permissions, tokens, protocol));
        }
        for (int id = 1; id <= count; id++) {
            Node node = nodes.get(id - 1);
            transport.register(id, node.permissions(), node.tokens());
        }
        return nodes;
    }

    private record Node(
            RicartAgrawalaService permissions,
            ForkTokenService tokens,
            TokenForkProtocol protocol) {
    }

    private static final class InMemoryPeerTransport implements PeerTransport {
        private final ExecutorService executor;
        private final Map<Integer, RicartAgrawalaService> permissions = new java.util.concurrent.ConcurrentHashMap<>();
        private final Map<Integer, ForkTokenService> tokens = new java.util.concurrent.ConcurrentHashMap<>();

        private InMemoryPeerTransport(ExecutorService executor) {
            this.executor = executor;
        }

        private void register(int id, RicartAgrawalaService permissionService, ForkTokenService tokenService) {
            permissions.put(id, permissionService);
            tokens.put(id, tokenService);
        }

        @Override
        public java.util.concurrent.CompletableFuture<RequestAck> requestPermission(
                int peerId, RequestMessage request) {
            return java.util.concurrent.CompletableFuture.supplyAsync(
                    () -> permissions.get(peerId).receiveRequest(request).join(), executor);
        }

        @Override
        public void cancelPermission(int peerId, String requestId) {
            permissions.get(peerId).cancelRequest(requestId);
        }

        @Override
        public void completePermission(int peerId, String requestId) {
            permissions.get(peerId).completeRequest(requestId);
        }

        @Override
        public void requestTokenTransfer(
                int forkOwnerId, int recipientId, String transferId, int forkId) {
            tokens.get(forkOwnerId).transferFromHome(
                    new TokenTransfer(transferId, forkId, recipientId, recipientId));
        }

        @Override
        public void deliverToken(int recipientId, TokenTransfer transfer) {
            tokens.get(recipientId).receiveToken(transfer);
        }
    }
}
