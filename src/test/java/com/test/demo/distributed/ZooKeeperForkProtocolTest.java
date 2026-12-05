package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import com.test.demo.DemoApplication;
class ZooKeeperForkProtocolTest {

    @Test
    void springServiceCanAcquireForksThroughZooKeeperMode() throws Exception {
        try (TestingServer server = new TestingServer();
                ServerSocket portReservation = new ServerSocket(0)) {
            int port = portReservation.getLocalPort();
            portReservation.close();
            String members = "1=http://localhost:" + port + ",2=http://localhost:" + (port + 1);
            try (ConfigurableApplicationContext context =
                         new SpringApplicationBuilder(DemoApplication.class)
                                 .run("--server.port=" + port,
                                         "--philosopher.id=1",
                                         "--cluster.members=" + members,
                                         "--protocol.mode=zookeeper",
                                         "--zookeeper.connect-string=" + server.getConnectString(),
                                         "--zookeeper.acquire-timeout-ms=5000",
                                         "--spring.main.banner-mode=off")) {
                HttpRequest request = HttpRequest.newBuilder(
                                URI.create("http://localhost:" + port + "/api/eat"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(
                                "{\"forkIds\":[1,2],\"durationMillis\":10}"))
                        .build();
                HttpResponse<String> response = HttpClient.newHttpClient()
                        .send(request, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode());
                assertTrue(response.body().contains("\"protocol\":\"zookeeper\""));
            }
        }
    }

    @Test
    void locksSharedForksExclusivelyAndAllowsDisjointPairsConcurrently() throws Exception {
        try (TestingServer server = new TestingServer()) {
            List<CuratorFramework> clients = new ArrayList<>();
            ExecutorService executor = Executors.newFixedThreadPool(4);
            try {
                List<ZooKeeperForkProtocol> protocols = new ArrayList<>();
                String members = "1=http://localhost:8081,2=http://localhost:8082,"
                        + "3=http://localhost:8083,4=http://localhost:8084";
                for (int id = 1; id <= 4; id++) {
                    RetryPolicy retryPolicy = new ExponentialBackoffRetry(100, 5);
                    CuratorFramework client = CuratorFrameworkFactory.newClient(
                            server.getConnectString(), retryPolicy);
                    clients.add(client);
                    client.start();
                    assertTrue(client.blockUntilConnected(10, TimeUnit.SECONDS));
                    protocols.add(new ZooKeeperForkProtocol(client,
                            new ClusterProperties(id, members), new TraceService(), 10_000));
                }

                assertEquals(1, runConcurrentRound(executor, protocols,
                        List.of(List.of(1, 2), List.of(2, 3), List.of(2, 4)), 150));
                assertEquals(2, runConcurrentRound(executor, protocols,
                        List.of(List.of(1, 2), List.of(3, 4)), 250));
            } finally {
                executor.shutdownNow();
                for (CuratorFramework client : clients) {
                    client.close();
                }
            }
        }
    }

    private int runConcurrentRound(
            ExecutorService executor,
            List<ZooKeeperForkProtocol> protocols,
            List<List<Integer>> requestedForks,
            long eatingMillis) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maximumActive = new AtomicInteger();
        List<Future<?>> meals = new ArrayList<>();

        for (int index = 0; index < requestedForks.size(); index++) {
            ZooKeeperForkProtocol protocol = protocols.get(index);
            List<Integer> forks = requestedForks.get(index);
            meals.add(executor.submit(() -> {
                start.await();
                try (ForkLease lease = protocol.acquire(forks)) {
                    int current = active.incrementAndGet();
                    maximumActive.accumulateAndGet(current, Math::max);
                    Thread.sleep(eatingMillis);
                    active.decrementAndGet();
                }
                return null;
            }));
        }

        start.countDown();
        for (Future<?> meal : meals) {
            meal.get(15, TimeUnit.SECONDS);
        }
        return maximumActive.get();
    }
}
