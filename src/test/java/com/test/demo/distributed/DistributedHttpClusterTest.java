package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import com.test.demo.DemoApplication;

class DistributedHttpClusterTest {
    private static final Pattern JSON_STRING = Pattern.compile("\"([^\"]*)\"");

    @Test
    void simultaneousHttpMealsUseTwoTokensAndDoNotOverlap() throws Exception {
        List<Integer> ports = reservePorts(3);
        String members = "1=http://localhost:" + ports.get(0)
                + ",2=http://localhost:" + ports.get(1)
                + ",3=http://localhost:" + ports.get(2);
        List<ConfigurableApplicationContext> contexts = new ArrayList<>();
        ExecutorService callers = Executors.newFixedThreadPool(3);
        try {
            for (int id = 1; id <= 3; id++) {
                contexts.add(new SpringApplicationBuilder(DemoApplication.class)
                        .run("--server.port=" + ports.get(id - 1),
                                "--philosopher.id=" + id,
                                "--cluster.members=" + members,
                                "--protocol.mode=token",
                                "--protocol.retry-delay-ms=10",
                                "--protocol.http-timeout-ms=30000",
                                "--spring.main.banner-mode=off"));
            }

            HttpClient client = HttpClient.newHttpClient();
            CountDownLatch start = new CountDownLatch(1);
            List<Future<HttpResponse<String>>> meals = new ArrayList<>();
            List<List<Integer>> requestedForks = List.of(
                    List.of(1, 3), List.of(1, 2), List.of(2, 3));
            for (int id = 1; id <= 3; id++) {
                int port = ports.get(id - 1);
                List<Integer> forks = requestedForks.get(id - 1);
                String body = "{\"forkIds\":[" + forks.get(0) + "," + forks.get(1)
                        + "],\"durationMillis\":100}";
                meals.add(callers.submit(() -> {
                    start.await();
                    HttpRequest request = HttpRequest.newBuilder(URI.create(
                                    "http://localhost:" + port + "/api/eat"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body))
                            .build();
                    return client.send(request, HttpResponse.BodyHandlers.ofString());
                }));
            }
            start.countDown();
            for (Future<HttpResponse<String>> meal : meals) {
                assertEquals(200, meal.get().statusCode());
            }

            List<MealInterval> intervals = new ArrayList<>();
            for (int id = 1; id <= 3; id++) {
                int port = ports.get(id - 1);
                String traces = get(client, port, "/api/traces");
                Instant began = findEventTime(traces, "P" + id + " starts eating");
                Instant ended = findEventTime(traces, "P" + id + " finishes eating");
                assertTrue(began != null && ended != null);
                intervals.add(new MealInterval(began, ended));
                assertTrue(get(client, port, "/api/status").contains("\"ownedForkTokens\":[" + id + "]"));
            }
            intervals.sort(Comparator.comparing(MealInterval::start));
            for (int index = 1; index < intervals.size(); index++) {
                assertTrue(!intervals.get(index).start().isBefore(intervals.get(index - 1).end()),
                        "Meals protected by the token protocol must not overlap");
            }
        } finally {
            callers.shutdownNow();
            for (ConfigurableApplicationContext context : contexts) {
                context.close();
            }
        }
    }

    private String get(HttpClient client, int port, String path) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + path))
                .GET()
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return response.body();
    }

    private Instant findEventTime(String json, String eventText) {
        Matcher matcher = JSON_STRING.matcher(json);
        while (matcher.find()) {
            String event = matcher.group(1);
            if (event.contains(eventText)) {
                return Instant.parse(event.substring(0, event.indexOf(' ')));
            }
        }
        return null;
    }

    private List<Integer> reservePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            List<Integer> ports = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                ServerSocket socket = new ServerSocket(0);
                sockets.add(socket);
                ports.add(socket.getLocalPort());
            }
            return ports;
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
    }

    private record MealInterval(Instant start, Instant end) {
    }
}
