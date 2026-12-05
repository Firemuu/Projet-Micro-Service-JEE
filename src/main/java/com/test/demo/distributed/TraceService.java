package com.test.demo.distributed;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class TraceService {
    private static final Logger LOGGER = LoggerFactory.getLogger(TraceService.class);
    private final CopyOnWriteArrayList<String> events = new CopyOnWriteArrayList<>();

    public void record(String message) {
        String event = Instant.now() + " " + message;
        events.add(event);
        LOGGER.info("{}", event);
    }

    public List<String> snapshot() {
        return List.copyOf(events);
    }
}
