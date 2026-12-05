package com.test.demo.distributed;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api")
public class DiningController {
    private static final long MAX_EATING_DURATION_MILLIS = 60_000;

    private final DistributedForkProtocol protocol;
    private final ClusterProperties cluster;
    private final TraceService trace;
    private final ObjectProvider<ForkTokenService> tokenService;

    public DiningController(
            DistributedForkProtocol protocol,
            ClusterProperties cluster,
            TraceService trace,
            ObjectProvider<ForkTokenService> tokenService) {
        this.protocol = protocol;
        this.cluster = cluster;
        this.trace = trace;
        this.tokenService = tokenService;
    }

    @PostMapping("/eat")
    public EatResponse eat(@RequestBody EatRequest request) {
        if (request == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "A meal request body is required");
        }
        List<Integer> forkIds = request.forkIds();
        validateRequest(forkIds, request.durationMillis());
        long startMillis = System.currentTimeMillis();
        ForkLease lease;
        try {
            lease = protocol.acquire(forkIds);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Interrupted while waiting for the two fork permissions", exception);
        }

        long acquiredMillis = System.currentTimeMillis();
        try (lease) {
            trace.record("P" + cluster.philosopherId() + " starts eating with forks " + forkIds);
            TimeUnit.MILLISECONDS.sleep(request.durationMillis());
            trace.record("P" + cluster.philosopherId() + " finishes eating with forks " + forkIds);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Eating was interrupted; the fork permissions were released", exception);
        }
        return new EatResponse(cluster.philosopherId(), List.copyOf(forkIds), protocol.mode(),
                acquiredMillis - startMillis, System.currentTimeMillis() - acquiredMillis);
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Map<String, Object> result = new java.util.LinkedHashMap<>();
        result.put("philosopherId", cluster.philosopherId());
        result.put("forkCount", cluster.forkCount());
        result.put("protocol", protocol.mode());
        result.put("members", cluster.members().keySet());
        ForkTokenService localTokens = tokenService.getIfAvailable();
        if (localTokens != null) {
            result.put("ownedForkTokens", localTokens.ownedForkIds());
            result.put("tokenTransfersInProgress", localTokens.transfersInProgress());
        }
        return result;
    }

    @GetMapping("/traces")
    public List<String> traces() {
        return trace.snapshot();
    }

    private void validateRequest(List<Integer> forkIds, long durationMillis) {
        if (forkIds.size() != 2 || forkIds.get(0) == null || forkIds.get(1) == null
                || forkIds.get(0).equals(forkIds.get(1))
                || forkIds.stream().anyMatch(id -> id < 1 || id > cluster.forkCount())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "forkIds must contain exactly two distinct ids between 1 and "
                            + cluster.forkCount());
        }
        if (durationMillis < 0 || durationMillis > MAX_EATING_DURATION_MILLIS) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "durationMillis must be between 0 and " + MAX_EATING_DURATION_MILLIS);
        }
    }
}
