package com.test.demo.distributed;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "protocol.mode", havingValue = "token", matchIfMissing = true)
public class TokenForkProtocol implements DistributedForkProtocol {
    private final ClusterProperties cluster;
    private final RicartAgrawalaService permissions;
    private final ForkTokenService tokens;
    private final PeerTransport transport;
    private final TraceService trace;

    public TokenForkProtocol(
            ClusterProperties cluster,
            RicartAgrawalaService permissions,
            ForkTokenService tokens,
            PeerTransport transport,
            TraceService trace) {
        this.cluster = cluster;
        this.permissions = permissions;
        this.tokens = tokens;
        this.transport = transport;
        this.trace = trace;
    }

    @Override
    public ForkLease acquire(List<Integer> forkIds) throws InterruptedException {
        List<Integer> orderedForks = validateAndOrder(forkIds);
        ForkLease permissionLease = permissions.acquire(orderedForks);
        List<Integer> acquired = new ArrayList<>();
        try {
            for (int forkId : orderedForks) {
                if (forkId == cluster.philosopherId()) {
                    if (!tokens.owns(forkId)) {
                        throw new IllegalStateException("Local fork token F" + forkId + " is unavailable");
                    }
                } else {
                    transport.requestTokenTransfer(forkId, cluster.philosopherId(),
                            UUID.randomUUID().toString(), forkId);
                    if (!tokens.owns(forkId)) {
                        throw new IllegalStateException("Token F" + forkId + " was not received");
                    }
                }
                acquired.add(forkId);
            }
        } catch (RuntimeException exception) {
            returnTokens(acquired);
            permissionLease.close();
            throw exception;
        }

        trace.record("P" + cluster.philosopherId() + " holds both fork tokens " + orderedForks);
        AtomicBoolean released = new AtomicBoolean();
        return () -> {
            if (released.compareAndSet(false, true)) {
                try {
                    returnTokens(orderedForks);
                    trace.record("P" + cluster.philosopherId() + " returned tokens " + orderedForks);
                } finally {
                    permissionLease.close();
                }
            }
        };
    }

    @Override
    public String mode() {
        return "token";
    }

    private List<Integer> validateAndOrder(List<Integer> forkIds) {
        if (forkIds == null || forkIds.size() != 2
                || forkIds.get(0) == null || forkIds.get(1) == null
                || forkIds.get(0).equals(forkIds.get(1))
                || forkIds.stream().anyMatch(id -> id == null || id < 1 || id > cluster.forkCount())) {
            throw new IllegalArgumentException("Exactly two distinct valid fork ids are required");
        }
        return forkIds.stream().sorted(Comparator.naturalOrder()).toList();
    }

    private void returnTokens(List<Integer> forkIds) {
        for (int index = forkIds.size() - 1; index >= 0; index--) {
            int forkId = forkIds.get(index);
            if (forkId != cluster.philosopherId() && tokens.owns(forkId)) {
                tokens.transferTo(forkId, forkId, UUID.randomUUID().toString());
            }
        }
    }
}
