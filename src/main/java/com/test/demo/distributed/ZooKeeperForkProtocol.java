package com.test.demo.distributed;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "protocol.mode", havingValue = "zookeeper")
public class ZooKeeperForkProtocol implements DistributedForkProtocol {
    private final CuratorFramework curator;
    private final ClusterProperties cluster;
    private final TraceService trace;
    private final long acquireTimeoutMillis;

    public ZooKeeperForkProtocol(
            CuratorFramework curator,
            ClusterProperties cluster,
            TraceService trace,
            @Value("${zookeeper.acquire-timeout-ms:30000}") long acquireTimeoutMillis) {
        this.curator = curator;
        this.cluster = cluster;
        this.trace = trace;
        if (acquireTimeoutMillis <= 0) {
            throw new IllegalArgumentException("zookeeper.acquire-timeout-ms must be positive");
        }
        this.acquireTimeoutMillis = acquireTimeoutMillis;
    }

    @Override
    public ForkLease acquire(List<Integer> forkIds) throws InterruptedException {
        List<Integer> ordered = validateAndOrder(forkIds);
        List<InterProcessMutex> acquired = new ArrayList<>();
        long startNanos = System.nanoTime();
        try {
            for (int forkId : ordered) {
                InterProcessMutex lock = new InterProcessMutex(
                        curator, "/philosophers/forks/F" + forkId);
                boolean lockAcquired;
                try {
                    lockAcquired = lock.acquire(acquireTimeoutMillis, TimeUnit.MILLISECONDS);
                } catch (InterruptedException exception) {
                    throw exception;
                } catch (Exception exception) {
                    throw new IllegalStateException("Could not acquire ZooKeeper lock for F" + forkId,
                            exception);
                }
                if (!lockAcquired) {
                    throw new IllegalStateException("Timed out acquiring ZooKeeper lock for F" + forkId);
                }
                acquired.add(lock);
            }
        } catch (InterruptedException | RuntimeException exception) {
            releaseReverse(acquired);
            throw exception;
        }

        long waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        trace.record("P" + cluster.philosopherId() + " acquired ZooKeeper locks " + ordered
                + " after " + waitedMillis + " ms");
        AtomicBoolean released = new AtomicBoolean();
        return () -> {
            if (released.compareAndSet(false, true)) {
                releaseReverse(acquired);
                trace.record("P" + cluster.philosopherId() + " released ZooKeeper locks " + ordered);
            }
        };
    }

    @Override
    public String mode() {
        return "zookeeper";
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

    private void releaseReverse(List<InterProcessMutex> locks) {
        RuntimeException failure = null;
        for (int index = locks.size() - 1; index >= 0; index--) {
            try {
                locks.get(index).release();
            } catch (Exception exception) {
                if (failure == null) {
                    failure = new IllegalStateException("Could not release a ZooKeeper fork lock", exception);
                } else {
                    failure.addSuppressed(exception);
                }
            }
        }
        if (failure != null) {
            trace.record(failure.getMessage());
            throw failure;
        }
    }
}
