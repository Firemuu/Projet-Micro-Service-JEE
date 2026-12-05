package com.test.demo.distributed;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "protocol.mode", havingValue = "token", matchIfMissing = true)
public class RicartAgrawalaService {
    private static final Comparator<RequestMessage> REQUEST_ORDER =
            Comparator.comparingLong(RequestMessage::timestamp)
                    .thenComparingInt(RequestMessage::requesterId)
                    .thenComparing(RequestMessage::requestId);

    private final ClusterProperties cluster;
    private final PeerTransport transport;
    private final TraceService trace;
    private final AtomicLong logicalClock = new AtomicLong();
    private final ReentrantLock localRequestLock = new ReentrantLock(true);
    private final Object stateLock = new Object();
    private final Map<String, CompletableFuture<RequestAck>> incomingRequests = new HashMap<>();
    private final Map<String, RequestMessage> deferredRequests = new HashMap<>();
    private final Set<String> completedIncomingRequests = new HashSet<>();
    private final Set<String> cancelledIncomingRequests = new HashSet<>();
    private final ConcurrentLinkedQueue<RequestMessage> requestHistory = new ConcurrentLinkedQueue<>();
    private RequestMessage localRequest;
    private boolean inCriticalSection;

    public RicartAgrawalaService(
            ClusterProperties cluster, PeerTransport transport, TraceService trace) {
        this.cluster = cluster;
        this.transport = transport;
        this.trace = trace;
    }

    public ForkLease acquire(List<Integer> forkIds) throws InterruptedException {
        localRequestLock.lockInterruptibly();
        RequestMessage request = null;
        boolean acquired = false;
        try {
            long timestamp = logicalClock.incrementAndGet();
            request = new RequestMessage(UUID.randomUUID().toString(),
                    cluster.philosopherId(), timestamp, List.copyOf(forkIds));
            synchronized (stateLock) {
                localRequest = request;
                inCriticalSection = false;
                requestHistory.add(request);
            }
            trace.record("P" + cluster.philosopherId() + " broadcasts request "
                    + request.requestId() + " at Lamport " + timestamp + " for forks " + forkIds);

            List<CompletableFuture<RequestAck>> acknowledgements = new ArrayList<>();
            for (int peerId : cluster.members().keySet()) {
                if (peerId != cluster.philosopherId()) {
                    acknowledgements.add(transport.requestPermission(peerId, request));
                }
            }
            CompletableFuture.allOf(acknowledgements.toArray(CompletableFuture[]::new)).join();
            for (CompletableFuture<RequestAck> acknowledgement : acknowledgements) {
                RequestAck ack = acknowledgement.join();
                if (!request.requestId().equals(ack.requestId())) {
                    throw new IllegalStateException("Received an acknowledgement for another request");
                }
            }
            synchronized (stateLock) {
                inCriticalSection = true;
            }
            trace.record("P" + cluster.philosopherId() + " received all permissions for "
                    + request.requestId());
            acquired = true;
            RequestMessage acquiredRequest = request;
            AtomicBoolean released = new AtomicBoolean();
            return () -> {
                if (released.compareAndSet(false, true)) {
                    release(acquiredRequest);
                }
            };
        } catch (RuntimeException exception) {
            if (request != null) {
                cancelAtPeers(request);
                clearLocalRequest(request);
            }
            throw new IllegalStateException("Could not acquire distributed permissions", exception);
        } finally {
            if (!acquired) {
                localRequestLock.unlock();
            }
        }
    }

    public CompletableFuture<RequestAck> receiveRequest(RequestMessage request) {
        validateRequest(request);
        logicalClock.updateAndGet(current -> Math.max(current, request.timestamp()) + 1);
        requestHistory.add(request);
        trace.record("P" + cluster.philosopherId() + " received request "
                + request.requestId() + " from P" + request.requesterId()
                + " at Lamport " + request.timestamp() + " for forks " + request.forkIds());

        synchronized (stateLock) {
            CompletableFuture<RequestAck> previous = incomingRequests.get(request.requestId());
            if (previous != null) {
                return previous;
            }
            if (completedIncomingRequests.contains(request.requestId())) {
                return CompletableFuture.completedFuture(
                        new RequestAck(request.requestId(), cluster.philosopherId()));
            }
            if (cancelledIncomingRequests.contains(request.requestId())) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Request was cancelled"));
            }
            CompletableFuture<RequestAck> response = new CompletableFuture<>();
            incomingRequests.put(request.requestId(), response);
            boolean defer = inCriticalSection || (localRequest != null
                    && REQUEST_ORDER.compare(localRequest, request) < 0);
            if (defer) {
                deferredRequests.put(request.requestId(), request);
                trace.record("P" + cluster.philosopherId() + " defers permission to P"
                        + request.requesterId());
            } else {
                completedIncomingRequests.add(request.requestId());
                response.complete(new RequestAck(request.requestId(), cluster.philosopherId()));
            }
            return response;
        }
    }

    public void cancelRequest(String requestId) {
        synchronized (stateLock) {
            deferredRequests.remove(requestId);
            CompletableFuture<RequestAck> response = incomingRequests.remove(requestId);
            if (response != null && !response.isDone()) {
                response.completeExceptionally(new IllegalStateException("Request was cancelled"));
            }
            completedIncomingRequests.remove(requestId);
            cancelledIncomingRequests.add(requestId);
        }
    }

    public void completeRequest(String requestId) {
        synchronized (stateLock) {
            deferredRequests.remove(requestId);
            incomingRequests.remove(requestId);
            completedIncomingRequests.add(requestId);
        }
    }

    public List<RequestMessage> requestHistory() {
        return List.copyOf(requestHistory);
    }

    public long logicalClock() {
        return logicalClock.get();
    }

    private void validateRequest(RequestMessage request) {
        if (request.requestId() == null || request.requestId().isBlank()
                || request.requesterId() == cluster.philosopherId()
                || !cluster.members().containsKey(request.requesterId())
                || request.timestamp() <= 0
                || request.forkIds().size() != 2
                || request.forkIds().get(0) == null
                || request.forkIds().get(1) == null
                || request.forkIds().get(0).equals(request.forkIds().get(1))
                || request.forkIds().stream().anyMatch(
                        id -> id == null || id < 1 || id > cluster.forkCount())) {
            throw new IllegalArgumentException("Invalid distributed fork request");
        }
    }

    private void release(RequestMessage request) {
        List<RequestMessage> deferred;
        synchronized (stateLock) {
            if (localRequest != request) {
                throw new IllegalStateException("The local distributed request is not active");
            }
            inCriticalSection = false;
            localRequest = null;
            deferred = new ArrayList<>(deferredRequests.values());
            deferred.sort(REQUEST_ORDER);
            deferredRequests.clear();
            for (RequestMessage pending : deferred) {
                CompletableFuture<RequestAck> response = incomingRequests.get(pending.requestId());
                if (response != null && !response.isDone()) {
                    completedIncomingRequests.add(pending.requestId());
                    response.complete(new RequestAck(pending.requestId(), cluster.philosopherId()));
                }
            }
        }
        trace.record("P" + cluster.philosopherId() + " releases distributed permissions for "
                + request.requestId());
        for (int peerId : cluster.members().keySet()) {
            if (peerId != cluster.philosopherId()) {
                try {
                    transport.completePermission(peerId, request.requestId());
                } catch (RuntimeException exception) {
                    trace.record("Could not notify P" + peerId + " that request "
                            + request.requestId() + " completed: " + exception.getMessage());
                }
            }
        }
        localRequestLock.unlock();
    }

    private void cancelAtPeers(RequestMessage request) {
        for (int peerId : cluster.members().keySet()) {
            if (peerId != cluster.philosopherId()) {
                try {
                    transport.cancelPermission(peerId, request.requestId());
                } catch (RuntimeException exception) {
                    trace.record("Could not cancel request " + request.requestId()
                            + " at P" + peerId + ": " + exception.getMessage());
                }
            }
        }
    }

    private void clearLocalRequest(RequestMessage request) {
        synchronized (stateLock) {
            if (localRequest == request) {
                localRequest = null;
                inCriticalSection = false;
                for (RequestMessage pending : deferredRequests.values()) {
                    CompletableFuture<RequestAck> response = incomingRequests.get(pending.requestId());
                    if (response != null && !response.isDone()) {
                        completedIncomingRequests.add(pending.requestId());
                        response.complete(new RequestAck(pending.requestId(), cluster.philosopherId()));
                    }
                }
                deferredRequests.clear();
            }
        }
    }
}
