package com.test.demo.distributed;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "protocol.mode", havingValue = "token", matchIfMissing = true)
public class ForkTokenService {
    private final ClusterProperties cluster;
    private final PeerTransport transport;
    private final TraceService trace;
    private final Set<Integer> ownedForkIds = new ConcurrentSkipListSet<>();
    private final Set<String> receivedTransferIds = ConcurrentHashMap.newKeySet();
    private final Set<String> completedTransferIds = ConcurrentHashMap.newKeySet();
    private final Map<Integer, PendingTransfer> transfersInProgress = new ConcurrentHashMap<>();

    public ForkTokenService(ClusterProperties cluster, PeerTransport transport, TraceService trace) {
        this.cluster = cluster;
        this.transport = transport;
        this.trace = trace;
        ownedForkIds.add(cluster.philosopherId());
    }

    public void transferFromHome(TokenTransfer request) {
        if (request.forkId() != cluster.philosopherId()
                || request.fromId() != request.toId()
                || !cluster.members().containsKey(request.toId())) {
            throw new IllegalArgumentException("Only a fork's home philosopher can initiate its transfer");
        }
        transferTo(request.forkId(), request.toId(), request.transferId());
    }

    public void receiveToken(TokenTransfer transfer) {
        if (transfer.transferId() == null || transfer.transferId().isBlank()
                || transfer.forkId() < 1 || transfer.forkId() > cluster.forkCount()
                || transfer.toId() != cluster.philosopherId()
                || !cluster.members().containsKey(transfer.fromId())) {
            throw new IllegalArgumentException("Invalid fork token transfer");
        }
        synchronized (this) {
            if (receivedTransferIds.contains(transfer.transferId())) {
                return;
            }
            if (ownedForkIds.contains(transfer.forkId())) {
                throw new IllegalStateException("Fork token F" + transfer.forkId() + " is already owned");
            }
            receivedTransferIds.add(transfer.transferId());
            ownedForkIds.add(transfer.forkId());
        }
        trace.record("P" + cluster.philosopherId() + " received unique token F"
                + transfer.forkId() + " from P" + transfer.fromId());
    }

    public void transferTo(int forkId, int recipientId, String transferId) {
        if (forkId < 1 || forkId > cluster.forkCount()
                || recipientId == cluster.philosopherId()
                || !cluster.members().containsKey(recipientId)
                || transferId == null || transferId.isBlank()) {
            throw new IllegalArgumentException("Invalid fork token transfer request");
        }
        if (completedTransferIds.contains(transferId)) {
            return;
        }
        PendingTransfer transfer = new PendingTransfer(transferId, recipientId, forkId);
        PendingTransfer existing = transfersInProgress.putIfAbsent(forkId, transfer);
        if (existing != null && !existing.equals(transfer)) {
            throw new IllegalStateException("Fork token F" + forkId + " is already being transferred");
        }
        if (existing == null && !ownedForkIds.contains(forkId)) {
            transfersInProgress.remove(forkId, transfer);
            throw new IllegalStateException("This service does not own fork token F" + forkId);
        }

        trace.record("P" + cluster.philosopherId() + " transfers token F"
                + forkId + " to P" + recipientId + " (transfer " + transferId + ")");
        transport.deliverToken(recipientId,
                new TokenTransfer(transferId, forkId, cluster.philosopherId(), recipientId));
        synchronized (this) {
            ownedForkIds.remove(forkId);
            transfersInProgress.remove(forkId, transfer);
            completedTransferIds.add(transferId);
        }
    }

    public List<Integer> ownedForkIds() {
        List<Integer> owned = new ArrayList<>(ownedForkIds);
        owned.removeIf(transfersInProgress::containsKey);
        return List.copyOf(owned);
    }

    public boolean owns(int forkId) {
        return ownedForkIds.contains(forkId) && !transfersInProgress.containsKey(forkId);
    }

    public Map<Integer, String> transfersInProgress() {
        Map<Integer, String> result = new java.util.TreeMap<>();
        transfersInProgress.forEach((fork, transfer) -> result.put(fork, transfer.transferId()));
        return Map.copyOf(result);
    }

    private record PendingTransfer(String transferId, int recipientId, int forkId) {
    }
}
