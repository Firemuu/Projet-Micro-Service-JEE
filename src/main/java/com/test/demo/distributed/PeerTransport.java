package com.test.demo.distributed;

import java.util.concurrent.CompletableFuture;

public interface PeerTransport {
    CompletableFuture<RequestAck> requestPermission(int peerId, RequestMessage request);

    void cancelPermission(int peerId, String requestId);

    void completePermission(int peerId, String requestId);

    void requestTokenTransfer(int forkOwnerId, int recipientId, String transferId, int forkId);

    void deliverToken(int recipientId, TokenTransfer transfer);
}
