package com.test.demo.distributed;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

@Component
public class HttpPeerTransport implements PeerTransport {
    private final ClusterProperties cluster;
    private final RestClient restClient;
    private final Executor peerExecutor;
    private final TraceService trace;
    private final int retryAttempts;
    private final long retryDelayMillis;

    public HttpPeerTransport(
            ClusterProperties cluster,
            RestClient peerRestClient,
            Executor peerExecutor,
            TraceService trace,
            @Value("${protocol.retry-attempts:3}") int retryAttempts,
            @Value("${protocol.retry-delay-ms:200}") long retryDelayMillis) {
        this.cluster = cluster;
        this.restClient = peerRestClient;
        this.peerExecutor = peerExecutor;
        this.trace = trace;
        if (retryAttempts <= 0 || retryDelayMillis < 0) {
            throw new IllegalArgumentException("HTTP retry settings must be non-negative and attempts positive");
        }
        this.retryAttempts = retryAttempts;
        this.retryDelayMillis = retryDelayMillis;
    }

    @Override
    public CompletableFuture<RequestAck> requestPermission(int peerId, RequestMessage request) {
        return CompletableFuture.supplyAsync(() -> retry(
                () -> restClient.post()
                        .uri(endpoint(peerId, "/internal/requests"))
                        .body(request)
                        .retrieve()
                        .body(RequestAck.class)),
                peerExecutor);
    }

    @Override
    public void cancelPermission(int peerId, String requestId) {
        retry(() -> restClient.post()
                .uri(endpoint(peerId, "/internal/requests/{requestId}/cancel"), requestId)
                .retrieve()
                .toBodilessEntity());
    }

    @Override
    public void completePermission(int peerId, String requestId) {
        retry(() -> restClient.post()
                .uri(endpoint(peerId, "/internal/requests/{requestId}/complete"), requestId)
                .retrieve()
                .toBodilessEntity());
    }

    @Override
    public void requestTokenTransfer(int forkOwnerId, int recipientId, String transferId, int forkId) {
        retryUntilSuccess(() -> restClient.post()
                .uri(endpoint(forkOwnerId, "/internal/tokens/{forkId}/transfer"), forkId)
                .body(new TokenTransfer(transferId, forkId, cluster.philosopherId(), recipientId))
                .retrieve()
                .toBodilessEntity(), "request token F" + forkId + " from P" + forkOwnerId);
    }

    @Override
    public void deliverToken(int recipientId, TokenTransfer transfer) {
        retryUntilSuccess(() -> restClient.post()
                .uri(endpoint(recipientId, "/internal/tokens/receive"))
                .body(transfer)
                .retrieve()
                .toBodilessEntity(), "deliver token F" + transfer.forkId() + " to P" + recipientId);
    }

    private String endpoint(int philosopherId, String path) {
        return cluster.memberUri(philosopherId).toString().replaceAll("/+$", "") + path;
    }

    private <T> T retry(Supplier<T> operation) {
        RestClientException lastFailure = null;
        for (int attempt = 1; attempt <= retryAttempts; attempt++) {
            try {
                return operation.get();
            } catch (RestClientResponseException exception) {
                if (exception.getStatusCode().is4xxClientError()
                        && exception.getStatusCode().value() != 429) {
                    throw new NonRetryablePeerException(
                            "Peer rejected the request with HTTP " + exception.getStatusCode().value(),
                            exception);
                }
                lastFailure = exception;
                if (attempt < retryAttempts) {
                    pauseBeforeRetry();
                }
            } catch (RestClientException exception) {
                lastFailure = exception;
                if (attempt < retryAttempts) {
                    pauseBeforeRetry();
                }
            }
        }
        throw new IllegalStateException("HTTP peer request failed after " + retryAttempts + " attempts",
                lastFailure);
    }

    private void retryUntilSuccess(Supplier<?> operation, String description) {
        long delay = retryDelayMillis;
        while (true) {
            try {
                retry(operation);
                return;
            } catch (IllegalStateException exception) {
                trace.record("Retrying " + description + ": " + exception.getMessage());
                pauseBeforeRetry(delay);
                delay = Math.min(delay * 2, 5_000);
            }
        }
    }

    private void pauseBeforeRetry() {
        pauseBeforeRetry(retryDelayMillis);
    }

    private void pauseBeforeRetry(long delayMillis) {
        try {
            Thread.sleep(delayMillis);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while retrying HTTP peer request", exception);
        }
    }

    private static final class NonRetryablePeerException extends RuntimeException {
        private NonRetryablePeerException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
