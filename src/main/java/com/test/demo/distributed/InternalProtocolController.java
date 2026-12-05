package com.test.demo.distributed;

import java.util.concurrent.CompletableFuture;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal")
@ConditionalOnProperty(name = "protocol.mode", havingValue = "token", matchIfMissing = true)
public class InternalProtocolController {
    private final RicartAgrawalaService permissions;
    private final ForkTokenService tokens;

    public InternalProtocolController(
            RicartAgrawalaService permissions, ForkTokenService tokens) {
        this.permissions = permissions;
        this.tokens = tokens;
    }

    @PostMapping("/requests")
    public CompletableFuture<RequestAck> receiveRequest(@RequestBody RequestMessage request) {
        return permissions.receiveRequest(request);
    }

    @PostMapping("/requests/{requestId}/cancel")
    public void cancelRequest(@PathVariable String requestId) {
        permissions.cancelRequest(requestId);
    }

    @PostMapping("/requests/{requestId}/complete")
    public void completeRequest(@PathVariable String requestId) {
        permissions.completeRequest(requestId);
    }

    @PostMapping("/tokens/{forkId}/transfer")
    public void transferToken(
            @PathVariable int forkId, @RequestBody TokenTransfer transfer) {
        if (forkId != transfer.forkId()) {
            throw new IllegalArgumentException("Fork id in path and transfer body differ");
        }
        tokens.transferFromHome(transfer);
    }

    @PostMapping("/tokens/receive")
    public void receiveToken(@RequestBody TokenTransfer transfer) {
        tokens.receiveToken(transfer);
    }
}
