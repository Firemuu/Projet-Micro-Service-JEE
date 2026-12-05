package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests unitaires des jetons du philosophe P1, avec un réseau simulé. */
class ForkTokenServiceTest {

    private PeerTransport transport;
    private ForkTokenService tokens;

    @BeforeEach
    void setUp() {
        ClusterProperties cluster = new ClusterProperties(
                1, "1=http://localhost:8081,2=http://localhost:8082");
        transport = mock(PeerTransport.class);
        tokens = new ForkTokenService(cluster, transport, new TraceService());
    }

    @Test
    void transferSendsTheTokenAndRemovesOwnership() {
        tokens.transferTo(1, 2, "t1");

        verify(transport).deliverToken(2, new TokenTransfer("t1", 1, 1, 2));
        assertFalse(tokens.owns(1));
    }

    @Test
    void failedDeliveryLeavesTheTokenBlocked() {
        doThrow(new IllegalStateException("P2 injoignable"))
                .when(transport).deliverToken(anyInt(), any());

        assertThrows(IllegalStateException.class, () -> tokens.transferTo(1, 2, "t1"));

        assertFalse(tokens.owns(1));
        assertTrue(tokens.transfersInProgress().containsKey(1));
    }

    @Test
    void retryWithTheSameIdCompletesAFailedTransfer() {
        doThrow(new IllegalStateException("P2 injoignable"))
                .doNothing()
                .when(transport).deliverToken(anyInt(), any());
        assertThrows(IllegalStateException.class, () -> tokens.transferTo(1, 2, "t1"));

        tokens.transferTo(1, 2, "t1");

        assertFalse(tokens.owns(1));
        assertTrue(tokens.transfersInProgress().isEmpty());
    }

    @Test
    void cannotTransferATokenItDoesNotOwn() {
        assertThrows(IllegalStateException.class, () -> tokens.transferTo(2, 2, "t1"));

        verify(transport, never()).deliverToken(anyInt(), any());
    }

    @Test
    void cannotTransferATokenToItself() {
        assertThrows(IllegalArgumentException.class, () -> tokens.transferTo(1, 1, "t1"));

        assertTrue(tokens.owns(1));
    }

    @Test
    void sameTransferReceivedTwiceIsIgnored() {
        TokenTransfer fromP2 = new TokenTransfer("t2", 2, 2, 1);

        tokens.receiveToken(fromP2);
        tokens.receiveToken(fromP2);

        assertEquals(List.of(1, 2), tokens.ownedForkIds());
    }

    @Test
    void rejectsASecondCopyOfAnOwnedToken() {
        TokenTransfer duplicate = new TokenTransfer("t3", 1, 2, 1);

        assertThrows(IllegalStateException.class, () -> tokens.receiveToken(duplicate));
    }
}
