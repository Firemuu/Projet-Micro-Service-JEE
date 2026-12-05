package com.test.demo.distributed;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests unitaires de l'attribution et de la libération des fourchettes par P1. */
class TokenForkProtocolMockTest {

    private RicartAgrawalaService permissions;
    private ForkTokenService tokens;
    private PeerTransport transport;
    private ForkLease permissionLease;
    private TokenForkProtocol protocol;

    @BeforeEach
    void setUp() throws Exception {
        ClusterProperties cluster = new ClusterProperties(
                1, "1=http://localhost:8081,2=http://localhost:8082,3=http://localhost:8083");
        permissions = mock(RicartAgrawalaService.class);
        tokens = mock(ForkTokenService.class);
        transport = mock(PeerTransport.class);
        permissionLease = mock(ForkLease.class);
        protocol = new TokenForkProtocol(cluster, permissions, tokens, transport, new TraceService());
    }

    @Test
    void asksOnlyForTheRemoteToken() throws Exception {
        when(permissions.acquire(List.of(1, 3))).thenReturn(permissionLease);
        when(tokens.owns(anyInt())).thenReturn(true);

        protocol.acquire(List.of(3, 1));

        verify(transport).requestTokenTransfer(eq(3), eq(1), anyString(), eq(3));
        verify(transport, never()).requestTokenTransfer(eq(1), anyInt(), anyString(), anyInt());
    }

    @Test
    void releaseReturnsTheTokenAndThePermissionOnlyOnce() throws Exception {
        when(permissions.acquire(List.of(1, 3))).thenReturn(permissionLease);
        when(tokens.owns(anyInt())).thenReturn(true);
        ForkLease lease = protocol.acquire(List.of(1, 3));

        lease.close();
        lease.close();

        verify(tokens, times(1)).transferTo(eq(3), eq(3), anyString());
        verify(permissionLease, times(1)).close();
    }

    @Test
    void missingTokenReleasesThePermission() throws Exception {
        when(permissions.acquire(List.of(1, 3))).thenReturn(permissionLease);
        when(tokens.owns(1)).thenReturn(true);
        when(tokens.owns(3)).thenReturn(false);

        assertThrows(IllegalStateException.class, () -> protocol.acquire(List.of(1, 3)));

        verify(permissionLease).close();
        verify(tokens, never()).transferTo(anyInt(), anyInt(), anyString());
    }

    @Test
    void failureOnSecondTokenReturnsTheFirstOne() throws Exception {
        when(permissions.acquire(List.of(2, 3))).thenReturn(permissionLease);
        when(tokens.owns(2)).thenReturn(true);
        doThrow(new IllegalStateException("P3 injoignable"))
                .when(transport).requestTokenTransfer(eq(3), eq(1), anyString(), eq(3));

        assertThrows(IllegalStateException.class, () -> protocol.acquire(List.of(2, 3)));

        verify(tokens).transferTo(eq(2), eq(2), anyString());
        verify(permissionLease).close();
    }

    @Test
    void rejectsTwiceTheSameForkBeforeAskingAnyone() {
        assertThrows(IllegalArgumentException.class, () -> protocol.acquire(List.of(1, 1)));

        verifyNoInteractions(permissions, transport, tokens);
    }
}
