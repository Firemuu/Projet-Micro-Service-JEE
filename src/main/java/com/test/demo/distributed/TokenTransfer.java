package com.test.demo.distributed;

public record TokenTransfer(String transferId, int forkId, int fromId, int toId) {
}
