package com.test.demo.distributed;

import java.util.List;

public interface DistributedForkProtocol {
    ForkLease acquire(List<Integer> forkIds) throws InterruptedException;

    String mode();
}
