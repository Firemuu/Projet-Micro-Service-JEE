package com.test.demo.distributed;

public interface ForkLease extends AutoCloseable {
    @Override
    void close();
}
