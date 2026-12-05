package com.test.demo.distributed;

import java.util.List;

public record EatResponse(int philosopherId, List<Integer> forkIds, String protocol,
                          long waitedMillis, long eatingMillis) {
}
