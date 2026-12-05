package com.test.demo.distributed;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public record RequestMessage(String requestId, int requesterId, long timestamp, List<Integer> forkIds) {
    public RequestMessage {
        forkIds = forkIds == null
                ? List.of()
                : Collections.unmodifiableList(new ArrayList<>(forkIds));
    }
}
