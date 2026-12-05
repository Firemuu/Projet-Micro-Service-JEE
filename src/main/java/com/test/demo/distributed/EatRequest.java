package com.test.demo.distributed;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public record EatRequest(List<Integer> forkIds, long durationMillis) {
    public EatRequest {
        forkIds = forkIds == null
                ? List.of()
                : Collections.unmodifiableList(new ArrayList<>(forkIds));
    }
}
