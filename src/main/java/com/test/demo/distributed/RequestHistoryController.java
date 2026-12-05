package com.test.demo.distributed;

import java.util.List;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
@ConditionalOnProperty(name = "protocol.mode", havingValue = "token", matchIfMissing = true)
public class RequestHistoryController {
    private final RicartAgrawalaService permissions;

    public RequestHistoryController(RicartAgrawalaService permissions) {
        this.permissions = permissions;
    }

    @GetMapping("/requests")
    public List<RequestMessage> requests() {
        return permissions.requestHistory();
    }
}
