package com.test.demo.distributed;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
public class DistributedConfiguration {
    @Bean
    ClusterProperties clusterProperties(
            @Value("${philosopher.id}") int philosopherId,
            @Value("${cluster.members}") String members) {
        return new ClusterProperties(philosopherId, members);
    }

    @Bean
    RestClient peerRestClient(@Value("${protocol.http-timeout-ms:600000}") int timeoutMillis) {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("protocol.http-timeout-ms must be positive");
        }
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(2_000);
        requestFactory.setReadTimeout(timeoutMillis);
        return RestClient.builder().requestFactory(requestFactory).build();
    }

    @Bean(destroyMethod = "close")
    ExecutorService peerExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }
}
