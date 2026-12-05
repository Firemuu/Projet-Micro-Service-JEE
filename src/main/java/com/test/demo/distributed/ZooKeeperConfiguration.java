package com.test.demo.distributed;

import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(name = "protocol.mode", havingValue = "zookeeper")
public class ZooKeeperConfiguration {
    @Bean(initMethod = "start", destroyMethod = "close")
    CuratorFramework curatorFramework(
            @Value("${zookeeper.connect-string}") String connectString) {
        RetryPolicy retryPolicy = new ExponentialBackoffRetry(1_000, 5);
        return CuratorFrameworkFactory.newClient(connectString, retryPolicy);
    }
}
