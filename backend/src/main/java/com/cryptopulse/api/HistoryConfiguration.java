package com.cryptopulse.api;

import java.io.IOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "api.history.enabled", havingValue = "true")
class HistoryConfiguration {
    @Bean(destroyMethod = "close")
    @Lazy
    Connection historyConnection(@Value("${api.history.zookeeper-quorum}") String quorum,
            @Value("${api.history.zookeeper-port}") int port,
            @Value("${api.history.zookeeper-znode}") String znode) throws IOException {
        var config = HBaseConfiguration.create();
        config.set("hbase.zookeeper.quorum", quorum);
        config.setInt("hbase.zookeeper.property.clientPort", port);
        config.set("zookeeper.znode.parent", znode);
        config.setInt("hbase.client.operation.timeout", 5_000);
        config.setInt("hbase.client.meta.operation.timeout", 5_000);
        config.setInt("hbase.client.scanner.timeout.period", 5_000);
        config.setInt("hbase.rpc.timeout", 3_000);
        config.setInt("hbase.client.retries.number", 2);
        config.setInt("zookeeper.session.timeout", 5_000);
        // Let HBase retry the operation without adding a retry loop to each ZooKeeper lookup.
        config.setInt("zookeeper.recovery.retry", 0);
        return ConnectionFactory.createConnection(config);
    }

    @Bean
    HealthIndicator hbaseHealthIndicator(HistoryRepository history) {
        return () -> {
            try {
                return history.tablesAvailable() ? Health.up().build() : Health.down().build();
            } catch (IOException | HistoryRepository.Unavailable e) {
                return Health.down().build();
            }
        };
    }
}
