package com.ecommerce.order.config;

import org.hibernate.cfg.AvailableSettings;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.springframework.boot.autoconfigure.orm.jpa.HibernatePropertiesCustomizer;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Thread-safe Hibernate StatementInspector to count exact SQL queries executed
 * by a single HTTP request thread (unaffected by background
 * OutboxRelayScheduler threads).
 */
@Component
public class SqlQueryCounter implements StatementInspector, HibernatePropertiesCustomizer {

    private static final ThreadLocal<Integer> QUERY_COUNT = new ThreadLocal<>();

    public void start() {
        QUERY_COUNT.set(0);
    }

    public int stopAndGetCount() {
        Integer count = QUERY_COUNT.get();
        QUERY_COUNT.remove();
        return count == null ? 0 : count;
    }

    @Override
    public String inspect(String sql) {
        Integer count = QUERY_COUNT.get();
        if (count != null) {
            QUERY_COUNT.set(count + 1);
        }
        return sql;
    }

    @Override
    public void customize(Map<String, Object> hibernateProperties) {
        hibernateProperties.put(AvailableSettings.STATEMENT_INSPECTOR, this);
    }
}
