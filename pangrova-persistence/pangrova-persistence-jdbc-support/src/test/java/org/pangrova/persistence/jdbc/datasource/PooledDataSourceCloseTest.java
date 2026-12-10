package org.pangrova.persistence.jdbc.datasource;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PooledDataSourceCloseTest {

    @Test
    void closeRetiresThePoolThisFactoryCreated() {
        var pool = new HikariDataSource();
        pool.setPoolName("pangrova-close-contract");

        PooledDataSourceFactory.close(pool);

        assertThat(pool.isClosed()).isTrue();
    }

    @Test
    void closeRejectsADataSourceThisFactoryDidNotCreate() {
        var foreign = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, args) -> {
                    throw new UnsupportedOperationException(method.getName());
                });

        assertThatThrownBy(() -> PooledDataSourceFactory.close(foreign))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not created by PooledDataSourceFactory");
    }

    @Test
    void closeRejectsAMissingPoolInsteadOfReportingSuccess() {
        assertThatThrownBy(() -> PooledDataSourceFactory.close(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("dataSource");
    }
}
