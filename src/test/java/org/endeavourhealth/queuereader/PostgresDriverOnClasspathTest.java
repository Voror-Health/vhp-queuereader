package org.endeavourhealth.queuereader;

import org.endeavourhealth.core.database.rdbms.ConnectionManager;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * ConnectionManager.isPostgreSQL() references org.postgresql.jdbc.PgConnection directly. When the PostgreSQL driver
 * was excluded, the subscriber filer failed with NoClassDefFoundError on the first subscriber message.
 */
class PostgresDriverOnClasspathTest {

    @Test
    void isPostgreSqlIsFalseForANonPostgresConnection() {
        Connection mysqlLike = (Connection) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("unwrap")) {
                        throw new SQLException("not a wrapper for " + args[0]);
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        assertFalse(ConnectionManager.isPostgreSQL(mysqlLike));
    }
}
