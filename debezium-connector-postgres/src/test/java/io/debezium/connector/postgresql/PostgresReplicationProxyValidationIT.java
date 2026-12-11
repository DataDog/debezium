/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.apache.kafka.common.config.ConfigValue;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import io.debezium.config.Configuration;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.relational.RelationalDatabaseConnectorConfig;

/**
 * Verifies that a SQL login without the REPLICATION attribute passes connector validation in replication proxy mode,
 * where the proxy, not the SQL login, authorizes replication.
 */
public class PostgresReplicationProxyValidationIT {

    private static final String ROLE = "proxy_sql_login";
    private static final String PASSWORD = "proxy_sql_password";
    private static final String MISSING_REPLICATION_ROLE = "Postgres roles LOGIN and REPLICATION are not assigned";

    @Before
    public void before() {
        TestHelper.execute("DROP ROLE IF EXISTS " + ROLE + ";"
                + "CREATE ROLE " + ROLE + " LOGIN NOREPLICATION PASSWORD '" + PASSWORD + "';");
    }

    @After
    public void after() {
        TestHelper.execute("DROP ROLE IF EXISTS " + ROLE + ";");
    }

    @Test
    public void shouldSkipReplicationRoleCheckInProxyMode() {
        LogInterceptor logInterceptor = new LogInterceptor(PostgresConnector.class);
        assertThat(hostnameErrors(sqlLoginConfig().with(PostgresConnectorConfig.REPLICATION_CONNECTION_PROXY, true))).isEmpty();
        assertThat(logInterceptor.containsErrorMessage(MISSING_REPLICATION_ROLE)).isFalse();
    }

    @Test
    public void shouldReportMissingReplicationRoleOutsideProxyMode() {
        LogInterceptor logInterceptor = new LogInterceptor(PostgresConnector.class);
        assertThat(hostnameErrors(sqlLoginConfig())).isEmpty();
        assertThat(logInterceptor.containsErrorMessage(MISSING_REPLICATION_ROLE)).isTrue();
    }

    private static Configuration.Builder sqlLoginConfig() {
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.USER, ROLE)
                .with(PostgresConnectorConfig.PASSWORD, PASSWORD)
                .with(PostgresConnectorConfig.PLUGIN_NAME, "pgoutput")
                .with(PostgresConnectorConfig.PUBLICATION_AUTOCREATE_MODE, "disabled")
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, false);
    }

    private static List<String> hostnameErrors(Configuration.Builder config) {
        return new PostgresConnector().validate(config.build().asMap()).configValues().stream()
                .filter(value -> value.name().equals(RelationalDatabaseConnectorConfig.HOSTNAME.name()))
                .findFirst()
                .map(ConfigValue::errorMessages)
                .orElseThrow();
    }
}
