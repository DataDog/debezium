/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.util.Threads;

/**
 * Detects a replication stream whose socket is silently dead and aborts it.
 * <p>
 * When the node hosting the proxy that carries the replication connection disappears without sending FIN/RST,
 * the client keeps writing status updates into a black hole. The non-blocking read never fails, and the kernel only
 * gives up after {@code tcp_retries2} (~15 minutes). Meanwhile the server has already terminated the walsender and
 * reports the slot as inactive. The watchdog asks the server, over its own connection, whether the slot is still
 * active, and aborts the stream connections once it has been inactive for a number of consecutive checks, so the
 * task fails fast and gets restarted.
 */
public class ReplicationStreamWatchdog implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReplicationStreamWatchdog.class);

    private static final String THREAD_NAME = "stream-watchdog";
    private static final String SLOT_ACTIVE_QUERY = "SELECT active FROM pg_replication_slots WHERE slot_name = ?";

    /**
     * Reports whether the replication slot is active on the server.
     */
    public interface SlotActivityProbe extends AutoCloseable {

        /**
         * @return {@code true} if the slot is active, {@code false} if it is inactive, {@code null} if it does not exist
         * @throws SQLException if the probe itself could not reach the server
         */
        Boolean isSlotActive() throws SQLException;

        /**
         * Drops any state (e.g. a broken connection) so that the next check starts afresh.
         */
        void reset();

        @Override
        void close();
    }

    /**
     * A connection that can be forcibly closed from another thread.
     */
    @FunctionalInterface
    public interface Abortable {
        void abort() throws SQLException;
    }

    private final String slotName;
    private final SlotActivityProbe probe;
    private final List<Abortable> targets;
    private final int inactiveChecksThreshold;
    private final Duration checkInterval;
    private final ScheduledExecutorService executor;

    private int consecutiveInactiveChecks = 0;
    private volatile String tripReason;

    ReplicationStreamWatchdog(String slotName, SlotActivityProbe probe, List<Abortable> targets, int inactiveChecksThreshold,
                              Duration checkInterval, ScheduledExecutorService executor) {
        this.slotName = slotName;
        this.probe = probe;
        this.targets = List.copyOf(targets);
        this.inactiveChecksThreshold = inactiveChecksThreshold;
        this.checkInterval = checkInterval;
        this.executor = executor;
    }

    public static ReplicationStreamWatchdog start(PostgresConnectorConfig connectorConfig, List<Abortable> targets) {
        final ReplicationStreamWatchdog watchdog = new ReplicationStreamWatchdog(
                connectorConfig.slotName(),
                new JdbcSlotActivityProbe(connectorConfig),
                targets,
                connectorConfig.streamWatchdogInactiveChecks(),
                connectorConfig.streamWatchdogCheckInterval(),
                Threads.newSingleThreadScheduledExecutor(PostgresConnector.class, connectorConfig.getLogicalName(), THREAD_NAME, true));
        watchdog.schedule();
        return watchdog;
    }

    /**
     * Wraps a raw JDBC connection so that it can be aborted without taking any lock held by a thread blocked on it.
     */
    public static Abortable abortable(Connection connection) {
        return () -> connection.abort(Runnable::run);
    }

    void schedule() {
        LOGGER.info("Starting replication stream watchdog for slot '{}' (check interval {}, {} consecutive inactive checks)",
                slotName, checkInterval, inactiveChecksThreshold);
        executor.scheduleWithFixedDelay(this::checkOnce, checkInterval.toMillis(), checkInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    void checkOnce() {
        if (hasTripped()) {
            return;
        }
        final Boolean active;
        try {
            active = probe.isSlotActive();
        }
        catch (Exception e) {
            LOGGER.warn("Replication stream watchdog could not check slot '{}', will retry: {}", slotName, e.getMessage());
            probe.reset();
            return;
        }

        if (Boolean.TRUE.equals(active)) {
            if (consecutiveInactiveChecks > 0) {
                LOGGER.info("Replication slot '{}' is active again", slotName);
            }
            consecutiveInactiveChecks = 0;
            return;
        }

        consecutiveInactiveChecks++;
        final String state = active == null ? "missing" : "inactive";
        LOGGER.warn("Replication slot '{}' is {} on the server while streaming ({}/{})", slotName, state, consecutiveInactiveChecks,
                inactiveChecksThreshold);
        if (consecutiveInactiveChecks >= inactiveChecksThreshold) {
            trip(String.format("Replication slot '%s' was %s for %d consecutive checks %s apart; the replication connection is considered dead",
                    slotName, state, consecutiveInactiveChecks, checkInterval));
        }
    }

    private void trip(String reason) {
        tripReason = reason;
        LOGGER.error("{}. Aborting the stream connections.", reason);
        for (Abortable target : targets) {
            try {
                target.abort();
            }
            catch (Exception e) {
                LOGGER.warn("Failed to abort connection", e);
            }
        }
    }

    public boolean hasTripped() {
        return tripReason != null;
    }

    public String tripReason() {
        return tripReason;
    }

    @Override
    public void close() {
        executor.shutdownNow();
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        probe.close();
    }

    static class JdbcSlotActivityProbe implements SlotActivityProbe {

        private final JdbcConfiguration jdbcConfig;
        private final String slotName;
        private PostgresConnection connection;

        JdbcSlotActivityProbe(PostgresConnectorConfig connectorConfig) {
            // pgjdbc expects these timeouts in seconds
            final String timeoutSeconds = String.valueOf(Math.max(1, connectorConfig.streamWatchdogQueryTimeout().toSeconds()));
            this.jdbcConfig = JdbcConfiguration.adapt(connectorConfig.getJdbcConfig().edit()
                    .with("connectTimeout", timeoutSeconds)
                    .with("socketTimeout", timeoutSeconds)
                    .build());
            this.slotName = connectorConfig.slotName();
        }

        @Override
        public Boolean isSlotActive() throws SQLException {
            if (connection == null) {
                connection = new PostgresConnection(jdbcConfig, PostgresConnection.CONNECTION_STREAM_WATCHDOG);
            }
            return connection.prepareQueryAndMap(SLOT_ACTIVE_QUERY,
                    statement -> statement.setString(1, slotName),
                    rs -> rs.next() ? rs.getBoolean(1) : null);
        }

        @Override
        public void reset() {
            close();
        }

        @Override
        public void close() {
            if (connection != null) {
                try {
                    connection.close();
                }
                catch (Exception e) {
                    LOGGER.debug("Error while closing the watchdog connection", e);
                }
                connection = null;
            }
        }
    }
}
