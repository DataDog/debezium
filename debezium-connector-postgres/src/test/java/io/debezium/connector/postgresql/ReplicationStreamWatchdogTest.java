/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

public class ReplicationStreamWatchdogTest {

    private static final Object FAIL = new Object();

    private static class ScriptedProbe implements ReplicationStreamWatchdog.SlotActivityProbe {

        private final Deque<Object> answers;
        private int resets = 0;
        private boolean closed = false;

        ScriptedProbe(Object... answers) {
            this.answers = new LinkedList<>(Arrays.asList(answers));
        }

        @Override
        public Boolean isSlotActive() throws SQLException {
            final Object answer = answers.removeFirst();
            if (answer == FAIL) {
                throw new SQLException("connection refused");
            }
            return (Boolean) answer;
        }

        @Override
        public void reset() {
            resets++;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private final AtomicInteger aborts = new AtomicInteger();

    private ReplicationStreamWatchdog watchdog(ScriptedProbe probe, int threshold) {
        return new ReplicationStreamWatchdog("dbz_slot", probe, List.of(aborts::incrementAndGet, aborts::incrementAndGet), threshold,
                Duration.ofSeconds(15), Executors.newSingleThreadScheduledExecutor());
    }

    @Test
    public void shouldNotTripWhileSlotIsActive() {
        final ReplicationStreamWatchdog watchdog = watchdog(new ScriptedProbe(true, true, true), 2);
        watchdog.checkOnce();
        watchdog.checkOnce();
        watchdog.checkOnce();

        assertThat(watchdog.hasTripped()).isFalse();
        assertThat(aborts.get()).isZero();
    }

    @Test
    public void shouldTripAndAbortAllTargetsAfterConsecutiveInactiveChecks() {
        final ReplicationStreamWatchdog watchdog = watchdog(new ScriptedProbe(false, false), 2);
        watchdog.checkOnce();
        assertThat(watchdog.hasTripped()).isFalse();

        watchdog.checkOnce();
        assertThat(watchdog.hasTripped()).isTrue();
        assertThat(watchdog.tripReason()).contains("dbz_slot").contains("inactive");
        assertThat(aborts.get()).isEqualTo(2);
    }

    @Test
    public void shouldTreatMissingSlotAsInactive() {
        final ReplicationStreamWatchdog watchdog = watchdog(new ScriptedProbe(null, null), 2);
        watchdog.checkOnce();
        watchdog.checkOnce();

        assertThat(watchdog.hasTripped()).isTrue();
        assertThat(watchdog.tripReason()).contains("missing");
    }

    @Test
    public void shouldResetCounterWhenSlotBecomesActiveAgain() {
        final ReplicationStreamWatchdog watchdog = watchdog(new ScriptedProbe(false, true, false), 2);
        watchdog.checkOnce();
        watchdog.checkOnce();
        watchdog.checkOnce();

        assertThat(watchdog.hasTripped()).isFalse();
        assertThat(aborts.get()).isZero();
    }

    @Test
    public void shouldNotCountProbeFailuresAsInactive() {
        final ScriptedProbe probe = new ScriptedProbe(FAIL, FAIL, FAIL, false);
        final ReplicationStreamWatchdog watchdog = watchdog(probe, 2);
        watchdog.checkOnce();
        watchdog.checkOnce();
        watchdog.checkOnce();
        watchdog.checkOnce();

        assertThat(watchdog.hasTripped()).isFalse();
        assertThat(probe.resets).isEqualTo(3);
        assertThat(aborts.get()).isZero();
    }

    @Test
    public void shouldKeepAbortingRemainingTargetsWhenOneFails() {
        final ReplicationStreamWatchdog watchdog = new ReplicationStreamWatchdog("dbz_slot", new ScriptedProbe(false),
                List.of(() -> {
                    throw new SQLException("already closed");
                }, aborts::incrementAndGet), 1, Duration.ofSeconds(15), Executors.newSingleThreadScheduledExecutor());
        watchdog.checkOnce();

        assertThat(watchdog.hasTripped()).isTrue();
        assertThat(aborts.get()).isEqualTo(1);
    }

    @Test
    public void shouldStopCheckingOnceTripped() {
        final ScriptedProbe probe = new ScriptedProbe(false);
        final ReplicationStreamWatchdog watchdog = watchdog(probe, 1);
        watchdog.checkOnce();
        watchdog.checkOnce();

        assertThat(aborts.get()).isEqualTo(2);
        watchdog.close();
        assertThat(probe.closed).isTrue();
    }
}
