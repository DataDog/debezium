/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

import org.junit.Test;

public class TcpUserTimeoutSocketFactoryTest {

    @Test
    public void shouldUseDefaultTimeoutWhenArgIsMissing() {
        assertThat(new TcpUserTimeoutSocketFactory().timeoutMs()).isEqualTo(TcpUserTimeoutSocketFactory.DEFAULT_TIMEOUT_MS);
        assertThat(new TcpUserTimeoutSocketFactory((String) null).timeoutMs()).isEqualTo(TcpUserTimeoutSocketFactory.DEFAULT_TIMEOUT_MS);
        assertThat(new TcpUserTimeoutSocketFactory(" ").timeoutMs()).isEqualTo(TcpUserTimeoutSocketFactory.DEFAULT_TIMEOUT_MS);
    }

    @Test
    public void shouldParseTimeoutArg() {
        assertThat(new TcpUserTimeoutSocketFactory(" 30000 ").timeoutMs()).isEqualTo(30_000);
    }

    @Test
    public void shouldRejectNonPositiveTimeout() {
        assertThatThrownBy(() -> new TcpUserTimeoutSocketFactory("0")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TcpUserTimeoutSocketFactory("abc")).isInstanceOf(NumberFormatException.class);
    }

    @Test
    public void shouldConnectEvenIfTheOptionCannotBeSet() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                Socket socket = new TcpUserTimeoutSocketFactory("1000").createSocket()) {
            socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getLocalPort()), 5_000);
            try (Socket accepted = server.accept()) {
                socket.getOutputStream().write(42);
                assertThat(accepted.getInputStream().read()).isEqualTo(42);
            }
        }
    }
}
