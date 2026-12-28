/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql.connection;

import java.io.FileDescriptor;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketImpl;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.net.SocketFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sun.jna.Library;
import com.sun.jna.Memory;
import com.sun.jna.Native;
import com.sun.jna.Platform;
import com.sun.jna.Pointer;
import com.sun.jna.ptr.IntByReference;

/**
 * pgjdbc {@link SocketFactory} that sets {@code TCP_USER_TIMEOUT} on every socket it creates.
 * <p>
 * Configured through {@code driver.socketFactory}, with the timeout in milliseconds in {@code driver.socketFactoryArg}.
 * The JDK has no API for this option, so it is set with {@code setsockopt} through JNA on the socket's file descriptor.
 * Reading the descriptor requires the JVM to run with:
 * {@code --add-opens java.base/java.net=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED
 * --add-opens java.base/java.io=ALL-UNNAMED}.
 * <p>
 * The kernel aborts the connection once sent data stays unacknowledged for longer than the timeout, instead of
 * retransmitting for {@code tcp_retries2} (~15 minutes). Idle connections are not affected. If the option cannot be
 * set (non-Linux platform, missing JVM flags), the socket is used without it.
 */
public class TcpUserTimeoutSocketFactory extends SocketFactory {

    private static final Logger LOGGER = LoggerFactory.getLogger(TcpUserTimeoutSocketFactory.class);

    public static final int DEFAULT_TIMEOUT_MS = 60_000;

    private static final int IPPROTO_TCP = 6;
    private static final int TCP_USER_TIMEOUT = 18;

    private static final AtomicBoolean UNAVAILABLE_LOGGED = new AtomicBoolean();

    private final int timeoutMs;

    public TcpUserTimeoutSocketFactory() {
        this(DEFAULT_TIMEOUT_MS);
    }

    /**
     * Constructor used by pgjdbc, which passes {@code socketFactoryArg}.
     */
    public TcpUserTimeoutSocketFactory(String timeoutMs) {
        this(parseTimeout(timeoutMs));
    }

    TcpUserTimeoutSocketFactory(int timeoutMs) {
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("TCP_USER_TIMEOUT must be positive, got " + timeoutMs);
        }
        this.timeoutMs = timeoutMs;
    }

    static int parseTimeout(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_TIMEOUT_MS;
        }
        return Integer.parseInt(value.trim());
    }

    int timeoutMs() {
        return timeoutMs;
    }

    @Override
    public Socket createSocket() {
        return new UserTimeoutSocket(timeoutMs);
    }

    @Override
    public Socket createSocket(String host, int port) throws IOException {
        return connect(new InetSocketAddress(host, port), null);
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localHost, int localPort) throws IOException {
        return connect(new InetSocketAddress(host, port), new InetSocketAddress(localHost, localPort));
    }

    @Override
    public Socket createSocket(InetAddress host, int port) throws IOException {
        return connect(new InetSocketAddress(host, port), null);
    }

    @Override
    public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) throws IOException {
        return connect(new InetSocketAddress(address, port), new InetSocketAddress(localAddress, localPort));
    }

    private Socket connect(SocketAddress remote, SocketAddress local) throws IOException {
        Socket socket = createSocket();
        try {
            if (local != null) {
                socket.bind(local);
            }
            socket.connect(remote);
            return socket;
        }
        catch (IOException e) {
            socket.close();
            throw e;
        }
    }

    /**
     * Sets {@code TCP_USER_TIMEOUT} on a connected socket.
     *
     * @return the value read back from the kernel, or {@code -1} if the option could not be set
     */
    static int apply(Socket socket, int timeoutMs) {
        if (!Platform.isLinux()) {
            logUnavailable("TCP_USER_TIMEOUT is only supported on Linux", null);
            return -1;
        }
        try {
            int fd = FileDescriptors.of(socket);
            IntByReference value = new IntByReference(timeoutMs);
            if (LibC.INSTANCE.setsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, value.getPointer(), Integer.BYTES) != 0) {
                LOGGER.warn("setsockopt(TCP_USER_TIMEOUT) failed on socket to {}: errno {}", socket.getRemoteSocketAddress(), Native.getLastError());
                return -1;
            }
            Memory readBack = new Memory(Integer.BYTES);
            IntByReference length = new IntByReference(Integer.BYTES);
            int effective = LibC.INSTANCE.getsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, readBack, length) == 0 ? readBack.getInt(0) : -1;
            LOGGER.info("TCP_USER_TIMEOUT set to {} ms on socket {} -> {}", effective, socket.getLocalSocketAddress(), socket.getRemoteSocketAddress());
            return effective;
        }
        catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
            logUnavailable("Could not set TCP_USER_TIMEOUT, using the kernel default", e);
            return -1;
        }
    }

    private static void logUnavailable(String message, Throwable cause) {
        if (UNAVAILABLE_LOGGED.compareAndSet(false, true)) {
            LOGGER.warn("{}; sockets to PostgreSQL will rely on tcp_retries2 to detect a dead peer", message, cause);
        }
    }

    private static final class UserTimeoutSocket extends Socket {

        private final int timeoutMs;

        UserTimeoutSocket(int timeoutMs) {
            this.timeoutMs = timeoutMs;
        }

        @Override
        public void connect(SocketAddress endpoint, int timeout) throws IOException {
            super.connect(endpoint, timeout);
            apply(this, timeoutMs);
        }
    }

    private interface LibC extends Library {
        LibC INSTANCE = Native.load(Platform.C_LIBRARY_NAME, LibC.class);

        int setsockopt(int fd, int level, int optname, Pointer optval, int optlen);

        int getsockopt(int fd, int level, int optname, Pointer optval, IntByReference optlen);
    }

    private static final class FileDescriptors {

        private static final Field SOCKET_IMPL;
        private static final Field FD_INT;

        static {
            try {
                SOCKET_IMPL = Socket.class.getDeclaredField("impl");
                SOCKET_IMPL.setAccessible(true);
                FD_INT = FileDescriptor.class.getDeclaredField("fd");
                FD_INT.setAccessible(true);
            }
            catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        static int of(Socket socket) throws ReflectiveOperationException {
            Object impl = SOCKET_IMPL.get(socket);
            Integer fd = find(impl, 3);
            if (fd == null) {
                throw new NoSuchFieldException("No valid file descriptor found in " + impl.getClass().getName());
            }
            return fd;
        }

        // Plain sockets wrap the platform implementation (e.g. SocksSocketImpl delegating to NioSocketImpl).
        private static Integer find(Object impl, int depth) throws ReflectiveOperationException {
            List<Object> delegates = new ArrayList<>();
            for (Class<?> type = impl.getClass(); type != null; type = type.getSuperclass()) {
                for (Field field : type.getDeclaredFields()) {
                    if (Modifier.isStatic(field.getModifiers())) {
                        continue;
                    }
                    if (field.getType() == FileDescriptor.class) {
                        field.setAccessible(true);
                        FileDescriptor descriptor = (FileDescriptor) field.get(impl);
                        if (descriptor != null && descriptor.valid()) {
                            return FD_INT.getInt(descriptor);
                        }
                    }
                    else if (SocketImpl.class.isAssignableFrom(field.getType())) {
                        field.setAccessible(true);
                        Object delegate = field.get(impl);
                        if (delegate != null && delegate != impl) {
                            delegates.add(delegate);
                        }
                    }
                }
            }
            if (depth > 0) {
                for (Object delegate : delegates) {
                    Integer fd = find(delegate, depth - 1);
                    if (fd != null) {
                        return fd;
                    }
                }
            }
            return null;
        }
    }
}
