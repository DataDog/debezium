/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig.SnapshotMode;
import io.debezium.jdbc.JdbcConfiguration;

/**
 * Verifies that the connector sends {@code database.connection.dbname} on every connection through a byte relay that
 * routes it to the physical database named by {@code database.dbname}, as a pg-proxy logical_replication alias does.
 * The upstream slot query, which matches {@code pg_replication_slots.database} against {@code database.dbname}, finds
 * the existing slot, so no slot is created, and emitted events report the physical database.
 */
public class PostgresConnectionDatabaseNameIT extends AbstractRecordsProducerTest {

    private static final String CONNECTION_DATABASE = "logical_postgres";
    private static final String PHYSICAL_DATABASE = TestHelper.TEST_DATABASE;
    private static final String SETUP_TABLES = "DROP SCHEMA IF EXISTS s1 CASCADE;"
            + "CREATE SCHEMA s1;"
            + "CREATE TABLE s1.a (pk SERIAL, aa integer, PRIMARY KEY(pk));";

    private DatabaseRenamingProxy proxy;

    @Before
    public void before() throws Exception {
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();
        TestHelper.dropAllSchemas();
        TestHelper.execute(SETUP_TABLES);
        TestHelper.createPublicationForAllTables();
        TestHelper.createDefaultReplicationSlot();

        JdbcConfiguration backend = TestHelper.defaultJdbcConfig();
        proxy = new DatabaseRenamingProxy(backend.getHostname(), backend.getPort(), CONNECTION_DATABASE, PHYSICAL_DATABASE);
        initializeConnectorTestFramework();
    }

    @After
    public void after() throws Exception {
        stopConnector();
        if (proxy != null) {
            proxy.close();
        }
        TestHelper.dropDefaultReplicationSlot();
        TestHelper.dropPublication();
    }

    @Test
    public void shouldConnectWithConnectionDatabaseNameAndStreamFromExistingSlot() throws Exception {
        start(PostgresConnector.class, proxiedConfig().build());
        assertConnectorIsRunning();
        waitForStreamingRunning("postgres", TestHelper.TEST_SERVER);

        TestHelper.execute("INSERT INTO s1.a (aa) VALUES (1);");

        List<SourceRecord> records = consumeRecordsByTopic(1).recordsForTopic(TestHelper.topicName("s1.a"));
        assertThat(records).hasSize(1);
        Struct source = ((Struct) records.get(0).value()).getStruct("source");
        assertThat(source.getString("db")).isEqualTo(PHYSICAL_DATABASE);
        assertThat(proxy.queries()).anyMatch(query -> query.contains("from pg_replication_slots where slot_name = $1 and database = $2"));
        assertThat(proxy.queries()).noneMatch(DatabaseRenamingProxy::createsSlot);
        assertThat(proxy.startupDatabases()).isNotEmpty().containsOnly(CONNECTION_DATABASE);
        assertThat(proxy.replicationStartups()).isPositive();
    }

    private Configuration.Builder proxiedConfig() {
        return TestHelper.defaultConfig()
                .with(PostgresConnectorConfig.HOSTNAME, InetAddress.getLoopbackAddress().getHostAddress())
                .with(PostgresConnectorConfig.PORT, proxy.port())
                .with(PostgresConnectorConfig.DATABASE_NAME, PHYSICAL_DATABASE)
                .with(PostgresConnectorConfig.DATABASE_CONNECTION_NAME, CONNECTION_DATABASE)
                .with(PostgresConnectorConfig.SNAPSHOT_MODE, SnapshotMode.NO_DATA)
                .with(PostgresConnectorConfig.DROP_SLOT_ON_STOP, false);
    }

    /**
     * Minimal PostgreSQL wire-protocol proxy. It rewrites the {@code database} startup parameter from a logical name
     * to a physical one and records the startup databases and SQL sent by clients, then relays both directions unchanged.
     */
    static final class DatabaseRenamingProxy implements AutoCloseable {

        private static final int SSL_REQUEST = 80877103;
        private static final int GSSENC_REQUEST = 80877104;
        private static final int PROTOCOL_MAJOR_3 = 3;

        private final String backendHost;
        private final int backendPort;
        private final String logicalDatabase;
        private final String physicalDatabase;
        private final ServerSocket serverSocket;
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final List<String> queries = new CopyOnWriteArrayList<>();
        private final List<String> startupDatabases = new CopyOnWriteArrayList<>();
        private final AtomicInteger replicationStartups = new AtomicInteger();

        DatabaseRenamingProxy(String backendHost, int backendPort, String logicalDatabase, String physicalDatabase) throws IOException {
            this.backendHost = backendHost;
            this.backendPort = backendPort;
            this.logicalDatabase = logicalDatabase;
            this.physicalDatabase = physicalDatabase;
            this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            executor.submit(this::acceptConnections);
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        List<String> queries() {
            return queries;
        }

        List<String> startupDatabases() {
            return startupDatabases;
        }

        int replicationStartups() {
            return replicationStartups.get();
        }

        static boolean createsSlot(String query) {
            return query.contains("CREATE_REPLICATION_SLOT") || query.contains("pg_create_logical_replication_slot");
        }

        private void acceptConnections() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket client = serverSocket.accept();
                    sockets.add(client);
                    executor.submit(() -> relay(client));
                }
                catch (IOException e) {
                    return;
                }
            }
        }

        private void relay(Socket client) {
            try (client; Socket backend = new Socket(backendHost, backendPort)) {
                sockets.add(backend);
                DataInputStream clientIn = new DataInputStream(new BufferedInputStream(client.getInputStream()));
                DataOutputStream backendOut = new DataOutputStream(new BufferedOutputStream(backend.getOutputStream()));
                forwardStartup(clientIn, client.getOutputStream(), backendOut);
                executor.submit(() -> {
                    backend.getInputStream().transferTo(client.getOutputStream());
                    return null;
                });
                forwardClientMessages(clientIn, backendOut);
            }
            catch (IOException e) {
                // Either side closed the connection.
            }
        }

        private void forwardStartup(DataInputStream in, OutputStream clientOut, DataOutputStream backendOut) throws IOException {
            while (true) {
                int length = in.readInt();
                int code = in.readInt();
                byte[] payload = in.readNBytes(length - 8);
                if (code == SSL_REQUEST || code == GSSENC_REQUEST) {
                    clientOut.write('N');
                    clientOut.flush();
                    continue;
                }
                if ((code >>> 16) == PROTOCOL_MAJOR_3) {
                    payload = renameDatabase(payload);
                }
                backendOut.writeInt(8 + payload.length);
                backendOut.writeInt(code);
                backendOut.write(payload);
                backendOut.flush();
                return;
            }
        }

        private byte[] renameDatabase(byte[] parameters) {
            List<String> parts = new ArrayList<>();
            int start = 0;
            for (int i = 0; i < parameters.length; i++) {
                if (parameters[i] == 0) {
                    parts.add(new String(parameters, start, i - start, UTF_8));
                    start = i + 1;
                }
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (int i = 0; i + 1 < parts.size(); i += 2) {
                String key = parts.get(i);
                String value = parts.get(i + 1);
                if (key.equals("database")) {
                    startupDatabases.add(value);
                    if (value.equals(logicalDatabase)) {
                        value = physicalDatabase;
                    }
                }
                else if (key.equals("replication") && value.equals("database")) {
                    replicationStartups.incrementAndGet();
                }
                out.writeBytes(key.getBytes(UTF_8));
                out.write(0);
                out.writeBytes(value.getBytes(UTF_8));
                out.write(0);
            }
            out.write(0);
            return out.toByteArray();
        }

        private void forwardClientMessages(DataInputStream in, DataOutputStream backendOut) throws IOException {
            int type;
            while ((type = in.read()) >= 0) {
                int length = in.readInt();
                byte[] body = in.readNBytes(length - 4);
                if (type == 'Q') {
                    queries.add(cString(body, 0));
                }
                else if (type == 'P') {
                    // Parse: statement name, then the query text
                    queries.add(cString(body, cString(body, 0).getBytes(UTF_8).length + 1));
                }
                backendOut.writeByte(type);
                backendOut.writeInt(length);
                backendOut.write(body);
                backendOut.flush();
            }
        }

        private static String cString(byte[] bytes, int offset) {
            int end = offset;
            while (end < bytes.length && bytes[end] != 0) {
                end++;
            }
            return new String(bytes, offset, end - offset, UTF_8);
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            executor.shutdownNow();
        }
    }
}
