package com.github.hotlist.flink.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * Lightweight Flink 2.3.1 Sink V2 implementation for batched JDBC upserts into MySQL 8.4.
 */
public class MySqlUpsertSink<T> implements Sink<T> {

    private static final long serialVersionUID = 1L;

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String sql;
    private final JdbcStatementBinder<T> binder;
    private final int batchSize;

    public MySqlUpsertSink(
            String jdbcUrl,
            String username,
            String password,
            String sql,
            JdbcStatementBinder<T> binder,
            int batchSize) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.sql = sql;
        this.binder = binder;
        this.batchSize = Math.max(1, batchSize);
    }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) throws IOException {
        return new MySqlSinkWriter<>(jdbcUrl, username, password, sql, binder, batchSize);
    }

    private static final class MySqlSinkWriter<T> implements SinkWriter<T> {

        private final String jdbcUrl;
        private final String username;
        private final String password;
        private final String sql;
        private final JdbcStatementBinder<T> binder;
        private final int batchSize;

        private Connection connection;
        private PreparedStatement statement;
        private int pendingCount;

        private MySqlSinkWriter(
                String jdbcUrl,
                String username,
                String password,
                String sql,
                JdbcStatementBinder<T> binder,
                int batchSize) throws IOException {
            this.jdbcUrl = jdbcUrl;
            this.username = username;
            this.password = password;
            this.sql = sql;
            this.binder = binder;
            this.batchSize = batchSize;
            connect();
        }

        private void connect() throws IOException {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver");
                this.connection = DriverManager.getConnection(jdbcUrl, username, password);
                this.connection.setAutoCommit(false);
                this.statement = connection.prepareStatement(sql);
            } catch (Exception ex) {
                throw new IOException("Failed to initialize MySQL connection for sink", ex);
            }
        }

        private void ensureConnected() throws IOException {
            try {
                if (connection == null || connection.isClosed() || !connection.isValid(3)) {
                    closeQuietly();
                    connect();
                }
            } catch (SQLException ex) {
                closeQuietly();
                connect();
            }
        }

        @Override
        public void write(T element, Context context) throws IOException {
            ensureConnected();
            try {
                binder.bind(statement, element);
                statement.addBatch();
                pendingCount++;
                if (pendingCount >= batchSize) {
                    executeBatch();
                }
            } catch (SQLException ex) {
                throw new IOException("Failed to bind or batch MySQL upsert statement", ex);
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            if (pendingCount > 0) {
                executeBatch();
            }
        }

        private void executeBatch() throws IOException {
            try {
                statement.executeBatch();
                connection.commit();
                pendingCount = 0;
            } catch (SQLException ex) {
                try {
                    if (connection != null) {
                        connection.rollback();
                    }
                } catch (SQLException ignored) {
                }
                throw new IOException("Failed to execute MySQL upsert batch", ex);
            }
        }

        @Override
        public void close() throws Exception {
            try {
                flush(true);
            } finally {
                closeQuietly();
            }
        }

        private void closeQuietly() {
            if (statement != null) {
                try {
                    statement.close();
                } catch (SQLException ignored) {
                }
                statement = null;
            }
            if (connection != null) {
                try {
                    connection.close();
                } catch (SQLException ignored) {
                }
                connection = null;
            }
        }
    }
}
