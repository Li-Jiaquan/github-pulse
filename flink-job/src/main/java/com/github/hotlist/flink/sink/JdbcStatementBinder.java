package com.github.hotlist.flink.sink;

import java.io.Serializable;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * Serializable binder for populating JDBC {@link PreparedStatement} parameters.
 */
@FunctionalInterface
public interface JdbcStatementBinder<T> extends Serializable {

    void bind(PreparedStatement ps, T record) throws SQLException;
}
