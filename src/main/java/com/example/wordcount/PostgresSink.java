package com.example.wordcount;

import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Timestamp;

/**
 * Writes (windowStart, windowEnd, word, count) tuples to the word_counts table.
 * Connection settings are read from the POSTGRES_URL, POSTGRES_USER and POSTGRES_PASSWORD environment variables.
 */
public class PostgresSink extends RichSinkFunction<Tuple4<Long, Long, String, Long>> {

    private static final String INSERT_SQL =
            "INSERT INTO word_counts (window_start, window_end, word, word_count) VALUES (?, ?, ?, ?)";

    private transient Connection connection;
    private transient PreparedStatement statement;

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                System.getenv("POSTGRES_URL"),
                System.getenv("POSTGRES_USER"),
                System.getenv("POSTGRES_PASSWORD"));
        statement = connection.prepareStatement(INSERT_SQL);
    }

    @Override
    public void invoke(Tuple4<Long, Long, String, Long> row, Context context) throws Exception {
        statement.setTimestamp(1, new Timestamp(row.f0));
        statement.setTimestamp(2, new Timestamp(row.f1));
        statement.setString(3, row.f2);
        statement.setLong(4, row.f3);
        statement.executeUpdate();
    }

    @Override
    public void close() throws Exception {
        if (statement != null) {
            statement.close();
        }
        if (connection != null) {
            connection.close();
        }
    }
}
