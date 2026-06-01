package io.github.nova0077;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import io.github.nova0077.config.DatabaseConfig;
import io.github.nova0077.pool.ConnectionPool;

public class Main {
    private String DB_URL = DatabaseConfig.URL;
    private String DB_USER = DatabaseConfig.USER;
    private String DB_PASSWORD = DatabaseConfig.PASSWORD;
    private Integer minPool = DatabaseConfig.minPool;
    private Integer maxPool = DatabaseConfig.maxPool;

    public void queryDatabase(Connection conn) {
        try (
            Statement stmt = conn.createStatement()
        ) {
            stmt.execute("SELECT 1");
        } catch (SQLException e) {
            e.printStackTrace();
        }
    }

    public void withoutConnectionPool(int numConnections) {
        long start = System.nanoTime();
        ExecutorService executor = Executors.newFixedThreadPool(10);
        for(int i=0;i<numConnections;i++) {
            executor.submit(() -> {
                try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)){
                    queryDatabase(conn);
                } catch (SQLException e) {
                    e.printStackTrace();
                }
            });
        }
        executor.shutdown();

        try {
            executor.awaitTermination(1, TimeUnit.HOURS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            e.printStackTrace();
        }

        long end = System.nanoTime();
        System.out.println("Without Pool: " + ((end-start)/1_000_000.0)+ " ms");
    }

    public void withConnectionPool(int numConnections) throws Exception {
        long start = System.nanoTime();
        ConnectionPool pool = new ConnectionPool(DB_URL, DB_USER, DB_PASSWORD, minPool, maxPool);

        ExecutorService executor = Executors.newFixedThreadPool(10);
        for(int i=0;i<numConnections;i++) {
            executor.submit(() -> {
                Connection conn = null;
                try {
                    conn = pool.getConnection();
                    queryDatabase(conn);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                } catch (SQLException e) {
                    e.printStackTrace();
                } finally {
                    if(conn != null) {
                        pool.releaseConnection(conn);
                    }
                }
            });
        }
        
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.MINUTES);
        pool.shutdown();

        try {
            executor.awaitTermination(1, TimeUnit.HOURS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            e.printStackTrace();
        }

        long end = System.nanoTime();
        System.out.println("With Pool: " + ((end-start)/1_000_000.0)+ " ms");
    }

    public static void main(String[] args) throws Exception {
        Main main = new Main();
        // main.withoutConnectionPool(10000);
        main.withConnectionPool(10000);
    }
}