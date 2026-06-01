package io.github.nova0077.pool;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

class PooledConnection {
    private Connection connection;
    long lastUsedAt;

    public PooledConnection(Connection connection) {
        this.connection = connection;
        this.lastUsedAt = System.currentTimeMillis();
    }

    public Connection getConnection() {
        return connection;
    }

    public long getLastUsedAt() {
        return lastUsedAt;
    }

    public void setLastUsedAt(long lastUsedAt) {
        this.lastUsedAt = lastUsedAt;
    }

    public void close() throws SQLException {
        connection.close();
    }
}

public class ConnectionPool {
    private String DB_URL, DB_USER, DB_PASSWORD;
    private Integer minPool, maxPool;
    private Queue<PooledConnection> pool = new LinkedList<>();
    private Set<Connection> inUse = new HashSet<>();

    private Connection createConnection() throws SQLException {
        try {
            return DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to create connection", e);
        }
    }

    public ConnectionPool(String DB_URL, String DB_USER, String DB_PASSWORD, Integer minPool, Integer maxPool) throws Exception {
        this.DB_URL = DB_URL;
        this.DB_USER = DB_USER;
        this.DB_PASSWORD = DB_PASSWORD;
        this.minPool = minPool;
        this.maxPool = maxPool;

        for (int i = 0; i < minPool; i++) {
            Connection conn = createConnection();
            pool.add(new PooledConnection(conn));
        }
    }

    public synchronized Connection getConnection() throws InterruptedException, SQLException {

        while (pool.isEmpty()) {
            if(pool.size() + inUse.size() < maxPool) {
                Connection newConn = createConnection();
                inUse.add(newConn);
                return newConn;
            }
            wait(2000);
        }

        PooledConnection connection = pool.poll();
        connection.setLastUsedAt(System.currentTimeMillis());
        inUse.add(connection.getConnection());
        return connection.getConnection();
    }

    public synchronized void releaseConnection(Connection connection) {
        if (inUse.remove(connection)) {
            pool.add(new PooledConnection(connection));
        }
        notifyAll();

        if(pool.size() + inUse.size() > minPool) {
            ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
            scheduler.scheduleAtFixedRate(() -> {
                Iterator<PooledConnection> it = pool.iterator();
                while(it.hasNext()) {
                    PooledConnection conn = it.next();
                    if(System.currentTimeMillis() - conn.getLastUsedAt() > 6000) {
                        try {
                            synchronized(conn) {
                                if(pool.size() + inUse.size() <= minPool || inUse.contains(conn.getConnection())) {
                                    continue;
                                }
                                conn.close();
                                it.remove();
                            }   
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    }
                }
            }, 1, 1, TimeUnit.SECONDS);
        }
    }

    public synchronized void shutdown() throws SQLException {
        while (!pool.isEmpty()) {
            pool.poll().close();
    
        }
        for (Connection conn : inUse) {
            conn.close();
        }
    }
}