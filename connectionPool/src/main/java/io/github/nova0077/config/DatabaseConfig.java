package io.github.nova0077.config;

import io.github.cdimascio.dotenv.Dotenv;

public class DatabaseConfig {
    private static Dotenv dotenv = Dotenv.load();
    
    public static final String URL = dotenv.get("DB_URL");
    public static final String USER = dotenv.get("DB_USER");
    public static final String PASSWORD = dotenv.get("DB_PASSWORD");
    public static final Integer minPool = Integer.parseInt(dotenv.get("DB_MIN_POOL"));
    public static final Integer maxPool = Integer.parseInt(dotenv.get("DB_MAX_POOL"));
}
