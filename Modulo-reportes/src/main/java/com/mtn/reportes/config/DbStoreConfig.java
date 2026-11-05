package com.mtn.reportes.config;

import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * Conexión a PostgreSQL y migraciones. Solo se activa con REPORTES_STORE=db.
 *
 * El esquema de la ingesta vive en su propio schema, {@value #SCHEMA}, y Flyway administra solo
 * ese schema (con su tabla de historial adentro). Las tablas del ETL nocturno (dim_users,
 * fact_user_groups, fact_challenges, fact_app_usage) quedan en public y Flyway nunca las ve, así que
 * no importa quién cree primero sus tablas en la base.
 */
@Configuration
@ConditionalOnProperty(name = "reportes.store", havingValue = "db")
public class DbStoreConfig {

    public static final String SCHEMA = "ingesta";

    @Bean(destroyMethod = "close")
    public DataSource dataSource(@Value("${reportes.db.url:}") String url,
                                 @Value("${reportes.db.username:}") String username,
                                 @Value("${reportes.db.password:}") String password) {
        requireNonBlank(url, "REPORTES_DB_URL");
        requireNonBlank(username, "REPORTES_DB_USER");
        requireNonBlank(password, "REPORTES_DB_PASS");

        HikariDataSource ds = new HikariDataSource();
        ds.setJdbcUrl(url);
        ds.setUsername(username);
        ds.setPassword(password);
        ds.setPoolName("reportes");
        ds.setMaximumPoolSize(5);
        // Si la base se cae, que cada intento falle rápido: el consumidor reintenta y después manda
        // el mensaje a la cola de fallidos, en vez de quedar colgado esperando conexión.
        ds.setConnectionTimeout(3000);
        return ds;
    }

    /** Aplica las migraciones de src/main/resources/db/migration al arrancar. */
    @Bean(initMethod = "migrate")
    public Flyway flyway(DataSource dataSource) {
        return Flyway.configure()
                .dataSource(dataSource)
                .schemas(SCHEMA)
                .defaultSchema(SCHEMA)
                .createSchemas(true)
                .locations("classpath:db/migration")
                .load();
    }

    @Bean
    public JdbcTemplate jdbcTemplate(DataSource dataSource, Flyway flyway) {
        // Depende de flyway para que la tabla exista antes de recibir el primer mensaje.
        return new JdbcTemplate(dataSource);
    }

    static void requireNonBlank(String value, String environmentVariableName) {
        if (value == null || value.isBlank()) {
            throw new MissingEnvironmentVariableException(environmentVariableName);
        }
    }
}
