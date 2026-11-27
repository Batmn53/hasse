package com.hasse.server;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Shared Testcontainers lifecycle for real PostgreSQL 17 and Redis 7.4 integration tests.
 * Containers are started once per test JVM to avoid repeated startup overhead while keeping
 * test runs isolated via unique workflow names, run IDs, and idempotency keys.
 */
@TestPropertySource(properties = {
        "spring.grpc.server.port=0",
        "hasse.engine.scheduling-enabled=false"
})
public abstract class IntegrationTestBase {

    protected static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:17.12-alpine3.24"))
                    .withDatabaseName("hasse_test")
                    .withUsername("hasse")
                    .withPassword("hasse_test");

    @SuppressWarnings("resource")
    protected static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4.12-alpine3.22"))
                    .withExposedPorts(6379);

    static {
        POSTGRES.start();
        REDIS.start();
    }

    @DynamicPropertySource
    static void registerContainerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }
}
