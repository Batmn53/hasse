package com.hasse.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hasse.proto.v1.PingRequest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

@SpringBootTest(properties = "hasse.worker.auto-start=false")
class HasseWorkerApplicationTests {

    @Autowired
    private ApplicationContext context;

    @Test
    void contextLoadsAndProtoClassesAvailable() {
        assertThat(context).isNotNull();
        PingRequest request = PingRequest.newBuilder()
                .setWorkerId("worker-1")
                .addSupportedTaskTypes("noop")
                .build();
        assertThat(request.getWorkerId()).isEqualTo("worker-1");
    }

    @Test
    void workerHasNoPostgresJdbcOrRedisOnClasspath() {
        assertThatThrownBy(() -> Class.forName("org.postgresql.Driver"))
                .isInstanceOf(ClassNotFoundException.class);
        assertThatThrownBy(() -> Class.forName("org.springframework.jdbc.core.simple.JdbcClient"))
                .isInstanceOf(ClassNotFoundException.class);
        assertThatThrownBy(() -> Class.forName("io.lettuce.core.RedisClient"))
                .isInstanceOf(ClassNotFoundException.class);
    }
}
