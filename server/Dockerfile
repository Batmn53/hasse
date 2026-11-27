# syntax=docker/dockerfile:1

FROM eclipse-temurin:21.0.13.1_2-jdk-noble AS build
WORKDIR /workspace

COPY gradlew settings.gradle build.gradle gradle.properties *lockfile* ./
COPY gradle gradle
COPY proto/build.gradle proto/gradle.lockfile* proto/
COPY server/build.gradle server/gradle.lockfile* server/
COPY worker/build.gradle worker/gradle.lockfile* worker/
COPY loadgen/build.gradle loadgen/gradle.lockfile* loadgen/

RUN chmod +x gradlew

COPY proto/src proto/src
COPY server/src server/src

ENV GRADLE_OPTS="-Djava.net.preferIPv4Stack=true"

RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew :server:bootJar --no-daemon -x test -Porg.gradle.java.installations.auto-download=false && \
    java -Djarmode=tools -jar server/build/libs/hasse-server.jar extract --layers --destination /workspace/extracted

FROM eclipse-temurin:21.0.13.1_2-jre-noble AS runtime
WORKDIR /app

RUN groupadd --gid 10001 hasse && \
    useradd --uid 10001 --gid hasse --shell /usr/sbin/nologin --create-home hasse

COPY --from=build --chown=hasse:hasse /workspace/extracted/dependencies/ ./
COPY --from=build --chown=hasse:hasse /workspace/extracted/spring-boot-loader/ ./
COPY --from=build --chown=hasse:hasse /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build --chown=hasse:hasse /workspace/extracted/application/ ./

USER hasse
EXPOSE 8080 9090

HEALTHCHECK --interval=10s --timeout=3s --start-period=25s --retries=5 \
  CMD curl -fsS http://localhost:8080/actuator/health/readiness || exit 1

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "hasse-server.jar"]
