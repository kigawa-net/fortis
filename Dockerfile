FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace
COPY . .
RUN ./gradlew --no-daemon :server:installDist

FROM eclipse-temurin:25-jre
RUN useradd --system --uid 10001 --create-home fortis \
    && mkdir -p /var/lib/fortis \
    && chown 10001:10001 /var/lib/fortis
WORKDIR /app
COPY --from=build --chown=10001:10001 /workspace/server/build/install/server/ ./
USER 10001:10001
# QUIC (UDP) for the KV API, TCP for the health probes. Data lives in /var/lib/fortis.
EXPOSE 7443/udp 8081/tcp
VOLUME ["/var/lib/fortis"]
ENTRYPOINT ["/app/bin/server"]
