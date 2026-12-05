FROM rust:1-slim AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=builder /build/target/release/velox /usr/local/bin/velox
VOLUME /data
WORKDIR /data
EXPOSE 6399
ENTRYPOINT ["velox"]
# Inside a container the server must bind all interfaces to be reachable;
# network isolation is the container boundary. Override CMD to add
# --requirepass (recommended) or TLS when the port is published beyond
# localhost.
CMD ["6399", "--dir", "/data", "--bind", "0.0.0.0", "--protected-mode", "no"]
