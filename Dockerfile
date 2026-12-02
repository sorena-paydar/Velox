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
CMD ["6399", "--dir", "/data"]
