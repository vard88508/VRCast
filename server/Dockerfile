FROM rust:1.98-slim-trixie AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked --bin VRCast

FROM gcr.io/distroless/cc-debian13 AS runtime
WORKDIR /data
COPY --from=builder /app/target/release/VRCast /usr/local/bin/VRCast

EXPOSE 80/tcp 554/tcp
ENV BIND_ADDR=0.0.0.0:80 \
    TLS_CERT_PATH=none \
    TLS_KEY_PATH=none

ENTRYPOINT ["/usr/local/bin/VRCast"]
