FROM rust:1.100-alpine AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked --bin ws-relay

FROM gcr.io/distroless/static-debian12:nonroot

USER 65532:65532

COPY --from=builder /src/target/release/ws-relay /ws-relay

EXPOSE 8080

ENTRYPOINT ["/ws-relay"]
