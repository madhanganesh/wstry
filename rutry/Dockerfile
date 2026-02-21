FROM rust:1.85-alpine AS builder

RUN apk add --no-cache ca-certificates
COPY extra-ca.pem /usr/local/share/ca-certificates/extra-ca.crt
RUN update-ca-certificates

RUN apk add --no-cache musl-dev openssl-dev openssl-libs-static pkgconfig

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release && rm -rf src

COPY src ./src
COPY extra-ca.pem ./
RUN touch src/main.rs && cargo build --release

FROM alpine:3.21
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /app/target/release/rutry /rutry
EXPOSE 8080
ENTRYPOINT ["/rutry"]
