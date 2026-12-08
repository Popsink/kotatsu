# syntax=docker/dockerfile:1
# Multi-stage build → single image: the Rust backend serves the static frontend.

# --- Frontend build (static SPA → .output/public) ---
FROM node:26-alpine AS frontend
WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json* ./
RUN npm install
COPY frontend/ ./
RUN npm run generate

# --- Backend build (static release binary) ---
# Alpine's Rust targets musl and links statically, so the runtime needs no libc at all.
FROM rust:1.100-alpine AS backend
RUN apk add --no-cache musl-dev
WORKDIR /app/backend
# Pre-fetch & compile dependencies on their own layer for caching.
COPY backend/Cargo.toml backend/Cargo.lock* ./
RUN mkdir src && echo "fn main() {}" > src/main.rs && cargo build --release && rm -rf src
COPY backend/ ./
RUN touch src/main.rs && cargo build --release

# --- Runtime ---
# distroless/static: the CA bundle, tzdata and a passwd file, nothing else: no libc, shell, package
# manager or Debian userland, so no OS package for a CVE scanner to flag (Popsink/data-plane#6906).
# The backend talks TLS through rustls and reads the CA bundle from /etc/ssl/certs.
FROM gcr.io/distroless/static-debian13 AS runtime
WORKDIR /app
COPY --from=backend /app/backend/target/release/kotatsu /usr/local/bin/kotatsu
COPY --from=frontend /app/frontend/.output/public /app/static
ENV KOTATSU_BIND=0.0.0.0:8080 \
    KOTATSU_STATIC_DIR=/app/static
EXPOSE 8080
# Non-root by uid, so Kubernetes' runAsNonRoot can check it: the chart already runs it as 1001,
# this is the same user for any other runtime. No passwd entry is needed for a numeric uid.
USER 1001:1001
CMD ["kotatsu"]
