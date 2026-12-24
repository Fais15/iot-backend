# Tahap 1: Build
FROM rust:1.88-slim AS builder

# Install SEMUA alat tempur buat compile library MongoDB & AWS-LC di Linux
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    cmake \
    clang \
    git \
    perl \
    make \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . .

# Paksa pakai 2 core aja biar RAM Docker gak jebol
ENV CARGO_BUILD_JOBS=2
RUN cargo build --release

# Tahap 2: Image ringan buat jalanin
FROM debian:bookworm-slim
WORKDIR /app

# Sertifikat SSL wajib ada biar bisa konek ke MongoDB
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

# Copy hasil build
COPY --from=builder /app/target/release/iot_backend .

EXPOSE 8080
CMD ["./iot_backend"]