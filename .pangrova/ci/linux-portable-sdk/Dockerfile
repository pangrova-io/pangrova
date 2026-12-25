# syntax=docker/dockerfile:1
# Qualification-only Noble userspace. Never substitute for the Jammy production builder.
ARG BASE_IMAGE=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
FROM ghcr.io/astral-sh/uv:0.12.21@sha256:a7aed3216253ee804de3e2d8afa5073baa1a177335345d43845cd4165e43b711 AS uv-tools
FROM ${BASE_IMAGE} AS noble-toolchain
ARG TARGETARCH
ENV DEBIAN_FRONTEND=noninteractive TZ=UTC LC_ALL=C.UTF-8
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc-13 g++-13 build-essential binutils cmake ninja-build autoconf automake libtool pkg-config \
    curl ca-certificates wget git python3 python3-pip openjdk-17-jdk-headless \
    libgflags-dev libopenblas-dev libomp-dev libssl-dev libcurl4-openssl-dev \
    libunwind-dev libc-ares-dev libicu-dev libdouble-conversion-dev libgoogle-glog-dev \
    libbz2-dev libgtest-dev libgmock-dev libevent-dev liblz4-dev libzstd-dev libre2-dev \
    libsnappy-dev libsodium-dev libelf-dev libdwarf-dev bison flex libfl-dev tzdata libxxhash-dev \
    zlib1g-dev xz-utils unzip zip patch patchelf ccache lld zstd checkinstall \
    && rm -rf /var/lib/apt/lists/*
ARG RUSTUP_VERSION=1.28.2
ARG RUST_TOOLCHAIN=1.98.1
ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/opt/cargo
ENV PATH=/opt/cargo/bin:$PATH RUSTUP_TOOLCHAIN=1.98.1 RUSTUP_AUTO_INSTALL=0
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-gnu ;; arm64) target=aarch64-unknown-linux-gnu ;; *) exit 1 ;; \
    esac; \
    url="https://static.rust-lang.org/rustup/archive/$RUSTUP_VERSION/$target/rustup-init"; \
    cd /tmp; curl --proto '=https' --tlsv1.2 -fsSL --retry 4 "$url" -o rustup-init; \
    curl --proto '=https' --tlsv1.2 -fsSL --retry 4 "$url.sha256" -o rustup-init.sha256; \
    sha256sum -c rustup-init.sha256; chmod +x rustup-init; \
    ./rustup-init -y --profile minimal --default-toolchain none; \
    rustup toolchain install "$RUST_TOOLCHAIN" --profile minimal --no-self-update; \
    rustc --version; chmod -R a+rX /opt/rustup /opt/cargo; \
    rm -f rustup-init rustup-init.sha256
WORKDIR /probe

# First actual SDK qualification; fixed x86 target only until the independent
# ARM host-profile and original transitive compiler inputs are qualified.
FROM noble-toolchain AS full-x86
ARG TARGETARCH
RUN test "$TARGETARCH" = amd64 && apt-get update && apt-get install -y --no-install-recommends \
    sudo strace libxml2-dev liblzma-dev && rm -rf /var/lib/apt/lists/*
COPY --from=uv-tools /uv /uvx /usr/local/bin/
RUN test "$(uv --version | cut -d ' ' -f 2)" = 0.12.21
RUN set -eu; mkdir -p /opt/pangrova-ci /opt/temurin; \
    curl --proto '=https' --tlsv1.2 -fsSL --retry 5 --retry-all-errors \
      'https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jdk_x64_linux_hotspot_17.0.21.1_2.tar.gz' \
      -o /tmp/jdk.tar.gz; \
    printf '%s  %s\n' 0b0ac5eab6db6abaec68c9913bcddb31321e5da411c45073d520d9c125e6f7b4 /tmp/jdk.tar.gz | sha256sum -c -; \
    tar -xzf /tmp/jdk.tar.gz -C /opt/temurin --strip-components=1; rm /tmp/jdk.tar.gz; \
    /opt/temurin/bin/java -version; chmod -R a+rX /opt/temurin
ENV JAVA_HOME=/opt/temurin HOME=/opt/pangrova-ci
ENV PATH=/opt/temurin/bin:$PATH PANGROVA_HOME=/opt/pangrova-ci/.pangrova
ENV CPU_TARGET=avx PANGROVA_PRODUCTION_BUILD=OFF
WORKDIR /workspace

# Preserve the original default target byte-for-byte userspace contract.
FROM noble-toolchain AS probe
