# syntax=docker/dockerfile:1
#
# The toolchain image docker/cloud/build.sh compiles in: Ubuntu 26.04 so the
# binaries need its glibc (2.43) at most, not the build host's. The Rust
# toolchain is not in it: build.sh mounts the host's ~/.rustup and ~/.cargo.
FROM ubuntu:26.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential cmake perl pkg-config ca-certificates git \
 && rm -rf /var/lib/apt/lists/*
