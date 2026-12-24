# syntax=docker/dockerfile:1
#
# The gateway of docker/gateway/compose.yaml: rasterizeddb-gateway from a
# release archive (rasterizeddb-gateway-<version>-linux-*), put at
# bin/<amd64|arm64>/rasterizeddb-gateway in this directory. Nothing is
# compiled. openssl is for init.sh, which makes the certificates once.
ARG BASE=ubuntu:24.04
FROM ${BASE}
ARG TARGETARCH
RUN command -v openssl >/dev/null \
 || { apt-get update && apt-get install -y --no-install-recommends ca-certificates openssl && apt-get clean; }
# The uid of the server's images: both read the same state.
RUN groupadd --system --gid 10001 rasterizeddb \
 && useradd --system --uid 10001 --gid rasterizeddb --no-create-home \
      --home-dir /var/lib/rdb-gateway --shell /usr/sbin/nologin rasterizeddb \
 && install -d -o rasterizeddb -g rasterizeddb -m 0700 /state /var/lib/rdb-gateway \
 && install -d -m 0755 /etc/rasterizeddb
COPY --chmod=0755 bin/${TARGETARCH}/rasterizeddb-gateway /usr/local/bin/rasterizeddb-gateway
COPY --chmod=0755 init.sh /usr/local/bin/rdb-gateway-init
COPY --chmod=0644 gateway.conf /etc/rasterizeddb/gateway.conf
USER rasterizeddb
# 6432: PostgreSQL clients. 61170: native clients.
EXPOSE 6432 61170
STOPSIGNAL SIGTERM
ENTRYPOINT ["rasterizeddb-gateway"]
CMD ["--config", "/etc/rasterizeddb/gateway.conf"]
