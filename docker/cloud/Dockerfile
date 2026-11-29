# syntax=docker/dockerfile:1
#
# The local cloud's images, one per target, from the binaries build.sh puts
# in bin/ (nothing is compiled here):
#
#   init     makes the cluster's state once: CA and certificates, the shard
#            map, the operator password and the API token
#   shard    rasterizeddb_core_enterprise in strict tenant mode
#   gateway  rasterizeddb_gateway_enterprise: every customer's login, locked
#            to the shard that holds its database
ARG BASE=ubuntu:26.04
FROM ${BASE} AS base
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 rasterizeddb \
 && useradd --system --uid 10001 --gid rasterizeddb --no-create-home \
      --home-dir /var/lib/rasterizeddb --shell /usr/sbin/nologin rasterizeddb

FROM base AS init
RUN apt-get update && apt-get install -y --no-install-recommends openssl && rm -rf /var/lib/apt/lists/*
COPY --chmod=0755 scripts/init.sh /usr/local/bin/rdb-cloud-init
ENTRYPOINT ["rdb-cloud-init"]

FROM base AS shard
RUN mkdir -p /var/lib/rasterizeddb && chown rasterizeddb:rasterizeddb /var/lib/rasterizeddb && chmod 700 /var/lib/rasterizeddb
COPY --chmod=0755 bin/rasterizeddb_core_enterprise /usr/local/bin/
COPY --chmod=0755 scripts/shard.sh /usr/local/bin/rdb-cloud-shard
# The gateway's configuration store runs this image too (compose.yaml's
# gateway-store): the same server, on a unix socket only.
COPY --chmod=0755 scripts/gateway-store.sh /usr/local/bin/rdb-cloud-gateway-store
USER rasterizeddb
WORKDIR /var/lib/rasterizeddb
VOLUME /var/lib/rasterizeddb
# 7700: rshard (the gateway's links, mTLS). 5432/61170: the operator's own
# pgwire and native ports, on the internal network only.
EXPOSE 7700 5432 61170
STOPSIGNAL SIGTERM
ENTRYPOINT ["rdb-cloud-shard"]

FROM base AS gateway
RUN mkdir -p /var/lib/rdb-gateway && chown rasterizeddb:rasterizeddb /var/lib/rdb-gateway && chmod 700 /var/lib/rdb-gateway
COPY --chmod=0755 bin/rasterizeddb_gateway_enterprise /usr/local/bin/
COPY --chmod=0755 scripts/gateway.sh /usr/local/bin/rdb-cloud-gateway
USER rasterizeddb
WORKDIR /var/lib/rdb-gateway
VOLUME /var/lib/rdb-gateway
# 6432: PostgreSQL clients. 61170: native clients. 9101: metrics. 9102: the
# configuration API (bearer token; publish it to the operator only).
EXPOSE 6432 61170 9101 9102
STOPSIGNAL SIGTERM
ENTRYPOINT ["rdb-cloud-gateway"]
