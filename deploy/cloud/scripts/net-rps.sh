#!/bin/sh
# Receive packet steering over every online CPU, on every receive queue of
# every NIC but lo (rdb-net-rps.service, at boot). rps_cpus is a mask in
# comma-separated 32-bit hex words, highest first: "f" for 4 CPUs,
# "ff,ffffffff" for 40.
n=$(nproc)
mask=$(awk -v n="$n" 'BEGIN { w = int((n + 31) / 32); s = ""
  for (i = w - 1; i >= 0; i--) { b = n - 32 * i; if (b > 32) b = 32
    v = (b == 32) ? "ffffffff" : sprintf("%x", 2 ^ b - 1)
    s = s (s == "" ? "" : ",") v }
  print s }')
for q in /sys/class/net/*/queues/rx-*; do
  case "$q" in */lo/*) continue ;; esac
  echo "$mask" > "$q/rps_cpus"
  echo 32768 > "$q/rps_flow_cnt"
done
echo "net-rps: $n CPUs, mask $mask"
