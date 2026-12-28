#!/bin/bash
# SPDX-License-Identifier: GPL-2.0-or-later
# On Linux: build.sh server | server-asan | client | relay | tests
set -e
cd "$(dirname "$0")"
python3 gen.py >/dev/null
B=${B:-../xnu-cpu-metal/src/xnu-m2v-bridge}
NVENC_FLAGS=""
if [ -n "${NVENC_INC:-}" ] && [ -f "$NVENC_INC/nvEncodeAPI.h" ]; then
  NVENC_FLAGS="-DHAVE_NVENCODEAPI_H -I$NVENC_INC"
elif [ -f /usr/local/include/ffnvcodec/nvEncodeAPI.h ]; then
  NVENC_FLAGS="-DHAVE_NVENCODEAPI_H -I/usr/local/include/ffnvcodec"
elif [ -f /usr/include/ffnvcodec/nvEncodeAPI.h ]; then
  NVENC_FLAGS="-DHAVE_NVENCODEAPI_H -I/usr/include/ffnvcodec"
elif [ -f /usr/local/include/nvEncodeAPI.h ]; then
  NVENC_FLAGS="-DHAVE_NVENCODEAPI_H -I/usr/local/include"
fi
W="-O2 -g -Wall -Wextra -Wno-discarded-qualifiers -Wno-unused-function -Wno-unused-parameter -I. -I$B/include -I../xnu-drm $NVENC_FLAGS"
SRV_SRCS="server.c surface_reg.c nvenc_sink.c screenshot.c"
SRV_LIBS="-L$B/target/release -lxnu_m2v -lpthread -ldl -ljpeg -lpng -lz -Wl,-rpath,$(cd $B/target/release && pwd)"
case "$1" in
server)
  gcc $W $SRV_SRCS $SRV_LIBS -o xm2v-server
  gcc $W t2.c -L$B/target/release -lxnu_m2v -Wl,-rpath,"$(cd $B/target/release && pwd)" -o t2-local
  gcc $W t3.c -L$B/target/release -lxnu_m2v -Wl,-rpath,"$(cd $B/target/release && pwd)" -o t3-local ;;
server-asan)
  gcc $W -fsanitize=address,undefined -fno-omit-frame-pointer $SRV_SRCS $SRV_LIBS -o xm2v-server-asan ;;
client)
  gcc $W -fPIC -shared client.c -lpthread -o libxnu_m2v_remote.so
  gcc $W t2.c -L. -lxnu_m2v_remote -Wl,-rpath,'$ORIGIN' -o t2-remote
  gcc $W t3.c -L. -lxnu_m2v_remote -Wl,-rpath,'$ORIGIN' -o t3-remote ;;
relay)
  gcc $W relay.c -lpthread -o xm2v-relay ;;
tests)
  gcc $W t4_mux.c -lpthread -o t4-mux
  gcc $W t5_surface.c -lpthread -o t5-surface
  gcc $W t6_present_cache.c -lpthread -ljpeg -lpng -lz -lm -o t6-present-cache
  if [ -f t8_nvenc_e2e.c ]; then gcc $W t8_nvenc_e2e.c -lpthread -o t8-nvenc-e2e; fi ;;
*) echo "usage: $0 server|server-asan|client|relay|tests" >&2; exit 2 ;;
esac
