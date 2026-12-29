#!/bin/bash
# SPDX-License-Identifier: GPL-2.0-or-later
# On Linux: build.sh quic | server | server-asan | client | relay | guestd | tests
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
SRV_SRCS="server.c surface_reg.c quota.c nvenc_sink.c screenshot.c"
SRV_LIBS="-L$B/target/release -lxnu_m2v -lpthread -ldl -ljpeg -lpng -lz -Wl,-rpath,$(cd $B/target/release && pwd)"
case "$1" in
quic)
  (cd quic && go build -buildmode=c-shared -o ../libxm2v_quic.so .)
  rm -f libxm2v_quic.h ;;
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
  gcc $W relay.c -lpthread -ldl -o xm2v-relay ;;
guestd)
  gcc $W xm2v_guestd.c -o xm2v-guestd ;;
poold)
  (cd pool && go build -o ../xm2v-poold .) ;;
tests)
  gcc $W t4_mux.c -lpthread -ldl -o t4-mux
  gcc $W t5_surface.c -lpthread -ldl -o t5-surface
  gcc $W t6_present_cache.c -lpthread -ldl -ljpeg -lpng -lz -lm -o t6-present-cache
  if [ -f t8_nvenc_e2e.c ]; then gcc $W t8_nvenc_e2e.c -lpthread -ldl -o t8-nvenc-e2e; fi
  if [ -f t9_quic_hol.c ]; then gcc $W t9_quic_hol.c -lpthread -ldl -o t9-quic-hol; fi
  if [ -f t10_chan_e2e.c ]; then gcc $W t10_chan_e2e.c -L. -lxnu_m2v_remote -lm -Wl,-rpath,'$ORIGIN' -o t10-chan-e2e; fi
  if [ -f t11_quota_hang.c ]; then gcc $W t11_quota_hang.c -lpthread -ldl -o t11-quota-hang; fi
  if [ -f t12_dual_lane.c ]; then gcc $W t12_dual_lane.c -L. -lxnu_m2v_remote -lm -Wl,-rpath,'$ORIGIN' -o t12-dual-lane; fi ;;
*) echo "usage: $0 quic|poold|server|server-asan|client|relay|guestd|tests" >&2; exit 2 ;;
esac
