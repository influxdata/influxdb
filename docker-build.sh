#!/usr/bin/env bash
#
#
#
docker --context wyse \
build -t influxdb:3-core-no-avx \
--build-arg FEATURES=jemalloc_replacing_malloc \
--build-arg PBS_DATE=20261215 \
--build-arg PBS_VERSION=3.13.18 \
--build-arg PBS_TARGET=x86_64-unknown-linux-gnu \
--build-arg RUSTFLAGS="-C target-feature=-avx,-avx2,-fma,-bmi2" \
.
