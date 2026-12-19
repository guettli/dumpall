#!/usr/bin/env bash
# Build the container image of dumpall with ko (static binary on a distroless
# base, linux/amd64 and linux/arm64) and push it as $KO_DOCKER_REPO:TAG and
# :latest. Called by the Auto Release workflow; needs a docker login for the
# registry. Pre-releases get no :latest. With --push=false as second argument it only builds (local check).
set -euo pipefail

tag=${1:?usage: publish-image.sh TAG [--push=false]}
push=${2:---push=true}
cd "$(realpath "$(dirname "$0")/..")"

export KO_DOCKER_REPO=${KO_DOCKER_REPO:-ghcr.io/guettli/dumpall}
# A pre-release (v1.2.0-rc.1) does not move :latest.
tags=$tag
[[ $tag == *-* ]] || tags="$tag,latest"
go run github.com/google/ko@v0.19.1 build --bare "$push" \
	--platform linux/amd64,linux/arm64 \
	--tags "$tags" \
	--image-label org.opencontainers.image.source=https://github.com/guettli/dumpall \
	--image-label org.opencontainers.image.description="Dump all Kubernetes resources into a directory structure" \
	--image-label org.opencontainers.image.licenses=MIT \
	.
