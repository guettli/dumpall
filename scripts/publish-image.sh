#!/usr/bin/env bash
# Build the container image of dumpall with ko (static binary on a distroless
# base, linux/amd64 and linux/arm64) and push it as $KO_DOCKER_REPO:TAG and
# :latest. Called by the Auto Release workflow; needs a docker login for the
# registry. With --push=false as second argument it only builds (local check).
set -euo pipefail

tag=${1:?usage: publish-image.sh TAG [--push=false]}
push=${2:---push=true}
cd "$(realpath "$(dirname "$0")/..")"

export KO_DOCKER_REPO=${KO_DOCKER_REPO:-ghcr.io/guettli/dumpall}
go run github.com/google/ko@v0.19.1 build --bare "$push" \
	--platform linux/amd64,linux/arm64 \
	--tags "$tag,latest" \
	--image-label org.opencontainers.image.source=https://github.com/guettli/dumpall \
	--image-label org.opencontainers.image.description="Dump all Kubernetes resources into a directory structure" \
	--image-label org.opencontainers.image.licenses=MIT \
	.
