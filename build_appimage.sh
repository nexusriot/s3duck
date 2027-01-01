#!/usr/bin/env bash
# Build the AppImage (x86-64) in a pinned Debian container:
# packaging/appimage/. The app's files are the ones build_deb.sh ships, via
# tools/stage_payload.sh.
set -euo pipefail

version=$(sed -n 's/^__VERSION__ = "\(.*\)"$/\1/p' version.py)
if [ -z "$version" ]; then
  echo "cannot read __VERSION__ from version.py"; exit 1
fi
echo "building AppImage for s3duck $version (x86_64)"

# x86-64 whatever the host is: the pinned Python and runtime are.
DOCKER_BUILDKIT=1 docker build \
  --platform linux/amd64 \
  -f packaging/appimage/Dockerfile \
  --target artifact \
  --output type=local,dest=dist \
  .
