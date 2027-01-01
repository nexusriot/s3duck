#!/usr/bin/env bash
# Check the built AppImage by running it, on the oldest and on a current
# distribution, in containers that hold only what every desktop has: a library
# the bundle forgot is then missing for real, rather than found on the host.
set -euo pipefail

version=$(sed -n 's/^__VERSION__ = "\(.*\)"$/\1/p' version.py)
image="dist/s3duck-${version}-x86_64.AppImage"
if [ ! -x "$image" ]; then
  echo "::error::no $image — run 'make appimage' first"
  exit 1
fi

# What the bundle leaves to the system (SYSTEM in bundle_qt.py).
desktop="libegl1 libgl1 libx11-6 libx11-xcb1 libxext6 libxrandr2 libxrender1
  libfontconfig1 libfreetype6 libdbus-1-3 libpulse0 libasound2 libglib2.0-0
  libwayland-client0 libwayland-cursor0 libwayland-egl1 libexpat1 libdrm2
  libva2 libva-drm2 libva-x11-2 libvdpau1 libgbm1 xvfb xauth"

check_on() {
  local base="$1"
  echo "checking on $base"
  docker run --rm -i --platform linux/amd64 \
    -v "$PWD/$image:/s3duck.AppImage:ro" \
    -v "$PWD/tools/appimage_probe.py:/probe.py:ro" \
    -e DESKTOP="$desktop" "$base" bash -s <<'IN'
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
fail() { echo "::error::$*"; exit 1; }
apt-get -qq update >/dev/null
# Newer releases renamed a few with a t64 suffix.
packages=""
for name in $DESKTOP; do
  if apt-cache show "${name}t64" >/dev/null 2>&1; then name="${name}t64"; fi
  packages="$packages $name"
done
apt-get -qq install -y --no-install-recommends $packages >/dev/null 2>&1 \
  || fail "could not install the desktop libraries"
command -v python3 >/dev/null && fail "this image has a Python of its own"

# No FUSE in a container; the runtime unpacks itself instead.
export APPIMAGE_EXTRACT_AND_RUN=1
/s3duck.AppImage --help | grep -q "s3duck -p NAME" || fail "--help"
/s3duck.AppImage --cli --help | grep -q "usage: s3duck-cli" || fail "--cli"
ln -s /s3duck.AppImage /usr/local/bin/s3duck-cli
s3duck-cli --help | grep -q "usage: s3duck-cli" || fail "the s3duck-cli link"
status=0; s3duck-cli --profile nobody ls s3://b/ 2>/dev/null || status=$?
[ "$status" -ne 0 ] || fail "the exit status is lost"

cd /tmp
/s3duck.AppImage --appimage-extract >/dev/null
root=/tmp/squashfs-root
python="$root/usr/python/bin/python3"
app="$root/usr/lib/s3duck"
cp /probe.py "$app/appimage_probe.py"
# The window itself, on X11: the plugin with the most libraries to miss.
xvfb-run -a -s "-screen 0 1280x800x24" "$python" -E -s \
  "$app/appimage_probe.py" "$root" \
  || fail "the probe failed"
IN
}

pids=()
for base in debian:bullseye-slim ubuntu:24.04; do
  check_on "$base" & pids+=($!)
done
failed=0
for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
[ "$failed" -eq 0 ] || exit 1
echo "AppImage looks good: $(du -h "$image" | cut -f1)"
