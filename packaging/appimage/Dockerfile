# syntax=docker/dockerfile:1
# The AppImage: one file that runs on any x86-64 desktop with glibc 2.31 or
# newer (Debian 11, Ubuntu 20.04, Fedora, Arch, …), nothing installed.
#
# Inside is a relocatable CPython, the wheels of requirements.lock and the
# same files as the .deb (tools/stage_payload.sh), run as plain Python. Not
# PyInstaller: its programs start with LD_LIBRARY_PATH pointing at their own
# libraries, which every program they start inherits.
#
# Hermetic the way packaging/windows/Dockerfile is. Every input is pinned:
# the base image by digest, Debian by snapshot date, CPython and the AppImage
# runtime by sha256, every wheel by hash; and the steps after the downloads
# run with --network=none.
#
# Build with `make appimage` (BuildKit required). The AppImage lands in dist/.

# The oldest glibc supported: what is copied from here runs on all later ones.
FROM debian:bullseye-slim@sha256:e5b6442dd2e9684cf5e87d8338b5968f3b348636fc0be6d7850a381e3731a2bd AS toolchain

# The last one with all of Debian 11: its security support ended the day before,
# and later snapshots list packages they no longer hold.
ARG DEBIAN_SNAPSHOT=20260901T000000Z
ARG PYTHON_BUILD=20261215
ARG PYTHON_VERSION=3.12.16
ARG PYTHON_SHA256=482ab7e324d42b0701f9ae88a8a86e9591b84a9a89d69e91d760796474609aad
# The static runtime: no libfuse2 needed, which current distributions no
# longer install.
ARG RUNTIME_VERSION=20251108
ARG RUNTIME_SHA256=2fca8b443c92510f1483a883f60061ad09b46b978b2631c807cd873a47ec260d

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

RUN rm -f /etc/apt/sources.list.d/debian.sources \
 && printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bullseye main\ndeb [check-valid-until=no] http://snapshot.debian.org/archive/debian-security/%s bullseye-security main\n' \
        "$DEBIAN_SNAPSHOT" "$DEBIAN_SNAPSHOT" > /etc/apt/sources.list \
 && apt-get -o Acquire::Retries=5 update \
 && apt-get install -y --no-install-recommends \
        binutils ca-certificates curl desktop-file-utils patchelf \
        squashfs-tools \
        libatomic1 libgssapi-krb5-2 \
        libxcb-cursor0 libxcb-glx0 libxcb-icccm4 libxcb-image0 \
        libxcb-keysyms1 libxcb-randr0 libxcb-render-util0 libxcb-shape0 \
        libxcb-sync1 libxcb-xfixes0 libxcb-xinerama0 libxcb-xkb1 \
        libxkbcommon-x11-0 \
 && rm -rf /var/lib/apt/lists/*

# A stalled download is dropped and retried, not waited for.
RUN printf 'fail\nsilent\nshow-error\nlocation\nretry = 5\nspeed-limit = 1000\nspeed-time = 20\nconnect-timeout = 20\n' \
        > /root/.curlrc

RUN curl -o /runtime \
        "https://github.com/AppImage/type2-runtime/releases/download/${RUNTIME_VERSION}/runtime-x86_64" \
 && echo "${RUNTIME_SHA256}  /runtime" | sha256sum -c -

RUN curl -o /tmp/python.tar.gz \
        "https://github.com/astral-sh/python-build-standalone/releases/download/${PYTHON_BUILD}/cpython-${PYTHON_VERSION}%2B${PYTHON_BUILD}-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz" \
 && echo "${PYTHON_SHA256}  /tmp/python.tar.gz" | sha256sum -c - \
 && mkdir -p /AppDir/usr \
 && tar -xzf /tmp/python.tar.gz -C /AppDir/usr \
 && rm /tmp/python.tar.gz

COPY packaging/appimage/requirements.lock /tmp/requirements.lock
RUN /AppDir/usr/python/bin/python3 -m pip install \
        --require-hashes --only-binary=:all: --no-deps --no-compile \
        -r /tmp/requirements.lock

# ---------------------------------------------------------------------------

FROM toolchain AS build

ENV SOURCE_DATE_EPOCH=1700000000 \
    PYTHONHASHSEED=0

# Before the source: this layer survives every change to the app.
COPY packaging/appimage/bundle_qt.py /tmp/
RUN --network=none \
    cd /AppDir/usr/python \
 && ./bin/python3 /tmp/bundle_qt.py "$PWD/lib/python3.12/site-packages" 2.31 \
 && rm -rf include share lib/pkgconfig lib/tcl* lib/tk* lib/itcl* \
        lib/thread* lib/libtcl* lib/libtk* \
 && cd lib/python3.12 \
 && rm -rf config-3.12* ensurepip idlelib test tkinter turtledemo \
        lib-dynload/_tkinter* site-packages/pip site-packages/pip-* \
 && find ../../bin -mindepth 1 ! -name 'python3*' -delete \
 && rm -f ../../bin/python3*-config

WORKDIR /src
COPY . .

RUN --network=none \
    set -e; \
    version=$(sed -n 's/^__VERSION__ = "\(.*\)"$/\1/p' version.py); \
    test -n "$version"; \
    bash tools/stage_payload.sh /AppDir/usr/lib/s3duck; \
    install -m 755 packaging/appimage/AppRun /AppDir/AppRun; \
    install -D -m 644 resources/ducky.png \
        /AppDir/usr/share/icons/hicolor/128x128/apps/s3duck.png; \
    install -m 644 resources/ducky.png /AppDir/s3duck.png; \
    ln -s s3duck.png /AppDir/.DirIcon; \
    sed -e 's#^Exec=.*#Exec=s3duck %U#' -e 's#^Icon=.*#Icon=s3duck#' \
        -e '/^StartupNotify=/i X-AppImage-Version='"$version" \
        resources/s3duck.desktop > /AppDir/s3duck.desktop; \
    desktop-file-validate /AppDir/s3duck.desktop; \
    # Compiled here because the mounted image cannot be written to, and
    # without a source check: nothing in it can change.
    /AppDir/usr/python/bin/python3 -m compileall -q -j0 \
        --invalidation-mode unchecked-hash -s /AppDir -p / \
        /AppDir/usr/python/lib/python3.12 /AppDir/usr/lib/s3duck; \
    mkdir /out; \
    mksquashfs /AppDir /tmp/app.squashfs -root-owned -noappend -quiet \
        -no-progress -comp zstd -Xcompression-level 19 -b 256K \
        -all-time "$SOURCE_DATE_EPOCH"; \
    cat /runtime /tmp/app.squashfs \
        > "/out/s3duck-${version}-x86_64.AppImage"; \
    chmod 755 /out/*.AppImage

# ---------------------------------------------------------------------------

FROM scratch AS artifact
COPY --from=build /out/ /
