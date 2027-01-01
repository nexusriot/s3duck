"""Cut the PyQt6 wheel down to what the app uses, and add what Qt needs from
the system that a desktop may not have.

    python bundle_qt.py SITE_PACKAGES GLIBC_LIMIT

Run inside the image build (packaging/appimage/Dockerfile); needs readelf,
patchelf and ldconfig.
"""

import pathlib
import re
import shutil
import subprocess
import sys

# What the app imports, and QtSvg and QtDBus for the plugins that draw with
# and talk through them.
MODULES = {"QtCore", "QtDBus", "QtGui", "QtMultimedia", "QtMultimediaWidgets",
           "QtNetwork", "QtPdf", "QtPdfWidgets", "QtSvg", "QtWidgets", "sip"}
PLUGINS = {"iconengines", "imageformats", "multimedia", "networkinformation",
           "platforminputcontexts", "platforms", "platformthemes",
           "tls", "wayland-decoration-client",
           "wayland-graphics-integration-client",
           "wayland-shell-integration", "xcbglintegrations"}
# Of the platform plugins, the desktop ones and the two without a screen; the
# rest draw straight to a framebuffer or a VNC client.
PLATFORMS = re.compile(r"libq(xcb|wayland-.*|offscreen|minimal)\.so$")
# Only ever loaded on the desktop it belongs to, which has its libraries.
NOT_RESOLVED = {"libqgtk3.so"}

# Left to the system: the C library and its kin, what has to match the
# graphics driver or the running session, and what every desktop has. The
# names follow the AppImage project's exclude list.
SYSTEM = re.compile(
    r"^(ld-linux.*|libc|libm|libdl|librt|libpthread|libresolv|libutil|"
    r"libstdc\+\+|libgcc_s|libz|libexpat|"
    r"libGL|libEGL|libGLX|libOpenGL|libGLdispatch|libdrm|libgbm|libva.*|"
    r"libvdpau|libX11|libX11-xcb|libxcb|libXext|libXrandr|libXrender|"
    r"libwayland-.*|libfontconfig|libfreetype|libdbus-1|libpulse.*|"
    r"libasound|libglib-2\.0|libgobject-2\.0|libgthread-2\.0|libgio-2\.0)"
    r"\.so(\..*)?$")


def run(*command) -> str:
    return subprocess.run(command, check=True, text=True,
                          stdout=subprocess.PIPE).stdout


def needed(path) -> list:
    return re.findall(r"\(NEEDED\).*\[(.+)\]", run("readelf", "-d", path))


def is_elf(path) -> bool:
    if path.is_symlink() or not path.is_file():
        return False
    with open(path, "rb") as handle:
        return handle.read(4) == b"\x7fELF"


def trim(pyqt):
    qt = pyqt / "Qt6"
    for path in pyqt.iterdir():
        if path.name.endswith(".pyi") or path.name in ("bindings", "lupdate",
                                                       "uic"):
            shutil.rmtree(path) if path.is_dir() else path.unlink()
        elif path.name.endswith(".so") and \
                path.name.split(".")[0] not in MODULES:
            path.unlink()
    for path in qt.iterdir():
        if path.name not in ("lib", "plugins"):
            shutil.rmtree(path) if path.is_dir() else path.unlink()
    for path in (qt / "plugins").iterdir():
        if path.name not in PLUGINS:
            shutil.rmtree(path)
    # FFmpeg, which the wheel brings along, is the one Qt picks; this one would
    # need the GStreamer of the system.
    (qt / "plugins" / "multimedia" / "libgstreamermediaplugin.so").unlink(
        missing_ok=True)
    for path in (qt / "plugins" / "platforms").iterdir():
        if not PLATFORMS.match(path.name):
            path.unlink()
    missing = MODULES - {path.name.split(".")[0] for path in pyqt.iterdir()}
    missing |= PLUGINS - {path.name for path in (qt / "plugins").iterdir()}
    if missing:
        sys.exit(f"not in this PyQt6: {', '.join(sorted(missing))}")


def resolve(pyqt):
    """Keep the libraries something kept needs; fetch those the wheel lacks."""
    lib = pyqt / "Qt6" / "lib"
    system = {}
    for line in run("ldconfig", "-p").splitlines():
        if "=> " in line:
            system.setdefault(line.split()[0], line.rsplit("=> ", 1)[1])
    queue = [path for path in pyqt.rglob("*.so*")
             if lib not in path.parents and is_elf(path)
             and path.name not in NOT_RESOLVED]
    kept, added, from_system, lost = set(), [], set(), set()
    while queue:
        user = queue.pop()
        for name in needed(user):
            if name in kept or name in from_system:
                continue
            target = lib / name
            if not target.exists():
                if SYSTEM.match(name):
                    from_system.add(name)
                    continue
                # ldconfig only lists libbz2 under Debian's own name for it.
                beside = pathlib.Path("/lib/x86_64-linux-gnu") / name
                if name not in system and beside.exists():
                    system[name] = str(beside)
                if name not in system:
                    lost.add(f"{name} (for {user.name})")
                    continue
                shutil.copy(pathlib.Path(system[name]).resolve(), target)
                target.chmod(0o755)
                # RUNPATH is not inherited: each has to find its own.
                run("patchelf", "--set-rpath", "$ORIGIN", target)
                added.append(name)
            kept.add(name)
            queue.append(target)
    if lost:
        sys.exit("in neither the wheel nor this image: "
                 + ", ".join(sorted(lost)))
    for path in lib.iterdir():
        if path.name not in kept:
            path.unlink() if path.is_symlink() or path.is_file() \
                else shutil.rmtree(path)
    print("added to the bundle:", *sorted(added))
    print("left to the system:", *sorted(from_system))


def check_glibc(root, limit):
    """No file may ask for a newer C library than the one promised."""
    def _version(text):
        return tuple(map(int, text.split(".")))
    worst = {}
    for path in root.rglob("*"):
        if is_elf(path):
            asked = re.findall(r"GLIBC_(2\.\d+)", run("readelf", "-V", path))
            if asked:
                worst[max(map(_version, asked))] = path
    print(f"needs glibc {'.'.join(map(str, max(worst)))} ({worst[max(worst)]})")
    if max(worst) > _version(limit):
        sys.exit(f"that is newer than {limit}")


if __name__ == "__main__":
    site = pathlib.Path(sys.argv[1])
    trim(site / "PyQt6")
    resolve(site / "PyQt6")
    check_glibc(site.parents[2], sys.argv[2])
