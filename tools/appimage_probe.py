"""Run by the AppImage's own Python (tools/ci_check_appimage.sh): does
everything the app can use from the bundle work on this system?

    python3 APPDIR/usr/lib/s3duck/appimage_probe.py APPDIR

It is copied beside the app's modules first, to import them as the app does.
"""

import os
import pathlib
import subprocess
import sys

import awscrt.checksums
import keyring
import nacl.bindings
import secretstorage
from PyQt6 import QtMultimediaWidgets, QtPdfWidgets
from PyQt6.QtCore import QSettings
from PyQt6.QtGui import QIcon, QImageReader
from PyQt6.QtWidgets import QApplication

import main_window
import model
import s3duck
import s3duck_cli

ROOT = pathlib.Path(sys.argv[1])
APP = ROOT / "usr" / "lib" / "s3duck"
# Importing them is the check: each needs something from the bundle.
IMPORTED = (awscrt.checksums, keyring, nacl.bindings, secretstorage,
            QtMultimediaWidgets, QtPdfWidgets, main_window, model, s3duck_cli)


def check_libraries():
    """Every plugin and module has to find its libraries here."""
    qt = ROOT / "usr/python/lib/python3.12/site-packages/PyQt6"
    missing = []
    for path in qt.rglob("*.so*"):
        # Only loaded on a GTK desktop, which has GTK.
        if path.is_symlink() or path.name == "libqgtk3.so":
            continue
        out = subprocess.run(["ldd", path], capture_output=True,
                             text=True).stdout
        missing += [f"{path.name}: {line.strip()}"
                    for line in out.splitlines() if "not found" in line]
    return missing


def check_app():
    loaded = pathlib.Path(s3duck.__file__)
    assert APP in loaded.parents, loaded

    app = QApplication(sys.argv[:1])
    assert app.platformName() == "xcb", app.platformName()
    formats = {bytes(name).decode() for name in
               QImageReader.supportedImageFormats()}
    assert {"png", "jpeg", "svg", "webp", "gif", "ico"} <= formats, formats
    icon = QIcon(str(next((APP / "icons").glob("*.svg"))))
    assert not icon.pixmap(24, 24).isNull()

    QSettings.setPath(QSettings.Format.NativeFormat,
                      QSettings.Scope.UserScope, "/tmp/probe-config")
    window = s3duck.Profiles()
    window.show()
    for _ in range(20):
        app.processEvents()
    assert window.isVisible()
    print("probe: Python", sys.version.split()[0], "on glibc",
          os.confstr("CS_GNU_LIBC_VERSION"), "window shown on X11")


if __name__ == "__main__":
    lost = check_libraries()
    if lost:
        sys.exit("libraries not found:\n" + "\n".join(lost))
    check_app()
