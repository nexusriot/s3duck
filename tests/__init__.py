"""
Package init for the test suite: environment that must exist before any Qt or
application import.

Living here rather than at the top of each suite module keeps every import in
those modules contiguous at the top. Python runs this file first for both
invocation styles — ``unittest discover -s tests -t .`` and
``unittest tests.unit.test_window.SomeClass`` — which a plain helper module
could not do, because the two put different directories on ``sys.path``.

The ``-t .`` is load-bearing. Left off, ``tests`` becomes discovery's top-level
directory, the suite modules import as ``unit.test_window`` instead of
``tests.unit.test_window``, and this file never runs at all; the first widget
test then aborts the interpreter looking for an X display. ``_ensure_qapp`` sets the platform too,
so a wrong invocation is now merely wrong rather than fatal.

``QT_QPA_PLATFORM`` is read when the QApplication is constructed, so it has to
be set before the first widget test, and the project root has to be importable
before ``main_window`` and friends resolve.
"""
import os
import sys

# Widget tests need a Qt platform plugin; the headless one lets the suite run
# without a display.
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

# No thumbnail disk cache unless a test builds one in a directory of its own:
# a tile left by one run would answer the next one's fetch, and the suite
# must not write into the user's real cache.
os.environ.setdefault("S3DUCK_THUMB_CACHE_DIR", "")
# Nor a usage history, for the same reason.
os.environ.setdefault("S3DUCK_USAGE_DIR", "")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
