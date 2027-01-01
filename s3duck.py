#!/usr/bin/python

import sys
import json
import os
import pathlib
import threading
import time
from copy import deepcopy
from PyQt6.QtGui import QIcon, QColor, QFont, QFontMetrics, QAction
from PyQt6 import QtCore
from PyQt6.QtCore import QRect, QSettings, QSize, Qt
from PyQt6.QtWidgets import (
    QListWidget,
    QListWidgetItem,
    QPushButton,
    QHBoxLayout,
    QApplication,
    QVBoxLayout,
    QMessageBox,
    QDialog,
    QFileDialog,
    QInputDialog,
    QLineEdit,
    QMenu,
    QStyle,
    QStyledItemDelegate,
    QStyleOptionViewItem,
)

from settings import SettingsWindow
from ui.dialogs.mfa import unlock_session
from core.sync_jobs import SETTING as SYNC_JOBS, read_jobs, write_jobs
from core.profile import EXTRA_FIELDS, ProfileSettings, extra_fields
from utils import (
    str_to_bool, center_on_screen, export_profile_bundle,
    import_profile_bundle, BundleError, Crypto, CredentialError,
    require_crypto, decrypt_optional, run_with_progress,
    normalize_accent, themed_icon, expiry_state, load_aws_profiles,
    run_credential_process, credential_mint, CredentialStore, CREDENTIAL_STORE_LOCAL,
    CREDENTIAL_STORE_KEYRING, CREDENTIAL_STORE_PASSPHRASE, keyring_available,
    InstanceServer, send_to_running_instance, restrict_config_dir,
)
from core.profile import safe_profile_name
from theme import apply_theme
from settings_store import SettingsStore

# Deferred imports.
#
# The launcher is a list of profiles; it needs neither the SDK nor the main
# window to draw itself. Importing them at the top put boto3 (and botocore and
# urllib3 behind it) and the whole of main_window in front of the first paint
# -- most of a second-long start. They are loaded when first used instead,
# and warmed up in the background as soon as the launcher is on screen
# (warm_up_imports), so opening a profile does not pay for them either.
#
# ``s3duck.DataModel`` and ``s3duck.MainWindow`` still resolve from outside
# (module __getattr__ below); code in this file asks _deferred() by name.
# The imports are spelled out rather than done by name so a frozen build's
# analysis still finds the modules.

_DEFERRED_NAMES = ("DataModel", "MainWindow")
_SDK_READY = threading.Event()


def _prepare_sdk():
    """What used to run at import: once, before any request can be made."""
    if _SDK_READY.is_set():
        return
    import urllib3
    # A profile with certificate checks turned off would otherwise print a
    # warning for every single request.
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    _SDK_READY.set()


def _deferred(name):
    """``DataModel`` or ``MainWindow``, imported on first use."""
    value = globals().get(name)
    if value is None:
        _prepare_sdk()
        if name == "DataModel":
            from model import Model as value
        elif name == "MainWindow":
            from main_window import MainWindow as value
        else:
            raise AttributeError(name)
        # setdefault: a test (or the warm-up) that put one there first wins.
        value = globals().setdefault(name, value)
    return value


def __getattr__(name):
    if name in _DEFERRED_NAMES:
        return _deferred(name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _import_sdk_in_background():
    """
    Thread body: import the SDK and the model. Neither touches Qt, so this
    is safe off the GUI thread; main_window defines widgets and is left to
    the GUI thread. A GUI-thread import that arrives first simply waits on
    Python's import lock for this one, so nothing is ever half-imported.
    """
    try:
        _prepare_sdk()
        import model  # noqa: F401  (imports boto3 and botocore)
    except Exception:
        # Reported where it matters: the same import, on first real use.
        pass


_WARM_UP = {"thread": None}


def warm_up_imports():
    """Start importing the SDK off the GUI thread; idempotent."""
    if _WARM_UP["thread"] is None:
        thread = threading.Thread(target=_import_sdk_in_background,
                                  name="s3duck-import-warmup", daemon=True)
        _WARM_UP["thread"] = thread
        thread.start()
    return _WARM_UP["thread"]


def load_profile_secrets(key, item) -> tuple:
    """
    Decrypt a profile's stored secrets as (access_key, secret_key, token).

    Raises CredentialError — never the underlying AttributeError/ValueError/
    InvalidToken, which would abort the process from a Qt slot.
    """
    crypto = Crypto(key)
    return (
        crypto.decrypt(item.enc_access_key),
        crypto.decrypt(item.enc_secret_key),
        decrypt_optional(crypto, item.enc_session_token),
    )


def selected_row_index(row, item_count) -> int:
    """
    Validate a Qt row against the backing list.

    QModelIndex.row() is -1 when nothing is selected, and a bare items[row]
    would then silently act on the LAST profile. Returns -1 when there is no
    usable selection.
    """
    if row is None or row < 0 or row >= int(item_count or 0):
        return -1
    return int(row)


READ_ONLY_BADGE = "read-only"
INSECURE_BADGE = "TLS unverified"
EXPIRED_BADGE = "expired"
# The last connect from this machine was refused or timed out.
UNREACHABLE_BADGE = "unreachable"

# Badges are colour-coded by what they mean for the user: amber for a mode
# worth knowing about, red for an actual exposure. Fixed colours rather than
# palette roles, because both must stay legible under every theme.
BADGE_COLORS = {
    READ_ONLY_BADGE: QColor("#b26a00"),
    INSECURE_BADGE: QColor("#c62828"),
    UNREACHABLE_BADGE: QColor("#c62828"),
    EXPIRED_BADGE: QColor("#c62828"),
}


def expiry_badge(item, now=None) -> str:
    """
    The credential-lifetime badge for a profile row, or "" when there is none.

    Temporary keys used to look exactly like permanent ones, so a lapsed
    session showed up as an unexplained authentication failure on connect.
    """
    state, label = expiry_state(getattr(item, "session_expires", ""), now=now)
    if state == "expired":
        return EXPIRED_BADGE
    if state == "soon":
        return label
    return ""


def preselect_row(items, last_name) -> int:
    """
    Which profile row to select on startup.

    Falls back to the first row when the remembered name is gone (deleted or
    renamed), so a stale setting can never leave the list with no selection.
    """
    if not items:
        return -1
    wanted = str(last_name or "").strip()
    for index, item in enumerate(items):
        if str(getattr(item, "name", "") or "").strip() == wanted and wanted:
            return index
    return 0


def profile_summary(item) -> str:
    """
    Second line of a profile row: where this profile points.

    The list used to show only the name, so two profiles differing solely by
    endpoint or region were indistinguishable.
    """
    parts = [str(item.url or "").strip() or "(no endpoint)"]
    for value in (item.region, item.bucket_name):
        text = str(value or "").strip()
        if text:
            parts.append(text)
    return " · ".join(parts)


def filter_profile_rows(items, text) -> list:
    """
    Indices of the profiles a filter text matches, in list order.

    Matches the name, endpoint, region and pinned bucket, case-insensitively,
    every word somewhere: "prod eu" finds "prod" in eu-west-1.
    """
    words = str(text or "").lower().split()
    out = []
    for index, item in enumerate(items):
        haystack = " ".join(str(v or "") for v in (
            item.name, item.url, item.region, item.bucket_name)).lower()
        if all(word in haystack for word in words):
            out.append(index)
    return out


def name_taken(items, name, exclude_index=-1) -> bool:
    """Whether another profile (not the one at exclude_index) has *name*."""
    wanted = str(name or "").strip()
    return any(str(item.name or "").strip() == wanted
               for index, item in enumerate(items) if index != exclude_index)


def order_by_last_used(items, last_used) -> list:
    """Most recently opened first; never-opened keep their relative order."""
    def key(pair):
        index, item = pair
        return (-float((last_used or {}).get(item.name) or 0), index)
    return [item for _i, item in sorted(enumerate(items), key=key)]


def move_item(items, index, delta) -> int:
    """Move items[index] by delta in place; returns its new index."""
    target = index + delta
    if not (0 <= index < len(items)) or not (0 <= target < len(items)):
        return index
    items[index], items[target] = items[target], items[index]
    return target


def describe_probe(probe) -> str:
    """The tooltip line for a profile's last connection attempt."""
    probe = probe or {}
    state = probe.get("state")
    when = probe.get("when") or ""
    if state == "ok":
        return f"Last connect: OK ({when})"
    if state == "refused":
        return f"Last connect FAILED ({when}): {probe.get('reason') or ''}"
    return "Never connected from here"


def profile_badges(item) -> list:
    """
    Safety flags, shown beside the name rather than inside the summary.

    read-only decides whether this window can destroy data and TLS-unverified
    means the connection is interceptable. Appended to the dim endpoint line
    they read as more metadata; the point of a badge is that it does not.
    """
    badges = []
    if str_to_bool(item.read_only):
        badges.append(READ_ONLY_BADGE)
    if str_to_bool(item.no_ssl_check):
        badges.append(INSECURE_BADGE)
    expiry = expiry_badge(item)
    if expiry:
        badges.append(expiry)
    if (getattr(item, "probe", None) or {}).get("state") == "refused":
        badges.append(UNREACHABLE_BADGE)
    return badges


def badge_color(name, palette, selected: bool) -> QColor:
    """A badge keeps its own colour except on a selected row, where it would
    sit on the highlight brush and lose contrast."""
    if selected:
        return QColor(palette.highlightedText().color())
    if name in BADGE_COLORS:
        return QColor(BADGE_COLORS[name])
    # "expires in 12m" is generated, not one of the fixed badges, and means
    # the same thing as the amber ones: worth knowing, not yet broken.
    if name.startswith("expires in "):
        return QColor("#b26a00")
    return QColor(palette.text().color())


def _summary_font(base: QFont) -> QFont:
    """The subtitle font: a notch smaller than the row's, with a floor so it
    stays legible when the user runs a small UI font."""
    font = QFont(base)
    size = base.pointSizeF()
    if size > 0:
        font.setPointSizeF(max(size - 1.0, 7.0))
    return font


def row_text_color(palette, selected: bool) -> QColor:
    """Pen for a profile row. A selected row is painted on the highlight
    brush, where the ordinary text colour can be unreadable."""
    brush = palette.highlightedText() if selected else palette.text()
    return QColor(brush.color())


class ProfileRowDelegate(QStyledItemDelegate):
    """
    Draws a profile row as a name plus safety badges above a dimmed summary.

    A plain two-line item renders both lines identically, which reads as two
    profiles rather than one with a subtitle. Endpoints are elided in the
    middle so the scheme and the distinguishing host tail both survive; the
    name is elided only after the badges have been given their room, because
    a truncated badge would be worse than a truncated name.
    """

    BADGE_GAP = 6
    SWATCH_WIDTH = 4

    def _parts(self, index):
        text = index.data(Qt.ItemDataRole.DisplayRole) or ""
        name, _, summary = str(text).partition("\n")
        return name, summary

    def _badges(self, index):
        return list(index.data(Qt.ItemDataRole.UserRole) or [])

    def paint(self, painter, option, index):
        opt = QStyleOptionViewItem(option)
        self.initStyleOption(opt, index)
        name, summary = self._parts(index)
        badges = self._badges(index)
        opt.text = ""
        style = opt.widget.style() if opt.widget else QApplication.style()
        style.drawControl(
            QStyle.ControlElement.CE_ItemViewItem, opt, painter, opt.widget)

        selected = bool(opt.state & QStyle.StateFlag.State_Selected)
        colour = row_text_color(opt.palette, selected)
        rect = opt.rect.adjusted(6, 3, -6, -3)
        small = _summary_font(opt.font)

        # The profile's accent, same colour the open window is banded with.
        accent = normalize_accent(index.data(Qt.ItemDataRole.UserRole + 1))
        if accent:
            swatch = QRect(rect.left(), rect.top(),
                           self.SWATCH_WIDTH, rect.height())
            painter.fillRect(swatch, QColor(accent))
            rect = rect.adjusted(self.SWATCH_WIDTH + 5, 0, 0, 0)

        painter.save()
        painter.setPen(colour)
        painter.setFont(opt.font)
        top = QFontMetrics(opt.font)

        # Reserve the badges' width before eliding the name, so a long name
        # cannot push a safety flag off the row.
        badge_metrics = QFontMetrics(small)
        labels = [f"[{text}]" for text in badges]
        reserved = sum(
            badge_metrics.horizontalAdvance(label) + self.BADGE_GAP
            for label in labels)
        name_width = max(rect.width() - reserved, 0)
        shown = top.elidedText(name, Qt.TextElideMode.ElideRight, name_width)
        painter.drawText(rect.left(), rect.top() + top.ascent(), shown)

        x = rect.left() + top.horizontalAdvance(shown) + self.BADGE_GAP
        painter.setFont(small)
        for text, label in zip(badges, labels):
            painter.setPen(badge_color(text, opt.palette, selected))
            painter.drawText(x, rect.top() + top.ascent(), label)
            x += badge_metrics.horizontalAdvance(label) + self.BADGE_GAP

        if summary:
            faded = QColor(colour)
            faded.setAlphaF(0.7)
            painter.setPen(faded)
            painter.drawText(
                rect.left(), rect.top() + top.height() + badge_metrics.ascent(),
                badge_metrics.elidedText(
                    summary, Qt.TextElideMode.ElideMiddle, rect.width()))
        painter.restore()

    def sizeHint(self, option, index):
        opt = QStyleOptionViewItem(option)
        self.initStyleOption(opt, index)
        _, summary = self._parts(index)
        height = QFontMetrics(opt.font).height() + 6
        if summary:
            height += QFontMetrics(_summary_font(opt.font)).height()
        return QSize(opt.rect.width(), height)


class SettingsItem:
    def __init__(
        self,
        name,
        url,
        region,
        bucket_name,
        enc_access_key,
        enc_secret_key,
        no_ssl_check,
        use_path,
        enc_session_token="",
        read_only="false",
        color="",
        session_expires="",
        aws_profile="",
        credential_process="",
        public_base_url="",
        requester_pays="false",
        proxy_url="",
        ca_bundle="",
        **extra,
    ):
        self.name = name
        self.url = url
        self.region = region
        self.bucket_name = bucket_name
        self.enc_access_key = enc_access_key
        self.enc_secret_key = enc_secret_key
        self.no_ssl_check = no_ssl_check
        self.use_path = use_path
        self.enc_session_token = enc_session_token
        self.read_only = read_only
        self.color = color
        # Temporary credentials only: when they lapse, and how to mint new
        # ones without going back to the AWS console.
        self.session_expires = session_expires
        self.aws_profile = aws_profile
        self.credential_process = credential_process
        self.public_base_url = public_base_url
        self.requester_pays = requester_pays
        # Network reachability, not identity: an outbound proxy and the CA
        # bundle that makes a private certificate trustworthy.
        self.proxy_url = proxy_url
        self.ca_bundle = ca_bundle
        # core.profile.EXTRA_FIELDS: the assumed role, the CDN in front.
        for field, value in extra_fields(extra).items():
            setattr(self, field, value)
        # The last connect attempt from this machine; kept in its own
        # settings key, not in the profile array, so it never travels in an
        # export.
        self.probe = None


def get_current_dir():
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        current_dir = pathlib.Path(sys._MEIPASS)
    else:
        current_dir = os.path.dirname(os.path.abspath(__file__))
    return current_dir


class Profiles(QDialog):
    # Keys handled on the profile list. Enter opens the selected profile the
    # same way a double-click does; the rest mirror the context menu.
    KEY_ACTIONS = {
        Qt.Key.Key_Return: "onStart",
        Qt.Key.Key_Enter: "onStart",
        Qt.Key.Key_Delete: "onDelete",
        Qt.Key.Key_F2: "onEdit",
    }

    def __init__(self, startup=None):
        super().__init__()
        self.startup = dict(startup or {})
        # Set when a location is waiting for the window that is about to open.
        self.pending_location = ""
        self.current_dir = get_current_dir()
        # store settings in ~/.config/s3duck
        self.settings = QSettings("s3duck", "s3duck")
        self.credential_store = CredentialStore(
            self.settings,
            ask_passphrase=lambda prompt: self._ask_passphrase(
                "Unlock credentials", prompt))
        self.items = []
        # List row -> index into self.items; the filter shows a subset.
        self._row_map = []
        vbox = QVBoxLayout(self)
        hbox = QHBoxLayout()

        self.filterEdit = QLineEdit(self)
        self.filterEdit.setPlaceholderText("Filter profiles…")
        self.filterEdit.setClearButtonEnabled(True)
        self.filterEdit.textChanged.connect(lambda _t: self.populate_list())
        self.filterEdit.hide()

        self.listWidget = QListWidget(self)
        self.listWidget.setItemDelegate(ProfileRowDelegate(self.listWidget))

        self.btnRun = QPushButton("Run", self)
        self.btnAdd = QPushButton("Add", self)
        self.btnEdit = QPushButton("Edit", self)
        self.btnDelete = QPushButton("Delete", self)
        self.btnUp = QPushButton("▲", self)
        self.btnUp.setToolTip("Move up (Ctrl+Up)")
        self.btnUp.setFixedWidth(32)
        self.btnDown = QPushButton("▼", self)
        self.btnDown.setToolTip("Move down (Ctrl+Down)")
        self.btnDown.setFixedWidth(32)
        self.btnUp.clicked.connect(lambda: self.move_selected(-1))
        self.btnDown.clicked.connect(lambda: self.move_selected(1))

        self.btnRun.clicked.connect(self.onStart)
        self.btnAdd.clicked.connect(self.onAdd)
        self.btnEdit.clicked.connect(self.onEdit)
        self.btnDelete.clicked.connect(self.onDelete)
        # Buttons in a QDialog are autoDefault, so Enter anywhere fired the
        # first one (Add) instead of opening the selected profile.
        for button in (self.btnRun, self.btnAdd, self.btnEdit, self.btnDelete,
                       self.btnUp, self.btnDown):
            button.setAutoDefault(False)
            button.setDefault(False)
        self.main_window = None

        vbox.addWidget(self.filterEdit)
        vbox.addWidget(self.listWidget)
        hbox.addWidget(self.btnAdd)
        hbox.addWidget(self.btnRun)
        hbox.addWidget(self.btnEdit)
        hbox.addWidget(self.btnDelete)
        hbox.addWidget(self.btnUp)
        hbox.addWidget(self.btnDown)
        self.btnEdit.setEnabled(False)
        self.btnDelete.setEnabled(False)
        self.btnRun.setEnabled(False)
        self.main_profile = None
        vbox.addLayout(hbox)
        self.setLayout(vbox)
        self.resize(350, 250)
        self.setWindowTitle("Profiles")
        self.listWidget.currentItemChanged.connect(self.on_elements_changed)
        self.listWidget.itemSelectionChanged.connect(self.on_elements_changed)
        self.listWidget.installEventFilter(self)
        self.unlock_credentials()
        self.load()
        self.populate_list()
        with SettingsStore(self.settings).group():
            last_profile = self.settings.value("last_profile", "") or ""
        row = preselect_row(self.items, last_profile)
        if row >= 0:
            self.select_item(row)
        self.listWidget.doubleClicked.connect(self.onStart)

        # Listening is best-effort: when another window already holds the
        # socket, this one simply cannot receive handovers.
        self.instance_server = InstanceServer(self)
        self.instance_server.received.connect(self.open_location_request)
        self.instance_server.start()

        self.show()
        # Queued, so it runs once the launcher has painted: see the note on
        # deferred imports at the top of this file.
        QtCore.QTimer.singleShot(0, warm_up_imports)
        if self.startup.get("location"):
            QtCore.QTimer.singleShot(0, self._open_startup_location)

    def showEvent(self, event):
        # Center on the active screen once the frame geometry is known
        # (multi-monitor aware). Done here rather than in __init__ so window
        # decorations are accounted for.
        super().showEvent(event)
        center_on_screen(self)

    def _open_startup_location(self):
        """Open the location the command line named, once the UI is up."""
        location = str(self.startup.get("location") or "")
        if location:
            self.open_location_request(location)

    def profile_row_for(self, name) -> int:
        """The row of a profile by name, or -1."""
        wanted = str(name or "").strip()
        for index, item in enumerate(self.items):
            if str(item.name or "").strip() == wanted and wanted:
                return index
        return -1

    def open_location_request(self, location):
        """
        Act on an `s3://bucket/prefix` handed in by a launch or a second run.

        An open window takes it as a new tab; otherwise a profile is started
        and asked to land there.
        """
        location = str(location or "").strip()
        if not location:
            return
        window = getattr(self, "main_window", None)
        if window is not None and window.isVisible():
            bucket, prefix = window._parse_s3_location(location, "")
            if not bucket:
                return
            window.open_in_new_tab(bucket, prefix)
            window.raise_()
            window.activateWindow()
            return
        wanted = str(self.startup.get("profile") or "")
        row = self.profile_row_for(wanted)
        if row < 0 and wanted:
            # Never fall back to another profile when one was named: a typo in
            # "-p prod-readonly" must not open the location read-write.
            QMessageBox.warning(
                self, "Open location",
                f"There is no profile named '{wanted}'.")
            return
        if row < 0 and self.listWidget.count():
            # An index into self.items, not a list row: with a filter on,
            # list row 0 is whichever profile the filter left at the top.
            row = self._current_item_index()
            if row < 0:
                row = self._row_map[0]
        if row < 0:
            QMessageBox.information(
                self, "Open location",
                f"No profile is configured to open {location}.")
            return
        self.select_item(row)
        self.pending_location = location
        try:
            self.onStart()
        finally:
            # A failed or cancelled start must not leave the location waiting
            # for whichever profile the user runs next.
            self.pending_location = ""

    def unlock_credentials(self):
        """
        Make the credential key available for this run.

        Only the passphrase mode can actually fail here, and a wrong one is
        worth retrying rather than starting a session where every profile
        reports the same decryption error.
        """
        for _attempt in range(3):
            try:
                self.credential_store.load_key()
                return True
            except CredentialError as exc:
                answer = QMessageBox.question(
                    self, "Unlock credentials",
                    f"{exc}\n\nTry again?",
                    QMessageBox.StandardButton.Yes
                    | QMessageBox.StandardButton.No)
                if answer != QMessageBox.StandardButton.Yes:
                    return False
        return False

    def _stored_key(self):
        try:
            return self.credential_store.load_key()
        except CredentialError:
            return ""

    def _secrets_or_warn(self, item):
        """(access, secret, token) for a profile, or None after reporting."""
        try:
            return load_profile_secrets(self._stored_key(), item)
        except CredentialError as exc:
            QMessageBox.critical(
                self, "Credentials",
                f"Profile '{item.name}':\n\n{exc}")
            return None

    def _crypto_or_warn(self):
        """A validated Crypto for write paths, or None after reporting."""
        try:
            return require_crypto(self.credential_store.ensure_key())
        except CredentialError as exc:
            QMessageBox.critical(self, "Credentials", str(exc))
            return None

    def credential_storage(self):
        """Choose where the key protecting stored credentials lives."""
        store = self.credential_store
        current = store.mode()
        options = [
            (CREDENTIAL_STORE_LOCAL,
             "Settings file (default) — readable by anything that can read "
             "your config"),
            (CREDENTIAL_STORE_KEYRING,
             # Unavailable covers both "the package is missing" and "it is
             # installed but found no backend to talk to", which is the usual
             # answer on a headless Linux box.
             "OS secret store" + ("" if keyring_available()
                                  else " — unavailable here")),
            (CREDENTIAL_STORE_PASSPHRASE,
             "Passphrase — asked once each time s3duck starts"),
        ]
        labels = [label for _mode, label in options]
        index = [mode for mode, _label in options].index(current)
        chosen, ok = QInputDialog.getItem(
            self, "Credential storage",
            "Where to keep the key that protects saved credentials:",
            labels, index, False)
        if not ok:
            return
        mode = options[labels.index(chosen)][0]
        if mode == current:
            return
        passphrase = None
        if mode == CREDENTIAL_STORE_PASSPHRASE:
            passphrase = self._ask_passphrase(
                "Credential storage", "New passphrase:")
            if passphrase is None:
                return
            again = self._ask_passphrase(
                "Credential storage", "Repeat the passphrase:")
            if again != passphrase:
                QMessageBox.warning(
                    self, "Credential storage", "The passphrases differ.")
                return
        try:
            store.set_mode(mode, passphrase=passphrase)
        except CredentialError as exc:
            QMessageBox.critical(self, "Credential storage", str(exc))
            return
        QMessageBox.information(
            self, "Credential storage",
            f"The credential key now lives here:\n\n{store.describe()}")

    def _current_item_index(self) -> int:
        model = self.listWidget.selectionModel()
        row = model.currentIndex().row() if model is not None else -1
        row = selected_row_index(row, len(self._row_map))
        return self._row_map[row] if row >= 0 else -1

    def select_item(self, index):
        """Select the profile at items[index], clearing a filter that hides it."""
        if index not in self._row_map and self.filterEdit.text():
            self.filterEdit.clear()
        if index in self._row_map:
            self.listWidget.setCurrentIndex(
                self.listWidget.model().index(self._row_map.index(index), 0))

    def select_last(self):
        self.select_item(len(self.items) - 1)

    def _load_json(self, key) -> dict:
        with SettingsStore(self.settings).group():
            raw = self.settings.value(key, "") or ""
        try:
            data = json.loads(raw) if raw else {}
        except ValueError:
            data = {}
        return data if isinstance(data, dict) else {}

    def _save_json(self, key, data):
        with SettingsStore(self.settings).group():
            self.settings.setValue(key, json.dumps(data))

    def record_probe(self, item, ok, reason=""):
        """Remember how the last connect to *item* went, for its row."""
        probes = self._load_json("profile_probes")
        probe = {"state": "ok" if ok else "refused",
                 "when": time.strftime("%Y-%m-%d %H:%M"),
                 "reason": str(reason or "")[:200]}
        probes[item.name] = probe
        self._save_json("profile_probes", probes)
        item.probe = probe
        if ok:
            used = self._load_json("profile_last_used")
            used[item.name] = time.time()
            self._save_json("profile_last_used", used)
        self.populate_list(keep_selection=True)

    def _rename_profile_state(self, old, new):
        for key in ("profile_probes", "profile_last_used"):
            data = self._load_json(key)
            if old in data:
                data[new] = data.pop(old)
                self._save_json(key, data)
        jobs = read_jobs(SettingsStore(self.settings, old))
        if jobs and new != old:
            write_jobs(SettingsStore(self.settings, new), jobs)
            self._forget_sync_jobs(old)

    def _forget_profile_state(self, name):
        for key in ("profile_probes", "profile_last_used"):
            data = self._load_json(key)
            if data.pop(name, None) is not None:
                self._save_json(key, data)
        self._forget_sync_jobs(name)

    def _forget_sync_jobs(self, name):
        # A later profile of the same name must not inherit jobs that delete.
        store = SettingsStore(self.settings, name)
        store.remove(store.profile_key(SYNC_JOBS))

    def move_selected(self, delta):
        """Move the selected profile up or down; the order is what is saved."""
        if self.filterEdit.text():
            # A filtered view has no single meaning for "one place up".
            return False
        elem = self._current_item_index()
        if elem < 0:
            return False
        target = move_item(self.items, elem, delta)
        if target == elem:
            return False
        self.save_settings()
        self.populate_list()
        self.select_item(target)
        return True

    def sort_by_last_used(self):
        current = self._current_item_index()
        chosen = self.items[current] if current >= 0 else None
        self.items = order_by_last_used(
            self.items, self._load_json("profile_last_used"))
        self.save_settings()
        self.filterEdit.clear()
        self.populate_list()
        if chosen is not None:
            self.select_item(self.items.index(chosen))

    def copy_profile(self):
        elem = self._current_item_index()
        if elem < 0:
            return
        item = deepcopy(self.items[elem])
        # Names must stay unique: refreshed credentials, bookmarks and -p all
        # find a profile by name, so a second "x-copy" would be written over.
        base = "%s-copy" % item.name
        name, suffix = base, 2
        while name_taken(self.items, name):
            name, suffix = "%s-%d" % (base, suffix), suffix + 1
        item.name = name
        item.probe = None
        self.items.append(item)
        self.save_settings()
        self.populate_list()
        self.select_last()

    def _store_refreshed(self, item, minted) -> tuple:
        """Encrypt freshly minted credentials back onto a profile row."""
        crypto = self._crypto_or_warn()
        if crypto is None:
            return None
        item.enc_access_key = crypto.encrypt(minted["access_key"])
        item.enc_secret_key = crypto.encrypt(minted["secret_key"])
        item.enc_session_token = crypto.encrypt(minted.get("session_token", ""))
        item.session_expires = minted.get("expires", "")
        self.save_settings()
        self.populate_list()
        return (minted["access_key"], minted["secret_key"],
                minted.get("session_token", ""))

    def _refresh_from_process(self, item):
        """
        Mint new credentials by running the profile's credential_process.

        This is how an SSO or assumed-role session stays usable: the stored
        keys are a snapshot that lapses, the command is the thing that can
        produce another one.
        """
        def _mint(_worker):
            return run_credential_process(item.credential_process)

        minted, exc = run_with_progress(
            self, "Refreshing credentials for %s…" % item.name, _mint)
        if minted is None and exc is None:
            return None  # cancelled
        if exc is not None:
            QMessageBox.critical(self, "Refresh credentials", str(exc))
            return None
        return self._store_refreshed(item, minted)

    def _refresh_from_aws_file(self, item):
        """Re-read the ~/.aws profile this one was imported from."""
        entry = load_aws_profiles().get(item.aws_profile)
        if not entry:
            QMessageBox.warning(
                self, "Refresh credentials",
                "Profile '%s' is no longer in ~/.aws/credentials."
                % item.aws_profile)
            return None
        if not entry.get("access_key"):
            QMessageBox.warning(
                self, "Refresh credentials",
                "Profile '%s' in ~/.aws/credentials has no access key."
                % item.aws_profile)
            return None
        return self._store_refreshed(item, {
            "access_key": entry.get("access_key", ""),
            "secret_key": entry.get("secret_key", ""),
            "session_token": entry.get("session_token", ""),
            "expires": entry.get("expires", ""),
        })

    def _start_session(self, item, model) -> bool:
        """
        Give *model* the profile's renewable credentials or assumed role.

        False when the profile needs a one-time code and none was given. A
        role that needs none is assumed by the first request.
        """
        model.use_profile_credentials(item, credential_mint(
            item.credential_process, item.aws_profile))
        return unlock_session(self, model)

    def refresh_credentials(self, item=None, quiet=False):
        """
        Replace a profile's temporary credentials with fresh ones.

        Prefers the credential process, because it can mint a session without
        anything else having run first; falls back to re-reading the ~/.aws
        profile the keys were imported from.
        """
        if item is None:
            elem = self._current_item_index()
            if elem < 0:
                return None
            item = self.items[elem]
        if item.credential_process:
            return self._refresh_from_process(item)
        if item.aws_profile:
            return self._refresh_from_aws_file(item)
        if not quiet:
            QMessageBox.information(
                self, "Refresh credentials",
                "This profile has no credential process and was not imported "
                "from ~/.aws, so there is nothing to refresh from. Edit it and "
                "either import the profile again or set a credential process.")
        return None

    def check_profile(self):
        """
        Keep old behavior:
        still checks a specific bucket configured on this profile.
        """
        elem = self._current_item_index()
        if elem < 0:
            return
        item = self.items[elem]
        secrets = self._secrets_or_warn(item)
        if secrets is None:
            return
        acc_key, secret_key, session_token = secrets
        dm = _deferred("DataModel")(
            item.url,
            item.region,
            acc_key,
            secret_key,
            item.bucket_name,
            str_to_bool(item.no_ssl_check),
            str_to_bool(item.use_path),
            session_token=session_token,
            read_only=str_to_bool(item.read_only),
            requester_pays=str_to_bool(item.requester_pays),
            proxy_url=item.proxy_url,
            ca_bundle=item.ca_bundle,
        )
        if not self._start_session(item, dm):
            return
        # Same reasoning as onStart: this reaches the network (and may create
        # and delete a probe key), so it cannot run on the GUI thread.
        result, exc = run_with_progress(
            self, "Checking %s…" % item.name, lambda worker: dm.check_profile())
        if result is None and exc is None:
            return  # cancelled
        ok, reason = (False, str(exc)) if exc is not None else result
        self.record_probe(item, ok, reason)

        msgBox = QMessageBox()
        msgBox.setWindowTitle("Profile check")
        msgBox.setStandardButtons(QMessageBox.StandardButton.Ok)
        if ok:
            msgBox.setIcon(QMessageBox.Icon.Information)
            msgBox.setText("Check result OK")
        else:
            msgBox.setIcon(QMessageBox.Icon.Critical)
            msgBox.setText("Check failed: %s" % reason)
        msgBox.exec()

    def eventFilter(self, source, event):
        if (
            event.type() == QtCore.QEvent.Type.KeyPress
            and source is self.listWidget
        ):
            key = event.key()
            if event.modifiers() & Qt.KeyboardModifier.ControlModifier \
                    and key in (Qt.Key.Key_Up, Qt.Key.Key_Down):
                self.move_selected(-1 if key == Qt.Key.Key_Up else 1)
                return True
            handler = self.KEY_ACTIONS.get(key)
            if handler is not None:
                getattr(self, handler)()
                return True
        if (
            event.type() == QtCore.QEvent.Type.ContextMenu
            and source is self.listWidget
        ):
            copy_profile_action = None
            delete_action = None
            edit_profile_action = None
            check_action = None
            refresh_action = None
            menu = QMenu()
            ixs = self.listWidget.selectedIndexes()
            add_profile_action = QAction(
                themed_icon("list-add", os.path.join(
                            self.current_dir, "icons", "plus_24px.svg"
                        )),
                "Add profile",
            )
            menu.addAction(add_profile_action)
            storage_action = QAction(
                themed_icon("dialog-password", os.path.join(
                    self.current_dir, "icons", "settings_24px.svg")),
                "Credential storage…")
            menu.addAction(storage_action)
            import_action = QAction(
                themed_icon("document-open", os.path.join(self.current_dir, "icons", "folder_24px.svg")), "Import profiles…")
            export_action = QAction(
                themed_icon("document-save", os.path.join(self.current_dir, "icons", "download_24px.svg")), "Export profiles…")
            menu.addAction(import_action)
            sort_action = None
            if self.items:
                menu.addAction(export_action)
                sort_action = QAction("Sort by last used")
                menu.addAction(sort_action)
            if ixs:
                copy_profile_action = QAction(
                    themed_icon("edit-copy", os.path.join(
                                self.current_dir, "icons", "copy_24px.svg"
                            )),
                    "Copy profile",
                )
                edit_profile_action = QAction(
                    themed_icon("edit-clear", os.path.join(
                                self.current_dir, "icons", "edit_24px.svg"
                            )),
                    "Edit profile",
                )
                check_action = QAction(
                    themed_icon("applications-utilities", os.path.join(
                                self.current_dir, "icons", "ok_24px.svg"
                            )),
                    "Check profile",
                )
                refresh_action = QAction(
                    themed_icon("view-refresh", os.path.join(
                                self.current_dir, "icons", "refresh_24px.svg"
                            )),
                    "Refresh credentials",
                )
                delete_action = QAction(
                    themed_icon("edit-delete", os.path.join(
                                self.current_dir,
                                "icons",
                                "delete_24px.svg",
                            )),
                    "Delete profile",
                )
                menu.addAction(copy_profile_action)
                menu.addAction(edit_profile_action)
                menu.addAction(check_action)
                menu.addAction(refresh_action)
                menu.addAction(delete_action)

            clk = menu.exec(event.globalPos())
            if clk is None:
                return super().eventFilter(source, event)
            if clk == copy_profile_action:
                self.copy_profile()
            if clk == edit_profile_action:
                self.onEdit()
            if clk == delete_action:
                self.onDelete()
            if clk == check_action:
                self.check_profile()
            if refresh_action is not None and clk == refresh_action:
                self.refresh_credentials()
            if sort_action is not None and clk == sort_action:
                self.sort_by_last_used()
                return True
            if clk == add_profile_action:
                self.onAdd()
                return True
            if clk == storage_action:
                self.credential_storage()
                return True
            if clk == import_action:
                self.onImport()
                return True
            if clk == export_action:
                self.onExport()
                return True
        return super().eventFilter(source, event)

    def load(self):
        with SettingsStore(self.settings).group("profiles"):
            for index in range(self.settings.beginReadArray("profiles")):
                self.settings.setArrayIndex(index)
                self.items.append(
                    SettingsItem(
                        self.settings.value("name"),
                        self.settings.value("url"),
                        self.settings.value("region"),
                        self.settings.value("bucket_name"),
                        self.settings.value("access_key"),
                        self.settings.value("secret_key"),
                        self.settings.value("no_ssl_check", "false"),
                        self.settings.value("use_path", "false"),
                        self.settings.value("session_token", ""),
                        self.settings.value("read_only", "false"),
                        self.settings.value("color", ""),
                        self.settings.value("session_expires", ""),
                        self.settings.value("aws_profile", ""),
                        self.settings.value("credential_process", ""),
                        self.settings.value("public_base_url", ""),
                        self.settings.value("requester_pays", "false"),
                        self.settings.value("proxy_url", ""),
                        self.settings.value("ca_bundle", ""),
                        **{field: self.settings.value(field, "")
                           for field in EXTRA_FIELDS},
                    )
                )
            self.settings.endArray()
        probes = self._load_json("profile_probes")
        for item in self.items:
            item.probe = probes.get(item.name)

    def onStart(self):
        elem = self._current_item_index()
        if elem < 0:
            return
        item = self.items[elem]
        secrets = self._secrets_or_warn(item)
        if secrets is None:
            return
        acc_key, secret_key, session_token = secrets
        # Temporary credentials that have lapsed (or are about to) would fail
        # the connect probe with an opaque auth error, so mint a session first
        # when the profile knows how.
        state, _label = expiry_state(item.session_expires)
        if state in ("expired", "soon") or not acc_key:
            if item.credential_process or item.aws_profile:
                refreshed = self.refresh_credentials(item, quiet=True)
                if refreshed is not None:
                    acc_key, secret_key, session_token = refreshed
                elif state == "expired":
                    return
            elif state == "expired":
                if QMessageBox.question(
                    self, "Expired credentials",
                    "This profile's temporary credentials expired. Connect "
                    "anyway?",
                    QMessageBox.StandardButton.Yes
                    | QMessageBox.StandardButton.No,
                ) != QMessageBox.StandardButton.Yes:
                    return
        no_ssl_check = str_to_bool(item.no_ssl_check)
        use_path = str_to_bool(item.use_path)
        read_only = str_to_bool(item.read_only)

        # Build DataModel with NO bucket initially.
        dm = _deferred("DataModel")(
            item.url,
            item.region,
            acc_key,
            secret_key,
            "",  # start with no active bucket -> we'll show bucket list
            no_ssl_check,
            use_path,
            session_token=session_token,
            read_only=read_only,
            requester_pays=str_to_bool(item.requester_pays),
            proxy_url=item.proxy_url,
            ca_bundle=item.ca_bundle,
        )

        # A CA bundle that is not there surfaces as an SSLError deep inside
        # the first request, which reads like the server is broken.
        tls_problem = dm.check_tls_settings()
        if tls_problem:
            QMessageBox.warning(self, "Profile", tls_problem)

        # The window builds its own model of the profile and finds the session
        # started here, because this one is still alive then.
        if not self._start_session(item, dm):
            return

        # Sanity check creds: try to list buckets. Off the GUI thread, because
        # an unreachable endpoint blocks for the full botocore connect timeout
        # and the launcher would sit there frozen with no way to back out.
        def _probe(worker):
            dm.list_buckets()
            return True

        probed, exc = run_with_progress(
            self, "Connecting to %s…" % item.name, _probe)
        if probed is None and exc is None:
            return  # cancelled
        ok = probed is True
        reason = str(exc) if exc is not None else None
        self.record_probe(item, ok, reason)

        if ok:
            profile = ProfileSettings(
                profile_name=item.name,
                accent=item.color,
                url=item.url,
                region=item.region,
                # Empty, so MainWindow starts in bucket-list mode.
                bucket="",
                use_path=use_path,
                no_ssl_check=no_ssl_check,
                proxy_url=item.proxy_url,
                ca_bundle=item.ca_bundle,
                public_base_url=item.public_base_url,
                access_key=acc_key,
                secret_key=secret_key,
                session_token=session_token,
                session_expires=item.session_expires,
                aws_profile=item.aws_profile,
                credential_process=item.credential_process,
                read_only=read_only,
                requester_pays=str_to_bool(item.requester_pays),
                **extra_fields(item),
            )
            with SettingsStore(self.settings).group():
                self.settings.setValue("last_profile", item.name)
            self.main_profile = profile
            # The requested location goes to the constructor, which opens
            # it INSTEAD of the profile's last one. open_location() after
            # the fact found that reopen in flight and was refused, so
            # "s3duck s3://backups/db/" came up in whatever bucket the
            # profile had last been left in.
            start_location = None
            pending = getattr(self, "pending_location", "")
            if pending:
                self.pending_location = ""
                bucket, prefix = _deferred("MainWindow")._parse_s3_location(pending, "")
                if bucket:
                    start_location = (bucket, prefix)
            self.main_window = _deferred("MainWindow")(
                current_dir=self.current_dir, qsettings=self.settings,
                profile=profile, start_location=start_location)
            self.main_window.show()
            self.hide()
        else:
            msgBox = QMessageBox()
            msgBox.setWindowTitle("Profile check")
            msgBox.setStandardButtons(QMessageBox.StandardButton.Ok)
            msgBox.setIcon(QMessageBox.Icon.Critical)
            if reason:
                msgBox.setText("Cannot list buckets: %s" % reason)
            else:
                msgBox.setText("Cannot list buckets")
            msgBox.exec()

    def _ask_passphrase(self, title, prompt):
        text, ok = QInputDialog.getText(
            self, title, prompt, QLineEdit.EchoMode.Password)
        if not ok or not text:
            return None
        return text

    def onExport(self):
        """Write all profiles to a passphrase-encrypted bundle."""
        if not self.items:
            return
        path, _ = QFileDialog.getSaveFileName(
            self, "Export profiles", "s3duck-profiles.json",
            "Profile bundles (*.json);;All files (*)")
        if not path:
            return
        passphrase = self._ask_passphrase(
            "Export profiles",
            "Passphrase to protect the exported credentials:")
        if passphrase is None:
            return
        key = self._stored_key()
        payload = []
        for item in self.items:
            try:
                acc, sec, tok = load_profile_secrets(key, item)
            except CredentialError as exc:
                QMessageBox.critical(
                    self, "Export profiles",
                    f"Profile '{item.name}' could not be decrypted, so nothing "
                    f"was exported:\n\n{exc}")
                return
            payload.append({
                "name": item.name,
                "url": item.url,
                "region": item.region,
                "bucket_name": item.bucket_name,
                "access_key": acc,
                "secret_key": sec,
                "session_token": tok,
                "no_ssl_check": str(item.no_ssl_check),
                "use_path": str(item.use_path),
                "read_only": str(item.read_only),
                "color": str(item.color or ""),
                "session_expires": str(item.session_expires or ""),
                "aws_profile": str(item.aws_profile or ""),
                "credential_process": str(item.credential_process or ""),
                "public_base_url": str(item.public_base_url or ""),
                "requester_pays": str(item.requester_pays or "false"),
                "proxy_url": str(item.proxy_url or ""),
                "ca_bundle": str(item.ca_bundle or ""),
                **extra_fields(item),
            })
        try:
            blob = export_profile_bundle(payload, passphrase)
            with open(path, "wb") as handle:
                handle.write(blob)
        except (BundleError, OSError) as exc:
            QMessageBox.critical(self, "Export profiles", str(exc))
            return
        QMessageBox.information(
            self, "Export profiles",
            f"Exported {len(payload)} profile(s) to:\n{path}")

    def onImport(self):
        """Add profiles from a bundle produced by Export."""
        path, _ = QFileDialog.getOpenFileName(
            self, "Import profiles", "",
            "Profile bundles (*.json);;All files (*)")
        if not path:
            return
        passphrase = self._ask_passphrase(
            "Import profiles", "Passphrase used when the bundle was exported:")
        if passphrase is None:
            return
        try:
            with open(path, "rb") as handle:
                profiles = import_profile_bundle(handle.read(), passphrase)
        except (BundleError, OSError) as exc:
            QMessageBox.critical(self, "Import profiles", str(exc))
            return

        crypto = self._crypto_or_warn()
        if crypto is None:
            return
        # A bundle is somebody else's file. Its credential_process is a
        # command line this app runs on Run -- unasked, whenever the profile
        # has no keys or says they expired, both of which the bundle's author
        # also chooses. So the commands are shown and have to be accepted;
        # otherwise the profiles arrive without them.
        commands = [
            (str(entry.get("name") or "").strip(),
             str(entry.get("credential_process") or "").strip())
            for entry in profiles
            if str(entry.get("name") or "").strip()
            and str(entry.get("credential_process") or "").strip()]
        keep_commands = bool(commands) and self._confirm_imported_commands(
            commands)
        existing = {item.name for item in self.items}
        added = 0
        for entry in profiles:
            name = safe_profile_name(entry.get("name"))
            if not name:
                continue
            if not keep_commands:
                entry = dict(entry, credential_process="")
            # Never clobber a profile that is already configured here.
            while name in existing:
                name = f"{name}-imported"
            existing.add(name)
            self.items.append(
                SettingsItem(
                    name,
                    str(entry.get("url") or ""),
                    str(entry.get("region") or ""),
                    str(entry.get("bucket_name") or ""),
                    crypto.encrypt(str(entry.get("access_key") or "")),
                    crypto.encrypt(str(entry.get("secret_key") or "")),
                    str(entry.get("no_ssl_check", "false")).lower(),
                    str(entry.get("use_path", "false")).lower(),
                    crypto.encrypt(str(entry.get("session_token") or "")),
                    str(entry.get("read_only", "false")).lower(),
                    normalize_accent(entry.get("color", "")),
                    str(entry.get("session_expires") or ""),
                    str(entry.get("aws_profile") or ""),
                    str(entry.get("credential_process") or ""),
                    str(entry.get("public_base_url") or ""),
                    str(entry.get("requester_pays", "false")).lower(),
                    str(entry.get("proxy_url") or ""),
                    str(entry.get("ca_bundle") or ""),
                    **extra_fields(entry),
                )
            )
            added += 1
        if not added:
            QMessageBox.warning(
                self, "Import profiles", "The bundle contained no profiles.")
            return
        self.save_settings()
        self.populate_list()
        self.select_last()
        QMessageBox.information(
            self, "Import profiles", f"Imported {added} profile(s).")

    def _confirm_imported_commands(self, commands) -> bool:
        """Ask before keeping the commands an imported bundle would run."""
        shown = "\n".join(
            f"{name}:  {command}" for name, command in commands[:10])
        if len(commands) > 10:
            shown += f"\n… and {len(commands) - 10} more"
        box = QMessageBox(self)
        box.setIcon(QMessageBox.Icon.Warning)
        box.setWindowTitle("Import profiles")
        box.setTextFormat(Qt.TextFormat.PlainText)
        box.setText(
            f"{len(commands)} imported profile(s) fetch their credentials by "
            "running a command on this computer:\n\n"
            f"{shown}\n\n"
            "Keep these commands? Only do so if you trust where the bundle "
            "came from. Without them the profiles are imported with no "
            "command, and you can add one yourself.")
        box.setStandardButtons(QMessageBox.StandardButton.Yes
                               | QMessageBox.StandardButton.No)
        box.setDefaultButton(QMessageBox.StandardButton.No)
        return box.exec() == QMessageBox.StandardButton.Yes

    def save_settings(self):
        with SettingsStore(self.settings).group("profiles"):
            # beginWriteArray only overwrites rows 1..n: without this a deleted
            # profile's encrypted keys would stay in the file, next to the key
            # that decrypts them.
            self.settings.remove("profiles")
            self.settings.beginWriteArray("profiles")
            for index, item in enumerate(self.items):
                self.settings.setArrayIndex(index)
                self.settings.setValue("name", item.name)
                self.settings.setValue("url", item.url)
                self.settings.setValue("region", item.region)
                self.settings.setValue("bucket_name", item.bucket_name)
                self.settings.setValue("access_key", item.enc_access_key)
                self.settings.setValue("secret_key", item.enc_secret_key)
                self.settings.setValue("no_ssl_check", item.no_ssl_check)
                self.settings.setValue("use_path", item.use_path)
                self.settings.setValue("session_token", item.enc_session_token)
                self.settings.setValue("read_only", item.read_only)
                self.settings.setValue("color", item.color)
                self.settings.setValue("session_expires", item.session_expires)
                self.settings.setValue("aws_profile", item.aws_profile)
                self.settings.setValue(
                    "credential_process", item.credential_process)
                self.settings.setValue("public_base_url", item.public_base_url)
                self.settings.setValue("requester_pays", item.requester_pays)
                self.settings.setValue("proxy_url", item.proxy_url)
                self.settings.setValue("ca_bundle", item.ca_bundle)
                for field, text in extra_fields(item).items():
                    self.settings.setValue(field, text)
            self.settings.endArray()

    # The filter appears once the list stops fitting on one screen.
    FILTER_THRESHOLD = 6

    def populate_list(self, keep_selection=False):
        chosen = self._current_item_index() if keep_selection else -1
        self.filterEdit.setVisible(
            len(self.items) >= self.FILTER_THRESHOLD
            or bool(self.filterEdit.text()))
        self.listWidget.clear()
        self._row_map = filter_profile_rows(self.items, self.filterEdit.text())
        for index in self._row_map:
            item = self.items[index]
            summary = profile_summary(item)
            badges = profile_badges(item)
            row = QListWidgetItem(f"{item.name}\n{summary}")
            row.setData(Qt.ItemDataRole.UserRole, badges)
            row.setData(Qt.ItemDataRole.UserRole + 1, item.color)
            # The row elides; the tooltip is where the whole truth stays.
            row.setToolTip(" · ".join([summary] + badges) + "\n"
                           + describe_probe(getattr(item, "probe", None)))
            self.listWidget.addItem(row)
        if chosen >= 0:
            self.select_item(chosen)
        elif self._row_map and self.filterEdit.text():
            self.listWidget.setCurrentRow(0)
        self.on_elements_changed()

    def onAdd(self):
        settings = SettingsWindow(
            self, taken_names=[item.name for item in self.items])
        value = settings.exec()
        if value:
            crypto = self._crypto_or_warn()
            if crypto is None:
                return
            (
                name,
                url,
                region,
                bucket,
                access_key,
                secret_key,
                no_ssl_check,
                use_path,
                session_token,
                read_only,
                color,
                session_expires,
                aws_profile,
                credential_process,
                public_base_url,
                requester_pays,
                proxy_url,
                ca_bundle,
                *extra,
            ) = value
            enc_access_key = crypto.encrypt(access_key)
            enc_secret_key = crypto.encrypt(secret_key)
            enc_session_token = crypto.encrypt(session_token or "")
            self.items.append(
                SettingsItem(
                    name,
                    url,
                    region,
                    bucket,
                    enc_access_key,
                    enc_secret_key,
                    no_ssl_check,
                    use_path,
                    enc_session_token,
                    str(bool(read_only)).lower(),
                    normalize_accent(color),
                    session_expires,
                    aws_profile,
                    credential_process,
                    public_base_url,
                    str(bool(requester_pays)).lower(),
                    proxy_url,
                    ca_bundle,
                    **dict(zip(EXTRA_FIELDS, extra)),
                )
            )
            self.save_settings()
            self.populate_list()
            self.select_last()

    def onEdit(self):
        elem = self._current_item_index()
        if elem < 0:
            return
        item = self.items[elem]
        secrets = self._secrets_or_warn(item)
        if secrets is None:
            return
        crypto = self._crypto_or_warn()
        if crypto is None:
            return
        acc_key, secret_key, session_token = secrets
        settings = (
            item.name,
            item.url,
            item.region,
            item.bucket_name,
            acc_key,
            secret_key,
            item.no_ssl_check,
            item.use_path,
            session_token,
            item.read_only,
            item.color,
            item.session_expires,
            item.aws_profile,
            item.credential_process,
            item.public_base_url,
            item.requester_pays,
            item.proxy_url,
            item.ca_bundle,
            *extra_fields(item).values(),
        )
        settings = SettingsWindow(
            self, settings=settings,
            taken_names=[other.name for i, other in enumerate(self.items)
                         if i != elem])
        value = settings.exec()
        if value:
            (
                name,
                url,
                region,
                bucket,
                access_key,
                secret_key,
                no_ssl_check,
                use_path,
                session_token,
                read_only,
                color,
                session_expires,
                aws_profile,
                credential_process,
                public_base_url,
                requester_pays,
                proxy_url,
                ca_bundle,
                *extra,
            ) = value
            enc_access_key = crypto.encrypt(access_key)
            enc_secret_key = crypto.encrypt(secret_key)
            enc_session_token = crypto.encrypt(session_token or "")
            if name != item.name:
                self._rename_profile_state(item.name, name)
            self.items[elem] = SettingsItem(
                name,
                url,
                region,
                bucket,
                enc_access_key,
                enc_secret_key,
                no_ssl_check,
                use_path,
                enc_session_token,
                str(bool(read_only)).lower(),
                normalize_accent(color),
                session_expires,
                aws_profile,
                credential_process,
                public_base_url,
                str(bool(requester_pays)).lower(),
                proxy_url,
                ca_bundle,
                **dict(zip(EXTRA_FIELDS, extra)),
            )
            self.items[elem].probe = self._load_json(
                "profile_probes").get(name)
            self.save_settings()
            self.populate_list()
            self.select_item(elem)

    def onDelete(self):
        elem = self._current_item_index()
        if elem < 0:
            return
        qm = QMessageBox
        ret = qm.question(
            self,
            "",
            "Are you sure to delete objects : %s ?" % self.items[elem].name,
            qm.StandardButton.Yes | qm.StandardButton.No,
        )
        if ret == qm.StandardButton.Yes:
            self._forget_profile_state(self.items[elem].name)
            del self.items[elem]
            self.save_settings()
            self.populate_list()

    @QtCore.pyqtSlot()
    def on_elements_changed(self):
        movable = (bool(self.listWidget.selectedIndexes())
                   and not self.filterEdit.text())
        self.btnUp.setEnabled(movable)
        self.btnDown.setEnabled(movable)
        self.btnRun.setEnabled(
            self.listWidget.count() > 0
            and bool(self.listWidget.selectedIndexes())
        )
        self.btnEdit.setEnabled(
            self.listWidget.count() > 0
            and bool(self.listWidget.selectedIndexes())
        )
        self.btnDelete.setEnabled(
            self.listWidget.count() > 0
            and bool(self.listWidget.selectedIndexes())
        )


def parse_cli(argv) -> dict:
    """
    Read the command line: an optional profile and a location to open.

    Kept tiny and pure — the point is `s3duck s3://bucket/prefix` from a
    terminal, a chat link or a file manager, not a second CLI to learn.
    """
    out = {"profile": "", "location": "", "help": False, "unknown": []}
    items = list(argv or [])
    index = 0
    while index < len(items):
        item = str(items[index])
        if item in ("-h", "--help"):
            out["help"] = True
        elif item in ("-p", "--profile"):
            index += 1
            if index < len(items):
                out["profile"] = str(items[index])
        elif item.startswith("--profile="):
            out["profile"] = item.split("=", 1)[1]
        elif item.startswith("-"):
            out["unknown"].append(item)
        elif not out["location"]:
            out["location"] = item
        else:
            out["unknown"].append(item)
        index += 1
    return out


CLI_USAGE = """s3duck — GUI client for S3-compatible storage

  s3duck                          open the profile launcher
  s3duck s3://bucket/prefix/      open that location
  s3duck -p NAME s3://bucket/     open it with a named profile

A location handed to an already-running window opens there in a new tab."""


def main():
    args = parse_cli(sys.argv[1:])
    if args["help"]:
        print(CLI_USAGE)
        return
    # Only a location is handed over: a bare launch still opens its own
    # window, because two profiles side by side is a thing people want. A
    # named profile is never handed over either — the running window would
    # open the location under its own profile, not the one asked for.
    if (args["location"] and not args["profile"]
            and send_to_running_instance(args["location"])):
        return

    app = QApplication(sys.argv)
    # Before anything is read or written there: see restrict_config_dir.
    restrict_config_dir(
        os.path.dirname(QSettings("s3duck", "s3duck").fileName()))
    # Cross-platform font with emoji fallback
    font = QFont()
    # prefer system UI font; then add family fallbacks
    font.setFamilies([
        "Segoe UI", "Noto Sans", "Helvetica Neue", "Cantarell", "Ubuntu", "San Francisco",
        "Apple Color Emoji", "Noto Color Emoji", "Segoe UI Emoji"
    ])
    font.setPointSize(10)
    app.setFont(font)
    icon = QIcon(os.path.join(get_current_dir(), "resources", "ducky.ico"))
    app.setWindowIcon(icon)

    # Apply the saved theme before any window is shown.
    _settings = QSettings("s3duck", "s3duck")
    with SettingsStore(_settings).group():
        _saved_theme = _settings.value("theme", "system") or "system"
    apply_theme(app, _saved_theme)

    profiles = Profiles(startup=args)
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
