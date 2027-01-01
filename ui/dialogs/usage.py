"""What a bucket holds, by category, storage class and estimated cost.
"""

import html as _html
import threading
from PyQt6.QtCore import QThread, Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QDialog, QHBoxLayout, QLabel, QPushButton, QVBoxLayout,
)
from core.bucket_metrics import WHAT_IT_COUNTS
from core.naming import _human_bytes
from core.treemap import build_prefix_tree, node_at_path, treemap_children
from model import TransferCancelled
from ui.dialogs.report_source import choose_inventory_report
from ui.widgets.charts import PieWidget, TreemapWidget
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
)


class SizeExplorerDialog(DialogDismissMixin, QDialog):
    """Drill into a bucket by prefix, sized by what it actually holds."""

    def __init__(self, parent, main_window, model, prefix):
        super().__init__(parent)
        self._mw = main_window
        self._model = model
        self._prefix = prefix or ""
        self._root = {}
        self._path = []
        self._thread = None
        self._worker = None
        self._cancel = None
        # The inventory report on show, or None for the bucket itself.
        self._report = None
        self._scan_token = 0

        self.setWindowTitle(f"Size explorer — {model.bucket}/{self._prefix}")
        self.resize(880, 620)

        self._breadcrumb = QLabel("")
        self._breadcrumb.setWordWrap(True)
        self._up = QPushButton("Up")
        self._up.clicked.connect(self.go_up)
        self._rescan = QPushButton("Rescan")
        self._rescan.clicked.connect(lambda: self._scan())
        self._from_report = QPushButton("From inventory report…")
        self._from_report.setToolTip(
            "Draw this from the latest S3 Inventory report instead of "
            "listing the bucket")
        self._from_report.clicked.connect(lambda: self.use_report())

        top = QHBoxLayout()
        top.addWidget(self._up)
        top.addWidget(self._breadcrumb, 1)
        top.addWidget(self._from_report)
        top.addWidget(self._rescan)

        self._map = TreemapWidget()
        self._map.drilled.connect(self.drill)
        self._info = QLabel("Scanning…")
        self._info.setWordWrap(True)

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(close_btn)

        layout = QVBoxLayout(self)
        layout.addLayout(top)
        layout.addWidget(self._map, 1)
        layout.addWidget(self._info)
        layout.addLayout(row)
        self._scan()

    def stop_threads(self):
        if self._cancel is not None:
            self._cancel.set()
        thread, self._thread, self._worker = self._thread, None, None
        join_qthread(thread)

    def use_report(self):
        """Switch to the latest inventory report, stopping a running scan."""
        report = choose_inventory_report(self, self._model, self._prefix)
        if report is None:
            return False
        if self._thread is not None:
            # The answer of the scan being dropped must not land on top of
            # the report's.
            self._scan_token += 1
            self.stop_threads()
        self._scan(report)
        return True

    def _scan(self, report=None):
        if self._thread is not None:
            return
        self._report = report
        self._scan_token += 1
        token = self._scan_token
        clone = self._model.clone_for_worker()
        bucket = self._model.bucket
        prefix = self._prefix
        cancel = threading.Event()
        self._cancel = cancel
        self._info.setText("Reading the inventory report…" if report
                           else "Scanning…")
        self._rescan.setEnabled(False)

        stamp = getattr(self._mw, "prefix_scan_stamp", lambda: None)()

        def _run(_worker):
            entries = []
            # Shared with Usage and the duplicate finder: opened after one of
            # them on the same prefix, this costs no listing. Rescan asks as
            # the same consumer again, which always reads the bucket.
            rows = (clone.inventory_scan(report, prefix, cancel_event=cancel)
                    if report else clone.shared_prefix_scan(
                        prefix, consumer="size explorer", bucket_name=bucket,
                        stamp=stamp, cancel_event=cancel))
            for key, size, _storage, _etag, _modified in rows:
                if cancel.is_set():
                    raise TransferCancelled("cancelled")
                relative = key[len(prefix):] if key.startswith(prefix) else key
                entries.append((relative, size))
            return build_prefix_tree(entries)

        self._thread = QThread(self)
        self._worker = FuncWorker(_run)
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(
            lambda result, exc: self._on_scanned(result, exc)
            if token == self._scan_token else None)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def _on_scanned(self, result, exc):
        thread, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(thread)
        self._rescan.setEnabled(True)
        if exc is not None:
            self._info.setText(f"Scan failed: {exc}")
            return
        self._root = result or {}
        self._path = []
        self._render()

    def current_node(self) -> dict:
        return node_at_path(self._root, self._path)

    def drill(self, name):
        node = node_at_path(self._root, self._path + [name])
        if not node or not node.get("children"):
            return   # a leaf object, not a prefix
        self._path.append(name)
        self._render()

    def go_up(self):
        if self._path:
            self._path.pop()
            self._render()

    def _render(self):
        node = self.current_node()
        rows = treemap_children(node)
        self._map.set_rows(rows)
        where = "/".join(self._path)
        self._breadcrumb.setText(
            f"{self._model.bucket}/{self._prefix}{where}"
            + ("/" if where else ""))
        self._up.setEnabled(bool(self._path))
        self._info.setText(
            f"{_human_bytes(node.get('size', 0))} in "
            f"{node.get('count', 0)} object(s) · {len(rows)} entries here"
            + ("  ·  click a tile to go deeper" if rows else "")
            + (f"\nFrom the inventory report of "
               f"{self._model.report_age(self._report)}; Rescan reads the "
               "bucket itself." if self._report else ""))


class BucketUsageDialog(QDialog):
    # The user asked for the running calculation to stop.
    cancel_requested = pyqtSignal()
    # Where the figures should come from, once there is a choice.
    scan_requested = pyqtSignal()
    report_requested = pyqtSignal()
    history_requested = pyqtSignal(str, str)

    def __init__(self, bucket_name: str, prefix: str = "", parent=None):
        super().__init__(parent)
        self.setWindowTitle("Usage")
        self.setModal(False)

        self._bucket = bucket_name
        self._prefix = prefix or ""

        self.title = QLabel(self._title_html(bucket_name, self._prefix))
        self.total_lbl = QLabel("Total: <b>Calculating…</b>")
        # Which of the three sources is on show, and as of when.
        self.source_lbl = QLabel("")
        self.source_lbl.setWordWrap(True)
        self.source_lbl.hide()

        self.pie = PieWidget({"Documents": 0, "Media": 0, "Other": 0}, self)

        self.legend_labels = {}
        legend = QVBoxLayout()
        for k in ["Documents", "Media", "Other"]:
            lbl = QLabel(f"{k}: Calculating…")
            self.legend_labels[k] = lbl
            legend.addWidget(lbl)
        legend.addStretch(1)

        self.top_groups = QLabel("<b>Top groups</b><br><pre>Calculating…</pre>")
        self.top_groups.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)

        self.by_class = QLabel("<b>Storage classes</b><br><pre>Calculating…</pre>")
        self.by_class.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        # Only ever filled for an AWS endpoint: the bundled prices are AWS
        # list prices, and quoting them at a MinIO endpoint invents a number.
        self.cost = QLabel("")
        self.cost.setTextInteractionFlags(
            Qt.TextInteractionFlag.TextSelectableByMouse)
        self.cost.hide()
        self.largest = QLabel("<b>Largest objects</b><br><pre>Calculating…</pre>")
        self.largest.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)

        top = QHBoxLayout()
        top.addWidget(self.pie, 0)
        top.addLayout(legend, 1)

        btn = QPushButton("Close")
        btn.clicked.connect(self.close)
        # A whole-bucket walk is a LIST per thousand objects; on a large
        # bucket that is minutes and money nobody should have to sit out.
        self.cancel_btn = QPushButton("Cancel")
        self.cancel_btn.setEnabled(False)
        self.cancel_btn.clicked.connect(self._request_cancel)
        buttons = QHBoxLayout()
        self.scan_btn = QPushButton("Scan the bucket")
        self.scan_btn.setToolTip(
            "List every object: exact and current, one request per thousand")
        self.scan_btn.clicked.connect(lambda: self.scan_requested.emit())
        self.report_btn = QPushButton("Use inventory report")
        self.report_btn.clicked.connect(lambda: self.report_requested.emit())
        self.scan_btn.hide()
        self.report_btn.hide()
        buttons.addWidget(self.cancel_btn)
        buttons.addWidget(self.scan_btn)
        buttons.addWidget(self.report_btn)
        buttons.addStretch(1)
        self.history_btn = QPushButton("History…")
        self.history_btn.setToolTip(
            "Earlier counts of this location, and which folders grew")
        self.history_btn.clicked.connect(
            lambda: self.history_requested.emit(self._bucket, self._prefix))
        buttons.addWidget(self.history_btn)
        buttons.addWidget(btn)

        layout = QVBoxLayout()
        layout.addWidget(self.title)
        layout.addWidget(self.total_lbl)
        layout.addWidget(self.source_lbl)
        layout.addLayout(top)
        layout.addWidget(self.top_groups)
        layout.addWidget(self.by_class)
        layout.addWidget(self.cost)
        layout.addWidget(self.largest)
        layout.addLayout(buttons)
        self.setLayout(layout)

    def _request_cancel(self):
        self.cancel_btn.setEnabled(False)
        self.total_lbl.setText("Total: <b>Cancelling…</b>")
        self.cancel_requested.emit()

    def set_progress(self, count, total):
        """How far the running scan has got."""
        if not self.cancel_btn.isEnabled():
            return   # finished, or being cancelled: a late report is stale
        self.total_lbl.setText(
            "Total: <b>Calculating…</b> "
            f"{_human_bytes(int(total or 0))} in {int(count or 0)} "
            "object(s) so far")

    def set_cancelled(self, bucket_name: str, prefix: str = ""):
        self.set_error(bucket_name, prefix, "The calculation was cancelled.")
        self.total_lbl.setText("Total: <b>cancelled</b>")

    def _set_source(self, text):
        self.source_lbl.setText(text)
        self.source_lbl.setVisible(bool(text))

    def _enable_sources(self, enabled):
        self.scan_btn.setEnabled(enabled)
        self.report_btn.setEnabled(enabled)

    def reset_sources(self):
        """A new target: nothing is known about its sources yet."""
        self.scan_btn.hide()
        self.report_btn.hide()

    def set_metrics(self, bucket_name, prefix, figures):
        """CloudWatch's totals, dated; what only a scan can say is left open."""
        self.set_result(
            bucket_name, "", figures["total"], {}, {},
            count=figures.get("count") or 0,
            by_class=figures.get("by_class"), cost=figures.get("cost"),
            colder=figures.get("colder"),
            source=(f"As of {figures['date']:%Y-%m-%d}. " + WHAT_IT_COUNTS))
        if figures.get("overhead"):
            self.by_class.setText(
                self.by_class.text().replace(
                    "</pre>", "\n" + f"{'(billed overhead)':22s}  "
                    f"{_human_bytes(figures['overhead'])}</pre>"))
        for name, label in self.legend_labels.items():
            label.setText(f"{name}: needs a scan or a report")
        self.top_groups.setText(
            "<b>Top groups</b><br><pre>needs a scan or a report</pre>")
        self.largest.setText(
            "<b>Largest objects</b><br><pre>needs a scan or a report</pre>")

    def set_sources(self, report_age="", note=""):
        """Offer the scan, and the report when there is one."""
        self.cancel_btn.setEnabled(False)
        self.scan_btn.show()
        self.report_btn.setVisible(bool(report_age))
        if report_age:
            self.report_btn.setText(f"Use inventory report of {report_age}")
        self._enable_sources(True)
        if note:
            self._set_source((self.source_lbl.text() + " " + note).strip())

    def set_waiting(self):
        """No figures yet, and the choice of where from is the user's."""
        self.set_error(self._bucket, self._prefix, "choose a source below")
        self.total_lbl.setText("Total: <b>not counted yet</b>")

    def _title_html(self, bucket: str, prefix: str) -> str:
        bucket, prefix = _html.escape(bucket or ""), _html.escape(prefix or "")
        if prefix:
            return f"<b>{bucket}</b><br><span style='color:#666;'>/{prefix}</span>"
        return f"<b>{bucket}</b>"

    def set_calculating(self, bucket_name: str, prefix: str = ""):
        self._bucket = bucket_name
        self._prefix = prefix or ""
        title = f"<b>{_html.escape(bucket_name)}</b>" + (f"<br><span style='color:#666'>/{_html.escape(prefix)}</span>" if prefix else "")
        self.title.setText(title)

        self._set_source("")
        self._enable_sources(False)
        self.total_lbl.setText("Total: <b>Calculating…</b>")
        self.cancel_btn.setEnabled(True)
        self.pie.set_data({"Documents": 0, "Media": 0, "Other": 0})
        for k in ["Documents", "Media", "Other"]:
            self.legend_labels[k].setText(f"{k}: Calculating…")
        self.top_groups.setText("<b>Top groups</b><br><pre>Calculating…</pre>")
        self.by_class.setText("<b>Storage classes</b><br><pre>Calculating…</pre>")
        self.cost.hide()
        self.largest.setText("<b>Largest objects</b><br><pre>Calculating…</pre>")

    def set_error(self, bucket_name: str, prefix: str, err: Exception):
        self._bucket = bucket_name
        title = f"<b>{_html.escape(bucket_name)}</b>" + (f"<br><span style='color:#666'>/{_html.escape(prefix)}</span>" if prefix else "")
        self.title.setText(title)

        self.cancel_btn.setEnabled(False)
        self._set_source("")
        self._enable_sources(True)
        self.total_lbl.setText("Total: <b>n/a</b>")
        for k in ["Documents", "Media", "Other"]:
            self.legend_labels[k].setText(f"{k}: n/a")
        self.top_groups.setText(f"<b>Top groups</b><br><pre>n/a\n{_html.escape(str(err))}</pre>")
        self.by_class.setText("<b>Storage classes</b><br><pre>n/a</pre>")
        self.cost.hide()
        self.largest.setText("<b>Largest objects</b><br><pre>n/a</pre>")

    @staticmethod
    def cost_html(cost, colder) -> str:
        """The estimated-cost panel, or "" when there is nothing to show."""
        if not cost:
            return ""
        lines = [f"{'Storage (estimated)':22s}  ${cost['total']:,.2f} / month"]
        for name, amount in sorted(cost.get("by_class", {}).items(),
                                   key=lambda kv: kv[1], reverse=True):
            if amount:
                lines.append(f"  {name:20s}  ${amount:,.2f}")
        if cost.get("unpriced"):
            lines.append("  not priced: " + ", ".join(cost["unpriced"]))
        if colder:
            lines.append("")
            lines.append("If the STANDARD bytes moved:")
            for name, amount, saving, caveat in colder:
                lines.append(
                    f"  {name:20s}  ${amount:,.2f}  "
                    f"(saves ${saving:,.2f})  — {caveat}")
        return ("<b>Estimated cost</b> "
                "<span style='color:#666;'>us-east-1 list price, storage "
                "only — requests, retrieval and transfer are not "
                "included</span><br><pre>" + "\n".join(lines) + "</pre>")

    def set_result(self, bucket_name: str, prefix: str, total: int, by_cat: dict,
                   by_top: dict, count: int = 0, by_class: dict = None,
                   largest=None, cost=None, colder=None, source=""):
        self._bucket = bucket_name
        title = f"<b>{_html.escape(bucket_name)}</b>" + (f"<br><span style='color:#666'>/{_html.escape(prefix)}</span>" if prefix else "")
        self.title.setText(title)

        self.cancel_btn.setEnabled(False)
        self._set_source(source)
        self._enable_sources(True)
        self.total_lbl.setText(
            f"Total: <b>{_human_bytes(int(total))}</b>"
            + (f" in <b>{int(count)}</b> object(s)" if count else ""))

        norm_cat = {"Documents": 0, "Media": 0, "Other": 0}
        for k, v in (by_cat or {}).items():
            if k in norm_cat:
                norm_cat[k] = int(v or 0)

        self.pie.set_data(norm_cat)
        for k in ["Documents", "Media", "Other"]:
            self.legend_labels[k].setText(f"{k}: {_human_bytes(norm_cat[k])}")

        lines = []
        for k, v in (by_top or {}).items():
            lines.append(_html.escape(f"{k:24s}  {_human_bytes(int(v or 0))}"))
        if not lines:
            lines = ["(empty)"]

        self.top_groups.setText("<b>Top groups</b><br><pre>" + "\n".join(lines) + "</pre>")

        class_lines = [
            f"{name:22s}  {_human_bytes(int(size or 0))}"
            for name, size in sorted((by_class or {}).items(),
                                     key=lambda kv: kv[1], reverse=True)
        ] or ["(empty)"]
        self.by_class.setText(
            "<b>Storage classes</b><br><pre>" + "\n".join(class_lines) + "</pre>")

        html = self.cost_html(cost, colder or [])
        self.cost.setText(html)
        self.cost.setVisible(bool(html))

        big_lines = [
            _html.escape(f"{_human_bytes(int(size or 0)):>10s}  {name}")
            for size, name in (largest or [])
        ] or ["(empty)"]
        self.largest.setText(
            "<b>Largest objects</b><br><pre>" + "\n".join(big_lines) + "</pre>")
