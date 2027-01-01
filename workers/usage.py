"""Totalling a bucket's size off the UI thread, by category and class.
"""

from PyQt6.QtCore import QObject, pyqtSignal, pyqtSlot
from core.errors import TransferCancelled
from core.naming import categorize_key
from core.usage_history import DIRECT
from model import Model as DataModel


class UsageWorker(QObject):
    finished = pyqtSignal(str, str, object)  # bucket, prefix, result_or_exc
    # Objects and bytes counted so far. The byte count is an object because
    # a bucket passes what a 32-bit signal argument holds almost at once.
    progress = pyqtSignal(int, object)

    def __init__(self, data_model, bucket_name: str, prefix: str,
                 cancel_event=None, stamp=None, report=None):
        super().__init__()
        self.data_model = data_model
        self.bucket_name = bucket_name
        self.prefix = prefix or ""
        self.cancel_event = cancel_event
        # Passed through to the shared scan: what the window counts as
        # "nothing has changed since".
        self.stamp = stamp
        # An inventory report to total instead of the bucket itself.
        self.report = report

    @pyqtSlot()
    def run(self):
        try:
            total = 0
            count = 0
            by_cat = {"Documents": 0, "Media": 0, "Other": 0}
            by_top = {}
            by_class = {}
            largest = []
            folders = {}

            pref = self.prefix or ""
            pref_len = len(pref)

            # The scan the size explorer and the duplicate finder use too:
            # whichever of the three runs first pays for the listing.
            if self.report is not None:
                rows = self.data_model.bound_to_bucket(
                    self.bucket_name).inventory_scan(
                        self.report, pref, cancel_event=self.cancel_event,
                        progress_cb=self.progress.emit)
            else:
                rows = self.data_model.shared_prefix_scan(
                    pref, consumer="usage", bucket_name=self.bucket_name,
                    stamp=self.stamp, cancel_event=self.cancel_event,
                    progress_cb=self.progress.emit)
            for k, s, storage, _etag, _modified in rows:
                if not k or str(k).endswith("/"):
                    continue
                key = str(k)
                sz = int(s or 0)
                total += sz
                count += 1

                cat = categorize_key(key)
                by_cat[cat] = by_cat.get(cat, 0) + sz

                cls = storage or "STANDARD"
                by_class[cls] = by_class.get(cls, 0) + sz

                rel = key[pref_len:] if key.startswith(pref) else key
                top = rel.split("/", 1)[0] if "/" in rel else "(files)"
                by_top[top] = by_top.get(top, 0) + sz
                # For the history: every folder, and under a name that a
                # folder called "(files)" cannot share.
                folder = folders.setdefault(
                    top + "/" if "/" in rel else DIRECT, [0, 0])
                folder[0] += sz
                folder[1] += 1

                largest.append((sz, rel))
                if len(largest) > 200:      # keep the scan memory-bounded
                    largest.sort(reverse=True)
                    del largest[50:]

            by_top = dict(sorted(by_top.items(), key=lambda kv: kv[1], reverse=True)[:12])
            largest.sort(reverse=True)

            self.finished.emit(self.bucket_name, self.prefix, {
                "total": total, "count": count, "by_cat": by_cat,
                "by_top": by_top, "by_class": by_class,
                "folders": folders,
                "largest": largest[:10],
                "cost": (DataModel.estimate_storage_cost(by_class)
                         if self.data_model.is_aws_endpoint() else None),
                "colder": (DataModel.colder_class_options(by_class)
                           if self.data_model.is_aws_endpoint() else []),
            })
        except Exception as exc:
            self.finished.emit(self.bucket_name, self.prefix, exc)


class UsageSourcesWorker(QObject):
    """
    Looks for an answer that needs no listing: CloudWatch, then a report.

    The metrics are announced on their own, before the report is looked for:
    they are the fast half, and the report's lookup reads the bucket the
    reports are delivered to.
    """

    metrics = pyqtSignal(object)             # figures, {} or an exception
    finished = pyqtSignal(object, object)    # report or None, reason

    def __init__(self, data_model, bucket_name, prefix, cancel_event=None):
        super().__init__()
        self.data_model = data_model
        self.bucket_name = bucket_name
        self.prefix = prefix or ""
        self.cancel_event = cancel_event

    @pyqtSlot()
    def run(self):
        try:
            # CloudWatch only knows whole buckets, which is no answer to a
            # question about one folder.
            figures = ({} if self.prefix else
                       self.data_model.bucket_metrics(self.bucket_name))
            if figures:
                figures["cost"] = DataModel.estimate_storage_cost(
                    figures["by_class"])
                figures["colder"] = DataModel.colder_class_options(
                    figures["by_class"])
        except Exception as exc:
            figures = exc
        self.metrics.emit(figures)
        try:
            if self.cancel_event is not None and self.cancel_event.is_set():
                self.finished.emit(None, TransferCancelled("cancelled"))
                return
            report, reason = self.data_model.bound_to_bucket(
                self.bucket_name).latest_inventory_report(
                    self.prefix, cancel_event=self.cancel_event)
            self.finished.emit(report, reason)
        except Exception as exc:
            self.finished.emit(None, exc)
