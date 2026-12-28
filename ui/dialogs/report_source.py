"""Offering the latest inventory report as the source for a listing tool."""

from PyQt6.QtWidgets import QMessageBox

from core.report_source import USAGE_FIELDS
from utils import run_with_progress


def choose_inventory_report(parent, model, prefix="", fields=USAGE_FIELDS):
    """
    Find the newest usable report, say how old it is, and ask.

    Returns the report, or None when there is none or the user would rather
    have the bucket as it is now.
    """
    clone = model.clone_for_worker()
    found, exc = run_with_progress(
        parent, "Looking for the latest inventory report…",
        lambda _w: clone.latest_inventory_report(
            prefix, fields=fields))
    if exc is not None:
        QMessageBox.warning(parent, "Inventory report", str(exc))
        return None
    if found is None:
        return None
    report, reason = found
    if report is None:
        QMessageBox.information(parent, "Inventory report", reason)
        return None
    if QMessageBox.question(
            parent, "Inventory report",
            f"The latest report ({report['config']}) was made on "
            f"{model.report_age(report)}.\n\nUse it instead of listing the "
            "bucket? It shows what was there then; anything added, changed "
            "or deleted since is not in it.") \
            != QMessageBox.StandardButton.Yes:
        return None
    return report
