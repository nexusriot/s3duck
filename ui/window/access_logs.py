"""The access-log viewer, opened from the window."""

from ui.dialogs.access_logs import AccessLogDialog


class AccessLogWindowMixin:
    """Reading what the bucket's own access logs recorded."""

    def open_access_logs(self):
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            self.statusBar().showMessage("Open a bucket first", 2000)
            return None
        dlg = AccessLogDialog(self, self.data_model)
        dlg.exec()
        return dlg
