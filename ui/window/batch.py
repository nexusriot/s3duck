"""S3 Batch Operations, opened from the window."""

from PyQt6.QtWidgets import QDialog, QMessageBox
from ui.dialogs.batch import BatchJobDialog, BatchJobsDialog
from utils import run_with_progress


class BatchOpsWindowMixin:
    """Tools → Batch operations… and Tools → Batch jobs…"""

    def _batch_role_key(self):
        return self.store.profile_key("batch_role_arn")

    def _batch_refusal(self) -> str:
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            return "Open the bucket the job should run on first."
        return self.data_model.batch_unavailable_reason()

    def open_batch_job(self, preset=None):
        """
        Describe and create a job over the open bucket. *preset* fills the
        form in (see BatchJobDialog.prefill); the user still decides.
        """
        reason = self._batch_refusal()
        if reason:
            QMessageBox.information(self, "Batch operations", reason)
            return None
        if self.is_read_only():
            QMessageBox.information(
                self, "Batch operations",
                "This profile is read-only, and a batch job changes objects.")
            return None
        # Offered as a source only when there is one; a refusal here is not a
        # reason to stop, since the other two sources need no configuration.
        clone = self.data_model.clone_for_worker()
        configs, exc = run_with_progress(
            self, "Reading inventory configurations…",
            lambda _w: clone.list_inventory_configurations())
        if configs is None and exc is None:
            return None
        dlg = BatchJobDialog(
            self, self.data_model, inventory_configs=configs or [],
            role_arn=self.store.get_str(self._batch_role_key(), ""),
            prefix=self.data_model.current_folder or "")
        if preset:
            dlg.prefill(preset)
        if dlg.exec() != QDialog.DialogCode.Accepted or not dlg.job_id:
            return dlg
        self.store.set(self._batch_role_key(), dlg.role.text().strip())
        self.log(f"batch job {dlg.job_id} created: {dlg.summary()}")
        self.statusBar().showMessage(f"Batch job {dlg.job_id} created", 6000)
        self.open_batch_jobs(highlight=dlg.job_id)
        return dlg

    def open_batch_jobs(self, highlight=""):
        """The account's recent jobs in this bucket's region."""
        reason = self._batch_refusal()
        if reason:
            QMessageBox.information(self, "Batch jobs", reason)
            return None
        dlg = BatchJobsDialog(self, self.data_model,
                              read_only=self.is_read_only(),
                              highlight=highlight)
        dlg.refresh()
        dlg.exec()
        return dlg
