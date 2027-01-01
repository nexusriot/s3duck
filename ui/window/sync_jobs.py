"""Saved sync jobs: kept per profile, opened as a reviewed plan."""

from core.sync_jobs import put_job, read_jobs, remove_job, write_jobs
from ui.dialogs.compare import SyncDialog
from ui.dialogs.sync_jobs import SyncJobsDialog


class SyncJobsMixin:
    """Tools → Saved sync jobs…"""

    def load_sync_jobs(self) -> list:
        return read_jobs(self.store)

    def save_sync_job(self, job):
        # Read again each time: another window may have saved one meanwhile.
        write_jobs(self.store, put_job(self.load_sync_jobs(), job))
        self.log(f"saved sync job '{job['name']}'")

    def delete_sync_job(self, name):
        write_jobs(self.store, remove_job(self.load_sync_jobs(), name))
        self.log(f"deleted sync job '{name}'")

    def open_sync_jobs(self):
        dlg = SyncJobsDialog(self, self)
        if dlg.exec() and dlg.chosen is not None:
            self.run_sync_job(dlg.chosen)

    def run_sync_job(self, job):
        """Preview *job*, whichever bucket is open; running it is one click."""
        dlg = SyncDialog(self, self, self.model_for_bucket(job["bucket"]),
                         job["prefix"], job=job)
        dlg.start_preview()
        dlg.exec()

    def model_for_bucket(self, bucket):
        """A worker's copy of the model, bound to *bucket*."""
        model = self.data_model.clone_for_worker()
        if bucket != self.data_model.bucket:
            # Where the open bucket lives says nothing about this one.
            model.bucket = bucket
            model.current_folder = ""
            model.prev_folder = ""
            model.endpoint_url = model.profile_endpoint_url
            model.use_path = model.profile_use_path
            model.region_name = model.profile_region
            model._client = None
        return model
