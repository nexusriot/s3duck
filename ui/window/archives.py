"""Opening ZIP objects as archives."""

from ui.dialogs.archive import ArchiveDialog


class ArchivesMixin:
    """The archive windows that are open."""

    def open_archive(self, key):
        """List what is in the ZIP at *key* and offer to extract from it."""
        dlg = ArchiveDialog(self, self.data_model.clone_for_worker(), key)
        windows = self.__dict__.setdefault("_archive_windows", [])
        windows.append(dlg)
        dlg.finished.connect(
            lambda _r: windows.remove(dlg) if dlg in windows else None)
        dlg.show()
        return dlg

    def close_archives(self):
        for dlg in list(self.__dict__.get("_archive_windows", [])):
            dlg.close()
