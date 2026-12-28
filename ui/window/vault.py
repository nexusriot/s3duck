"""Opening an encrypted vault in the current bucket."""

import json

from PyQt6.QtWidgets import QMessageBox
from core.vault import INSTALL_HINT, vault_available
from core.vault_check import options_from_record, options_to_record
from ui.dialogs.vault import VaultDialog


class VaultWindowMixin:
    """Tools → Encrypted vault…"""

    # Unlocked vaults by profile and bucket. On the instance once there is
    # one; never in the settings, which get only what options_to_record names.
    _vault_sessions = None

    def _vault_places(self) -> dict:
        raw = self.store.get_str(self.store.profile_key("vaults"), "")
        try:
            places = json.loads(raw) if raw else {}
        except ValueError:
            places = {}
        return places if isinstance(places, dict) else {}

    def _remember_vault(self, bucket, prefix, options):
        places = self._vault_places()
        places[bucket] = options_to_record(prefix, options)
        self.store.set(self.store.profile_key("vaults"), json.dumps(places))

    def open_vault(self):
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            QMessageBox.information(self, "Encrypted vault",
                                    "Open the bucket the vault is in first.")
            return None
        if not vault_available():
            QMessageBox.information(self, "Encrypted vault", INSTALL_HINT)
            return None
        bucket = self.data_model.bucket
        if self._vault_sessions is None:
            self._vault_sessions = {}
        place = self._vault_places().get(bucket)
        prefix, options = options_from_record(place)
        held = (self.store.profile_name, bucket)
        if place is None:
            prefix = self.data_model.current_folder or ""
        dlg = VaultDialog(self, self.data_model, prefix, options,
                          session=self._vault_sessions.get(held),
                          read_only=self.is_read_only(), log_fn=self.log)
        dlg.exec()
        if dlg.session is None:
            self._vault_sessions.pop(held, None)
        else:
            self._vault_sessions[held] = dlg.session
        if dlg.place is not None:
            self._remember_vault(bucket, *dlg.place)
        if dlg.touched:
            self.invalidate_listing_cache(bucket, sorted(dlg.touched))
            self.navigate(keep_cache=True)
        return dlg
