"""Where the listing is, and how it gets there."""

import os
import threading
from PyQt6.QtCore import (
    QItemSelectionModel, QModelIndex, QThread, QTimer, Qt, pyqtSlot,
)
from PyQt6.QtGui import QIcon
from PyQt6.QtWidgets import QApplication, QInputDialog, QMessageBox
from core.entries import Item
from core.formatting import _listing_summary
from core.job_footprint import _WRITE
from core.locations import (
    CROSS_PROFILE_METHODS, parse_location, serialize_location,
)
from core.listing_cache import ListingCache
from core.listing_patch import plan_listing_patch
from core.naming import _human_bytes, _to_epoch
from model import FSObjectType
from ui.constants import DEFAULT_LISTING_LIMIT, UP_ENTRY_LABEL
from ui.widgets.listing import SORT_KEY_ROLE, listing_row
from utils import release_worker_on_finish, themed_icon
from workers.navigation import BucketEnterWorker, NavigationWorker

try:
    from PyQt6 import sip
except ImportError:
    sip = None


# Jobs that change which buckets exist, so the cached bucket list goes too.
BUCKET_LIST_METHODS = ("delete_buckets",)
# Above this many row changes a patch redraws the listing instead of editing
# it row by row: each removal makes the view and the proxy shift what is
# below it.
PATCH_ROW_LIMIT = 500


class NavigationMixin:
    """Where the listing is, and how it gets there."""

    # How long finished jobs are gathered before the one listing that shows
    # their result. Ten jobs ending in a burst used to start ten relists.
    JOB_REFRESH_DELAY_MS = 300

    def _select_by_name(self, name: str) -> bool:
        ix = self.ix_by_name(name)
        if ix:
            self._normalize_selection_to_index(ix)
            return True
        return False

    def select_up_entry(self) -> bool:
        return self._select_by_name(UP_ENTRY_LABEL)

    def _remember_current_selection(self):
        try:
            if self.in_bucket_list_mode():
                _, name, t = self.get_row_primary_item(self.listview.currentIndex())
                if name and t == FSObjectType.BUCKET:
                    self._last_selected_bucket = name
                return
            _, name, _t = self.get_row_primary_item(self.listview.currentIndex())
            if name:
                key = (self.data_model.bucket or "", self.data_model.current_folder or "")
                self._last_selected_in_prefix[key] = name
        except Exception:
            pass

    def _begin_model_reset_ui(self):
        self.listview.setUpdatesEnabled(False)

        try:
            self.listview.setSortingEnabled(False)
        except Exception:
            pass

        sm = self.listview.selectionModel()
        if sm is not None:
            sm.blockSignals(True)
            sm.clearSelection()
            sm.clearCurrentIndex()

    def _normalize_selection_to_index(self, proxy_index: QModelIndex):
        if not proxy_index or not proxy_index.isValid():
            return
        sm = self.listview.selectionModel()
        if sm is None:
            self.listview.setCurrentIndex(proxy_index)
            try:
                self.listview.scrollTo(proxy_index)
            except Exception:
                pass
            try:
                self.listview.setFocus(Qt.FocusReason.OtherFocusReason)
            except Exception:
                pass
            return
        sm.blockSignals(True)
        sm.clearSelection()
        sm.setCurrentIndex(
            proxy_index,
            QItemSelectionModel.SelectionFlag.ClearAndSelect | QItemSelectionModel.SelectionFlag.Rows,
        )
        sm.blockSignals(False)
        try:
            self.listview.scrollTo(proxy_index)
        except Exception:
            pass
        try:
            self.listview.setFocus(Qt.FocusReason.OtherFocusReason)
        except Exception:
            pass

    def _end_model_reset_ui(self):
        sm = self.listview.selectionModel()
        if sm is not None:
            sm.blockSignals(False)
        try:
            self.listview.setSortingEnabled(True)
        except Exception:
            pass
        self.listview.setUpdatesEnabled(True)

    def bucket_enter_active(self) -> bool:
        th = self._bucket_enter_thread
        if th is None:
            return False
        if sip is not None:
            try:
                if sip.isdeleted(th):
                    self._bucket_enter_thread = None
                    self._bucket_enter_worker = None
                    return False
            except Exception:
                pass
        try:
            return th.isRunning()
        except RuntimeError:
            self._bucket_enter_thread = None
            self._bucket_enter_worker = None
            return False

    def in_bucket_list_mode(self) -> bool:
        return not bool(self.data_model.bucket)

    def _navigation_refusal(self) -> str:
        """Why a navigation cannot start right now, or "" when it can.

        Asked BEFORE a move commits its target to the model. Committing first
        and letting navigate() refuse afterwards left the model on the new
        prefix while the listing still showed the old one -- and every
        selection-based action then resolved the rows on screen under the
        wrong prefix: Delete on a visible "report.csv" removed
        "archive/report.csv".
        """
        if self.transfers_active():
            return "Transfers active — navigation is disabled"
        if self.bucket_enter_active():
            return "Opening bucket — please wait…"
        return ""

    def _refuse_navigation(self) -> bool:
        """Show why a navigation cannot start; True when it cannot."""
        reason = self._navigation_refusal()
        if reason:
            self.statusBar().showMessage(reason, 2000)
            return True
        return False

    def _go_to_prefix(self, prefix, **navigate_kwargs) -> bool:
        """Move inside the open bucket: check, then commit, then list."""
        if self._refuse_navigation():
            return False
        self.change_current_folder(prefix or "")
        navigate_kwargs.setdefault("use_cache", True)
        self.navigate(**navigate_kwargs)
        return True

    def listing_cache(self) -> ListingCache:
        """This window's cached listings (both panes read and fill it)."""
        if not hasattr(self, "_listing_cache"):
            self._listing_cache = ListingCache()
        return self._listing_cache

    def invalidate_listing_cache(self, bucket=None, prefixes=None, job=None):
        """
        Forget cached listings that a change may have made wrong.

        With a *bucket* and the key *prefixes* that changed, only the
        listings those can appear in go: the folders leading to each key and
        whatever lies beneath it. Sibling folders and other buckets keep
        theirs -- one upload used to cost every cached folder its listing.

        With neither, everything goes, the bucket list included: that is
        Refresh, a change of credentials, and any change whose reach is not
        known.

        *job* is the queue entry the change belongs to, when there is one;
        see _mark_shown_listing_stale.
        """
        cache = getattr(self, "_listing_cache", None)
        if bucket is None or prefixes is None:
            if cache is not None:
                cache.clear(bucket_list=True)
            self._mark_shown_listing_stale(None, None, job)
        else:
            for prefix in prefixes:
                if cache is not None:
                    cache.invalidate(bucket, prefix)
            self._mark_shown_listing_stale(bucket, prefixes, job)
        # Always, however narrow: a listing in flight must not be cached
        # over this, and a kept prefix scan is valid against this stamp.
        self._listing_cache_generation = getattr(
            self, "_listing_cache_generation", 0) + 1

    def _mark_shown_listing_stale(self, bucket, prefixes, job):
        """
        Note that the rows on screen may no longer be what the server holds.

        A job whose effect is then patched into those rows clears its own
        mark; anything else (a dialog that saved, a job that was not
        patched) stays until the folder is listed again. Rows carrying a
        foreign mark are never written back into the cache.
        """
        shown = getattr(self, "_listing_payload", None)
        if not shown:
            return
        if bucket is not None:
            here = shown["prefix"] or ""
            if shown["bucket"] != bucket or not any(
                    here.startswith(p or "") or (p or "").startswith(here)
                    for p in prefixes):
                return
        marks = self.__dict__.setdefault("_listing_stale_marks", set())
        marks.add(getattr(job, "entry_id", None) if job is not None else None)

    def invalidate_listing_cache_for_job(self, entry):
        """
        Forget the listings a queued job can change -- called when it starts
        and again when it ends, however it ends.

        The job's footprint already names every remote prefix it writes. A
        job without one, or one that runs alone because its reach is not
        known (another profile's connection, a method the footprint does not
        model), clears everything.
        """
        footprint = getattr(entry, "footprint", None)
        if footprint is None or footprint.exclusive:
            self.invalidate_listing_cache(job=entry)
            return
        written = {}
        for bucket, key, mode in footprint.remote:
            if mode == _WRITE:
                written.setdefault(bucket, []).append(key)
        for bucket, keys in written.items():
            self.invalidate_listing_cache(bucket, keys, job=entry)
        if entry.method in BUCKET_LIST_METHODS:
            cache = getattr(self, "_listing_cache", None)
            if cache is not None:
                cache.drop_buckets()

    def _bucket_list_cache_key(self):
        return (self.profile_name, self.data_model.profile_endpoint_url)

    def _listing_cache_key(self, bucket, prefix, flat=False):
        return (self.profile_name, self.data_model.profile_endpoint_url,
                bucket, prefix, self.listing_limit(), bool(flat))

    def listing_settled(self) -> bool:
        """True when the rows on screen are the listing of the model's
        location, so a selected row resolves to the key it shows.

        False while a listing or a bucket entry is in flight: the model has
        already moved, and the old rows -- still selected -- would resolve
        under the new prefix.
        """
        if getattr(self, "_nav_in_flight", False) or self.bucket_enter_active():
            return False
        shown = getattr(self, "_listing_location", None)
        here = (self.data_model.bucket or "",
                self.data_model.current_folder or "")
        return shown is None or shown == here

    def _refuse_unsettled_listing(self) -> bool:
        """Refuse a selection-based action while the listing is moving."""
        if self.listing_settled():
            return False
        self.statusBar().showMessage(
            "The listing is still loading — try again once it has", 3000)
        return True

    def _recover_from_failed_listing(self) -> bool:
        """
        A listing failed: make the model describe the rows on screen again.

        Within one bucket the old listing is still true, so the model goes
        back to its prefix (True). Rows from another bucket (or a bucket
        list) have nothing they resolve under any more, so they are dropped
        instead (False) -- the view has genuinely moved.
        """
        shown = getattr(self, "_listing_location", None)
        bucket = self.data_model.bucket or ""
        if shown is not None and shown[0] == bucket:
            self.data_model.current_folder = shown[1]
            return True
        if bucket:
            self.modelToListView([])
        else:
            self.modelToListView_bucket_mode([])
        self.update_s3_path_label()
        return False

    def _return_to_bucket_list_mode(self):
        """
        Leave the current bucket and go back to bucket list safely:
        - clear active bucket/prefix
        - restore profile_region so list_buckets() etc. sign correctly
        - restore *root* endpoint & addressing style
        - drop cached client so future self.data_model.client is rebuilt
        """
        # The pending undo belongs to the bucket we are leaving.
        self._clear_undo_delete()

        self.data_model.bucket = ""
        self.data_model.current_folder = ""
        self.data_model.prev_folder = ""

        # restore original root settings
        self.data_model.region_name = self.data_model.profile_region
        self.data_model.endpoint_url = self.data_model.profile_endpoint_url
        self.data_model.use_path = self.data_model.profile_use_path

        self.data_model._client = None  # force rebuild with profile settings on next access

    def select_first(self):
        if self.proxy.rowCount() > 0:
            index = self.proxy.index(0, 0)
            self.listview.setCurrentIndex(index)

    def _listing_icon(self, kind):
        """
        The icon for one kind of row, made once.

        Every row used to ask the icon theme for its own: twenty thousand
        lookups to end up with two pictures. Kept per theme, so a switch of
        theme still gets its own icons on the next listing.
        """
        theme = QIcon.themeName()
        icons = self.__dict__.setdefault("_listing_icons", {})
        if icons.get("theme") != theme:
            icons.clear()
            icons["theme"] = theme
        if kind not in icons:
            folder = os.path.join(self.current_dir, "icons")
            if kind == "bucket":
                icons[kind] = themed_icon(
                    "drive-harddisk", os.path.join(folder, "bucket_24px.svg"))
            elif kind == "up":
                icons[kind] = themed_icon(
                    "go-up", os.path.join(folder, "arrow_upward_24px.svg"))
            elif kind == "file":
                icons[kind] = QIcon().fromTheme(
                    "go-first",
                    QIcon(os.path.join(folder, "document_24px.svg")))
            else:
                icons[kind] = QIcon().fromTheme(
                    "network-server",
                    QIcon(os.path.join(folder, "folder_24px.svg")))
        return icons[kind]

    def _listing_sort(self):
        """(column, order) the header asks for; column -1 when unsorted."""
        header = self.listview.header()
        return header.sortIndicatorSection(), header.sortIndicatorOrder()

    def _item_row(self, i):
        """The cells of one object or folder row."""
        if i.type_ == FSObjectType.FILE:
            size_val = int(i.size or 0)
            return listing_row(
                i.type_, i.name,
                (_human_bytes(size_val), str(i.modified),
                 getattr(i, "storage_class", "") or "",
                 getattr(i, "etag", "") or ""),
                self._listing_icon("file"), size_val, _to_epoch(i.modified))
        return listing_row(i.type_, i.name, ("<DIR>", "", "", ""),
                           self._listing_icon("folder"))

    def _up_row(self):
        return listing_row(FSObjectType.FOLDER, UP_ENTRY_LABEL,
                           ("", "", "", ""), self._listing_icon("up"),
                           up=True)

    def _fill_listing(self, rows, column, order, up_row=None):
        """
        Put *rows* in the model already in the order the header asks for.

        Sorted here, once, on the keys each cell carries -- then the proxy
        is told the rows arrive in that order and passes them through. Left
        to sort for itself it placed every appended row by calling back
        into Python, and sorted the lot again when the view asked: seconds
        of a frozen window for one large folder.
        """
        self.model.setRowCount(0)
        if 0 <= column < self.model.columnCount():
            rows.sort(key=lambda row: row[column].data(SORT_KEY_ROLE),
                      reverse=(order == Qt.SortOrder.DescendingOrder))
            self.proxy.begin_presorted(column, order)
        else:
            self.proxy.begin_presorted(-1, order)
        if up_row is not None:
            self.model.appendRow(up_row)
        for row in rows:
            self.model.appendRow(row)

    def modelToListView_bucket_mode(self, bucket_items):
        """Populate the view with buckets only (no [..])."""
        self._begin_model_reset_ui()
        try:
            bucket_icon = self._listing_icon("bucket")
            rows = [
                listing_row(FSObjectType.BUCKET, b.name,
                            ("<BUCKET>", "", "", ""), bucket_icon)
                for b in bucket_items
            ]
            # The bucket list is always shown by name.
            self._fill_listing(rows, 0, Qt.SortOrder.AscendingOrder)
        finally:
            self._end_model_reset_ui()
        self._listing_location = ("", "")
        self._listing_payload = None
        self.__dict__.setdefault("_listing_stale_marks", set()).clear()

    def modelToListView(self, model_result):
        """
        Populate the view for objects inside a selected bucket.
        We inject '[..]' at top.
        """
        column, order = self._listing_sort()
        self._begin_model_reset_ui()
        try:
            rows = [self._item_row(i) for i in (model_result or ())]
            self._fill_listing(
                rows, column, order,
                up_row=self._up_row() if self.data_model.bucket else None)
        finally:
            self._end_model_reset_ui()
        # What the rows now on screen are a listing OF. A failed navigation
        # puts the model back here, and listing_settled() compares against it.
        self._listing_location = (self.data_model.bucket or "",
                                  self.data_model.current_folder or "")
        # The same rows as data: "Load more" appends to them and a finished
        # job is patched into them. The landing handler fills in the rest.
        self._listing_payload = dict(
            bucket=self._listing_location[0],
            prefix=self._listing_location[1],
            items=list(model_result or ()), truncated=False, marker="",
            flat=False) if self.data_model.bucket else None
        self.__dict__.setdefault("_listing_stale_marks", set()).clear()
        if self.thumbnail_view_active():
            self.request_thumbnails()

    def change_current_folder(self, new_folder):
        self.data_model.prev_folder = self.data_model.current_folder
        self.data_model.current_folder = new_folder
        return self.data_model.current_folder

    def list_doubleClicked(self, proxy_index: QModelIndex):

        if self.transfers_active():
            self.statusBar().showMessage("Transfers active — navigation is disabled", 2000)
            return

        if not proxy_index.isValid():
            return
        # The row is resolved under the model's location, which has already
        # moved while a listing is in flight.
        if self._refuse_unsettled_listing():
            return

        # Normalize selection
        sm = self.listview.selectionModel()
        if sm is not None:
            sm.blockSignals(True)
            sm.clearSelection()
            sm.setCurrentIndex(
                proxy_index,
                QItemSelectionModel.SelectionFlag.ClearAndSelect | QItemSelectionModel.SelectionFlag.Rows,
            )
            sm.blockSignals(False)

        # Always interpret based on the row's "Name" column.
        primary_item, name, t = self.get_row_primary_item(proxy_index)
        if primary_item is None:
            return

        # Enter bucket (async — enter_bucket makes S3 API calls, must not block main thread)
        if t == FSObjectType.BUCKET:
            self.enter_bucket_async(name)
            return

        if t == FSObjectType.FOLDER and name == UP_ENTRY_LABEL:
            if self.data_model.current_folder:
                self.goUp()
            else:
                # root of bucket -> go back to bucket list
                if self._refuse_navigation():
                    return
                self._return_to_bucket_list_mode()
                self.navigate(restore_name=self._last_selected_bucket,
                              use_cache=True)
            return

        # Normal folder navigation
        if t == FSObjectType.FOLDER:
            self._last_selected_in_prefix[(self.data_model.bucket or '', self.data_model.current_folder or '')] = name
            self._go_to_prefix(self.data_model.current_folder + f"{name}/",
                               select_up_entry=True)
            return

        # File -> open the in-app preview
        if t == FSObjectType.FILE:
            key = (self.data_model.current_folder or "") + name
            self.open_or_preview(key)
            return

    def enter_bucket_async(self, name: str, target_prefix: str = None,
                           probe: bool = False):
        """
        Open a bucket off the main thread (enter_bucket makes S3 API calls),
        then navigate into it — optionally straight to target_prefix.

        A bucket that opened before is listed straight away on the binding
        that worked then: one LIST instead of a probe and a LIST. If that
        listing fails this runs again with *probe* set.
        """
        if self.bucket_enter_active():
            # Already entering a bucket. Said rather than swallowed: a jump
            # dropped here without a word reads as the app ignoring the click.
            self.statusBar().showMessage("Opening bucket — please wait…", 2000)
            return
        if self.transfers_active():
            self.statusBar().showMessage(
                "Transfers active — navigation is disabled", 2000)
            return

        # A listing still in flight belongs to the location being left; if
        # it landed now it would be written onto whichever tab is current.
        self._nav_seq += 1
        self._nav_in_flight = False
        self._cancel_listing_in_flight()
        self._unproven_bucket = ""
        if not probe and self.data_model.adopt_cached_binding(name):
            self._unproven_bucket = name
            self._bucket_entered(name, target_prefix)
            return
        self.listview.setEnabled(False)
        self.statusBar().showMessage(f"Opening bucket '{name}'…", 0)

        th = QThread(self)
        wk = BucketEnterWorker(self.data_model, name)
        wk.moveToThread(th)
        th.started.connect(wk.run)
        wk.log_msg.connect(self.log)

        def _on_enter_success(bucket_name: str):
            if not self._closing:
                self._bucket_entered(bucket_name, target_prefix)

        def _on_enter_failure(bucket_name: str, err_msg: str):
            if self._closing:
                return
            self.listview.setEnabled(True)
            QMessageBox.critical(
                self,
                "Open bucket failed",
                f"Cannot open bucket '{bucket_name}': {err_msg}",
            )
            # A Back/Forward into this bucket never arrived; its trail
            # position must not claim it did -- and a reopen that failed is
            # no longer what the tab restore should wait for.
            self._abandon_history_step()
            self._tab_restore_target = None
            self._return_to_bucket_list_mode()
            # navigate() is async — the model is still empty here, so the
            # selection must be restored by the navigation-finished handler.
            self.navigate(restore_name=bucket_name, force=True)

        def _clear_enter_refs():
            self._bucket_enter_thread = None
            self._bucket_enter_worker = None

        wk.success.connect(_on_enter_success)
        wk.failure.connect(_on_enter_failure)
        wk.finished.connect(th.quit)
        release_worker_on_finish(th, wk)
        th.finished.connect(_clear_enter_refs)
        th.finished.connect(th.deleteLater)

        self._bucket_enter_thread = th
        self._bucket_enter_worker = wk
        th.start()

    def _bucket_entered(self, bucket_name, target_prefix):
        """The model is on *bucket_name*: list it, or *target_prefix* in it."""
        self._last_selected_bucket = bucket_name
        self._clear_undo_delete()
        self.listview.setEnabled(True)
        if target_prefix:
            # Entering resets navigation to the bucket root.
            self.data_model.current_folder = target_prefix
            self.data_model.prev_folder = ""
        self.navigate(select_up_entry=True, force=True, use_cache=True)

    def _park_nav_thread(self):
        """
        Keep a superseded navigation QThread reachable until it has finished.

        REGRESSION (crash): this used to drop the reference outright, on the
        grounds that the QThread is parented to this window and deleteLater()s
        itself once run() returns. Both are true, and neither helps when the
        window closes first — Qt then destroys a child QThread that is still
        running, which aborts the process. Navigating twice and quitting while
        the first listing was in flight was enough to do it. Parked threads are
        joined by _shutdown_threads; finished ones are pruned here.
        """
        self._cancel_listing_in_flight()
        self._nav_orphan_threads = [
            th for th in (*self._nav_orphan_threads, self._nav_thread)
            if th is not None and self._thread_is_running(th)
        ]
        self._nav_thread = None
        self._nav_worker = None

    def _cancel_listing_in_flight(self):
        """
        Tell the listing that is running that nobody wants it any more.

        Its result was already going to be thrown away (the _nav_seq check);
        this stops it asking for the pages it has not fetched yet. Entering
        a folder of fifty thousand entries and leaving at once used to pay
        for all fifty LISTs.
        """
        cancel = self.__dict__.get("_nav_cancel")
        if cancel is not None:
            cancel.set()
        self._nav_cancel = None

    def _start_listing_worker(self, seq, bucket, prefix, flat=False,
                              start_after=""):
        cancel = threading.Event()
        th = QThread(self)
        wk = NavigationWorker(self.data_model.clone_for_worker(), seq, bucket,
                              prefix, max_items=self.listing_limit(),
                              cancel_event=cancel, start_after=start_after,
                              flat=flat)
        wk.confirm_binding = bool(
            bucket and bucket == self.__dict__.get("_unproven_bucket"))
        wk.moveToThread(th)
        th.started.connect(wk.run)
        wk.counted.connect(self._on_navigation_count)
        wk.finished.connect(self._on_navigation_finished)
        wk.finished.connect(th.quit)
        release_worker_on_finish(th, wk)
        th.finished.connect(th.deleteLater)

        self._nav_thread = th
        self._nav_worker = wk
        self._nav_cancel = cancel
        th.start()

    def navigate(self, restore_name: str = None,
                 select_up_entry: bool = False, show_loading: bool = False,
                 force: bool = False, use_cache: bool = False,
                 keep_cache: bool = False):
        """
        Asynchronous navigation (bucket list / bucket objects) to keep UI responsive.

        *use_cache* shows this session's listing of the place when there is
        one. Without it the place is fetched anew and -- unless *keep_cache*
        -- every other cached listing is dropped as well, which is what
        Refresh means. *keep_cache* is the refresh after a job: the job has
        already invalidated exactly what it touched.
        """

        if (not force) and self.transfers_active():
            self.statusBar().showMessage("Transfers active — navigation is disabled", 2000)
            return

        # BucketEnterWorker mutates the *shared* model (endpoint/region/client)
        # rather than a clone, so starting a navigation mid-entry would clone
        # half-updated connection state. Refresh shortcuts stay live even while
        # the list view is disabled, which is how this gets hit.
        #
        # force=True is the entry worker's own callbacks saying the model is
        # settled: success() is emitted before the thread stops running, so
        # without this exemption the guard would swallow the navigation that
        # actually shows the opened bucket.
        if (not force) and self.bucket_enter_active():
            self.statusBar().showMessage("Opening bucket — please wait…", 2000)
            return

        bucket = self.data_model.bucket or ""
        prefix = self.data_model.current_folder or ""
        # The flat view belongs to the prefix it was switched on for.
        flat = self._flat_view_for(bucket, prefix)

        cache = self.listing_cache()
        self._nav_cache_key = self._listing_cache_key(bucket, prefix, flat)
        # Refresh and existing mutation callers fetch anew by default. Only
        # location changes explicitly opt into reusing a session listing.
        if not use_cache:
            if keep_cache:
                cache.discard(self._nav_cache_key)
            else:
                self.invalidate_listing_cache()
        self._nav_cache_generation = getattr(
            self, "_listing_cache_generation", 0)

        self._reset_search_on_navigate()
        self._remember_current_selection()

        self._nav_seq += 1
        seq = self._nav_seq
        self._nav_pending_restore_name = restore_name
        self._nav_select_up_entry = bool(select_up_entry)
        self._nav_keep_scroll = None

        # Read before the listing is disabled (which moves focus away): only
        # a navigation that started with the focus on the listing, or outside
        # every other widget of this window, gives it back on landing.
        try:
            focused = QApplication.focusWidget()
            self._nav_return_focus = (
                focused is None or focused is self.listview
                or not self.isAncestorOf(focused))
        except Exception:
            self._nav_return_focus = True
        self.listview.setEnabled(False)
        # Until this listing lands, the rows on screen belong to where the
        # model WAS; listing_settled() refuses selection actions meanwhile.
        self._nav_in_flight = True
        if show_loading:
            self._show_loading("Loading", "Loading…")
        else:
            self.statusBar().showMessage("Loading…", 0)

        # don't try to interrupt a previous navigation worker: it may be
        # blocked inside an S3 call that quit() can't cancel. Instead each
        # worker uses its own model clone (private boto3 client), so an
        # orphaned worker cannot race us. Stale results are discarded by the
        # _nav_seq check in _on_navigation_finished.
        self._park_nav_thread()

        cached = None
        if use_cache and bucket:
            cached = cache.get(self._nav_cache_key)
        elif use_cache:
            # Home and Up-to-root: the list of buckets does not change by
            # browsing, so it is asked for once and again on Refresh.
            buckets = cache.get_buckets(self._bucket_list_cache_key())
            if buckets is not None:
                cached = {"mode": "bucket_list", "buckets": buckets,
                          "cached": True}
        if cached is not None:
            self._on_navigation_finished(seq, cached, "")
            return

        self._start_listing_worker(seq, bucket, prefix, flat=flat)

    def can_load_more(self) -> bool:
        """Whether the listing on screen stopped at the cap and can go on."""
        shown = getattr(self, "_listing_payload", None)
        return bool(shown and shown.get("truncated") and shown.get("marker"))

    def load_more_listing(self) -> bool:
        """
        Fetch the next batch of a capped listing and add it to the rows.

        Continues after the last key shown rather than starting over, so a
        prefix larger than the listing limit can be walked to its end a
        batch at a time instead of ending at a notice.
        """
        if not self.can_load_more():
            return False
        if self._refuse_navigation() or self._refuse_unsettled_listing():
            return False
        shown = self._listing_payload
        bucket, prefix = shown["bucket"], shown["prefix"]
        if (bucket, prefix) != (self.data_model.bucket or "",
                                self.data_model.current_folder or ""):
            return False
        flat = bool(shown.get("flat"))

        self._remember_current_selection()
        _, current_name, _t = self.get_row_primary_item(
            self.listview.currentIndex())
        self._nav_seq += 1
        seq = self._nav_seq
        self._nav_pending_restore_name = current_name
        self._nav_select_up_entry = False
        # The rows are redrawn with the new ones merged in; the view should
        # stay where the user was reading.
        self._nav_keep_scroll = self.listview.verticalScrollBar().value()
        self._nav_cache_key = self._listing_cache_key(bucket, prefix, flat)
        self._nav_cache_generation = getattr(
            self, "_listing_cache_generation", 0)
        try:
            focused = QApplication.focusWidget()
            self._nav_return_focus = (
                focused is None or focused is self.listview
                or not self.isAncestorOf(focused))
        except Exception:
            self._nav_return_focus = True
        self.listview.setEnabled(False)
        self._nav_in_flight = True
        self.statusBar().showMessage("Loading more…", 0)
        self._park_nav_thread()
        self._start_listing_worker(seq, bucket, prefix, flat=flat,
                                   start_after=shown["marker"])
        return True

    def _merge_more(self, payload):
        """
        A "Load more" batch joined to the rows already shown, as one payload.

        A folder the batch reports again (some backends repeat the one the
        marker sat on) is dropped rather than shown twice.
        """
        shown = getattr(self, "_listing_payload", None)
        if (not shown or shown["bucket"] != payload.get("bucket")
                or shown["prefix"] != (payload.get("prefix") or "")
                or bool(shown.get("flat")) != bool(payload.get("flat"))):
            return None
        seen = {(i.name, i.type_) for i in shown["items"]}
        fresh = [i for i in (payload.get("items") or ())
                 if (i.name, i.type_) not in seen]
        merged = dict(payload)
        merged["items"] = list(shown["items"]) + fresh
        merged.pop("append", None)
        return merged

    def flat_view_active(self) -> bool:
        return bool(getattr(self, "_flat_view", None))

    def _flat_view_for(self, bucket, prefix) -> bool:
        """Whether (bucket, prefix) is to be listed flat; leaving the prefix
        the flat view was switched on for switches it off."""
        where = getattr(self, "_flat_view", None)
        if where is None:
            return False
        if bucket and where == (bucket, prefix):
            return True
        self._flat_view = None
        self._sync_flat_action()
        return False

    def _sync_flat_action(self):
        action = getattr(self, "actFlatView", None)
        if action is not None and action.isChecked() != self.flat_view_active():
            action.blockSignals(True)
            action.setChecked(self.flat_view_active())
            action.blockSignals(False)

    def set_flat_view(self, enabled: bool):
        """
        Show every key under the current prefix as one list (no folders),
        or go back to one level at a time.

        The same listing limit applies, and "Load more" continues it. It
        holds for this prefix only: a flat view carried along to the bucket
        root would list the whole bucket for one click on [..].
        """
        enabled = bool(enabled)
        if enabled == self.flat_view_active():
            self._sync_flat_action()
            return
        if enabled and self.in_bucket_list_mode():
            self.statusBar().showMessage(
                "Open a bucket to use the flat view", 2000)
            self._sync_flat_action()
            return
        if self._refuse_navigation():
            self._sync_flat_action()
            return
        self._flat_view = ((self.data_model.bucket or "",
                            self.data_model.current_folder or "")
                           if enabled else None)
        self._sync_flat_action()
        self.navigate(use_cache=True)

    def refresh_after_job(self, entry):
        """
        Show what a finished job changed in the folder on screen.

        When the job's rows say exactly what happened to this listing, the
        rows are corrected in place and no request is made. When they
        cannot -- see core.listing_patch -- the folder is listed again, once
        for however many jobs end close together.
        """
        if getattr(entry, "status", "") == "done" and self._patch_after(entry):
            return
        self._schedule_job_refresh()

    def _patch_after(self, entry) -> bool:
        """True when nothing more needs fetching for *entry*."""
        bucket = self.data_model.bucket or ""
        prefix = self.data_model.current_folder or ""
        if not bucket:
            return False
        job_bucket = entry.source_bucket or entry.bucket
        if entry.profile not in (None, self.profile_name):
            # Queued under another profile: its bucket names are not ours.
            return False
        if getattr(entry, "if_none_match", False):
            # "Skip what is already there": which rows were written is
            # decided by the server, one precondition at a time.
            return False
        flat = getattr(self, "_flat_view", None) == (bucket, prefix)
        patch = plan_listing_patch(
            entry.method, getattr(entry, "full_job", None) or entry.job,
            job_bucket, bucket, prefix, flat=flat,
            cross_profile=(entry.dest_model is not None
                           or entry.method in CROSS_PROFILE_METHODS))
        if patch is None:
            return False
        if patch.empty:
            # The job touched nothing this folder shows.
            self._clear_stale_mark(entry)
            return True
        shown = getattr(self, "_listing_payload", None)
        if (not self.listing_settled() or not shown
                or (shown["bucket"], shown["prefix"]) != (bucket, prefix)
                or bool(shown.get("flat")) != flat):
            return False
        self._apply_listing_patch(patch, entry)
        return True

    def _clear_stale_mark(self, entry):
        marks = self.__dict__.setdefault("_listing_stale_marks", set())
        marks.discard(getattr(entry, "entry_id", None))

    def _apply_listing_patch(self, patch, entry=None):
        """Edit the rows on screen, and the data behind them, to match."""
        shown = self._listing_payload
        folder_type = FSObjectType.FOLDER
        doomed = set(patch.remove)
        under = tuple(patch.remove_under)

        def stays(item):
            if (item.name, item.type_ == folder_type) in doomed:
                return False
            return not (under and item.name.startswith(under))

        kept = [item for item in shown["items"] if stays(item)]
        have = {item.name for item in kept if item.type_ == folder_type}
        new_items = [Item(name, folder_type, "", 0)
                     for name in patch.add_folders if name not in have]
        removed = len(shown["items"]) - len(kept)
        shown["items"] = kept + new_items

        if removed + len(new_items) > PATCH_ROW_LIMIT:
            self._redraw_listing()
        else:
            if removed:
                for row in range(self.model.rowCount() - 1, -1, -1):
                    cell = self.model.item(row, 0)
                    if cell is None or cell.text() == UP_ENTRY_LABEL:
                        continue
                    name = cell.text()
                    is_folder = getattr(cell, "t", None) == folder_type
                    if ((name, is_folder) in doomed
                            or (under and not is_folder
                                and name.startswith(under))):
                        self.model.removeRow(row)
            for item in new_items:
                self._insert_row_sorted(self._item_row(item))

        self._clear_stale_mark(entry)
        if not self.__dict__.get("_listing_stale_marks"):
            # Nothing else has touched this folder since it was listed, so
            # the corrected rows are as good as a fresh listing: the next
            # visit can have them without a request either.
            self.listing_cache().put(
                self._listing_cache_key(shown["bucket"], shown["prefix"],
                                        bool(shown.get("flat"))),
                dict(shown))
        self._show_listing_status(shown, cached=False)
        self.enable_action_buttons()
        if self.thumbnail_view_active():
            self.request_thumbnails()

    def _insert_row_sorted(self, row):
        """
        Add one row where the current sort puts it.

        While the proxy passes the source order through (the listing was
        filled presorted) the row has to go to its place in the source; a
        proxy that is sorting for itself places it wherever it is appended.
        """
        presorted = self.proxy.presorted()
        if presorted is None:
            self.model.appendRow(row)
            return
        column, order = presorted
        key = row[column].data(SORT_KEY_ROLE)
        low, high = 0, self.model.rowCount()
        while low < high:
            middle = (low + high) // 2
            other = self.model.item(middle, column).data(SORT_KEY_ROLE)
            if other is not None and self.proxy.key_before(other, key, order):
                low = middle + 1
            else:
                high = middle
        self.model.insertRow(low, row)

    def _redraw_listing(self):
        """Rebuild the rows from the data behind them, keeping the place."""
        shown = self._listing_payload
        _, current_name, _t = self.get_row_primary_item(
            self.listview.currentIndex())
        scroll = self.listview.verticalScrollBar().value()
        marks = set(self.__dict__.get("_listing_stale_marks") or ())
        keep = {key: shown[key] for key in ("truncated", "marker", "flat")}
        self.modelToListView(shown["items"])
        self._listing_payload.update(keep)
        # Redrawing is not listing: what was stale still is.
        self._listing_stale_marks = marks
        if current_name:
            self._select_by_name(current_name)
        self.listview.verticalScrollBar().setValue(scroll)

    def _schedule_job_refresh(self):
        """One relist for all the jobs that end within the delay."""
        timer = self.__dict__.get("_job_refresh_timer")
        if timer is None:
            timer = QTimer(self)
            timer.setSingleShot(True)
            timer.timeout.connect(self._run_job_refresh)
            self._job_refresh_timer = timer
        if not timer.isActive():
            timer.start(self.JOB_REFRESH_DELAY_MS)

    def _run_job_refresh(self):
        if self._closing:
            return
        if self.bucket_enter_active():
            # The entry's own landing lists the bucket afresh; a forced
            # navigation now would clone a model that is mid-change.
            return
        self.navigate(force=True, keep_cache=True)

    def _current_location(self) -> dict:
        return self._new_tab_entry(self.data_model.bucket or "",
                                   self.data_model.current_folder or "")

    @staticmethod
    def _entry_location(entry) -> tuple:
        return (entry.get("bucket", ""), entry.get("prefix", ""))

    def open_location(self, bucket, prefix):
        """Go to a bucket/prefix, entering the bucket first when it differs."""
        if self._refuse_navigation():
            return
        if not bucket:
            self._return_to_bucket_list_mode()
            self.navigate(use_cache=True)
            return
        if bucket == (self.data_model.bucket or ""):
            self._go_to_prefix(prefix or "", select_up_entry=True)
            return
        self.enter_bucket_async(bucket, target_prefix=prefix or "")

    def _set_listing_truncated(self, truncated: bool, shown: int,
                               can_resume: bool = False):
        if not truncated:
            self.listing_notice.hide()
            return
        if can_resume:
            if not getattr(self, "_listing_notice_wired", False):
                # Wired on first use: the label is built with the window,
                # the link only exists once a listing has been capped.
                self.listing_notice.setTextFormat(Qt.TextFormat.RichText)
                self.listing_notice.setTextInteractionFlags(
                    Qt.TextInteractionFlag.LinksAccessibleByMouse
                    | Qt.TextInteractionFlag.LinksAccessibleByKeyboard)
                self.listing_notice.linkActivated.connect(
                    lambda _href: self.load_more_listing())
                self._listing_notice_wired = True
            self.listing_notice.setText(
                f"Showing the first {shown:,} entries of a larger prefix — "
                '<a href="more">Load more</a>, or use Search '
                "(Ctrl+Shift+F) to find what you need.")
        else:
            self.listing_notice.setText(
                f"Showing the first {shown:,} entries of a larger prefix — "
                "raise the listing limit in Transfer settings, or use Search "
                "(Ctrl+Shift+F) to find what you need.")
        self.listing_notice.show()
        self.log(f"listing capped at {shown} entries")

    def _show_listing_status(self, payload, cached=False):
        items = payload.get("items") or []
        show_folder = payload.get("prefix") or "/"
        self.statusBar().showMessage(
            f"[{self.profile_name}][{payload.get('bucket')}] {show_folder}"
            + (" (flat)" if payload.get("flat") else "")
            + f" — {_listing_summary(items)}"
            + (" (cached — Refresh to update)" if cached else ""), 0)

    def listing_limit(self) -> int:
        """How many entries one listing may fetch; 0 means no cap."""
        raw = self.store.get("listing_limit", DEFAULT_LISTING_LIMIT)
        try:
            return max(0, int(raw))
        except (TypeError, ValueError):
            return DEFAULT_LISTING_LIMIT

    @pyqtSlot(int, int)
    def _on_navigation_count(self, seq: int, count: int):
        """Running count while a large prefix is still being listed."""
        if seq != self._nav_seq:
            return
        self.statusBar().showMessage(f"Loading… {count:,} entries", 0)

    @pyqtSlot(int, object, str)
    def _on_navigation_finished(self, seq: int, payload: object, err_str: str):
        if self._closing:
            return
        if seq != self._nav_seq:
            return

        self._nav_in_flight = False
        self._hide_loading()
        self.listview.setEnabled(True)

        # No activateWindow()/raise_() here: a background refresh (a job
        # finishing, a watch pass) popped the window over other apps. Focus
        # returns to the listing only when nothing else in this window holds
        # it -- taking it from the second pane made F5/F6 act on the main
        # pane's selection instead of the one the user had just made.
        try:
            if getattr(self, "_nav_return_focus", True):
                self.listview.setFocus(Qt.FocusReason.OtherFocusReason)
        except Exception:
            pass

        unproven = self.__dict__.get("_unproven_bucket", "")
        if not (isinstance(payload, dict) and payload.get("cached")):
            # Rows out of the cache prove nothing about the binding.
            self._unproven_bucket = ""
        if (err_str and unproven and unproven == self.data_model.bucket
                and not self.transfers_active()):
            # The remembered binding no longer works: probe for one that does.
            self.log(f"Reopening '{unproven}': {err_str}")
            self.data_model.binding_cache.pop(unproven, None)
            self.enter_bucket_async(
                unproven, target_prefix=self.data_model.current_folder or None,
                probe=True)
            return

        if err_str:
            # REGRESSION (critical): this used to return with the model on
            # the prefix that failed and the previous rows re-enabled, so
            # Delete on a visible root "report.csv" removed
            # "private/report.csv" and a double-click descended from the
            # wrong place. The model goes back to what is on screen.
            stayed = self._recover_from_failed_listing()
            self._abandon_history_step()
            if stayed:
                self._revert_tab_to_view()
            self.statusBar().showMessage(f"Navigation error: {err_str}", 8000)
            self.log(f"Navigation error: {err_str}")
            return

        # Adopt any region/endpoint promotion the worker discovered on its
        # private client clone, so the next operation on the shared model
        # starts from the same adapted state.
        if isinstance(payload, dict):
            promoted = payload.get("promoted")
            if promoted:
                changed = (
                    self.data_model.endpoint_url != promoted.get("endpoint_url")
                    or self.data_model.region_name != promoted.get("region_name")
                    or self.data_model.use_path != promoted.get("use_path")
                )
                if changed:
                    self.data_model.endpoint_url = promoted.get("endpoint_url")
                    self.data_model.region_name = promoted.get("region_name")
                    self.data_model.use_path = promoted.get("use_path")
                    self.data_model._client = None

        mode = payload.get("mode") if isinstance(payload, dict) else None

        if mode == "bucket_list":
            buckets = payload.get("buckets") or []
            if not payload.get("cached"):
                self.listing_cache().put_buckets(
                    self._bucket_list_cache_key(), buckets)
            self.modelToListView_bucket_mode(buckets)
            self.listview.setSortingEnabled(True)
            self.listview.sortByColumn(0, Qt.SortOrder.AscendingOrder)
            self._set_listing_truncated(False, 0)
            self.statusBar().showMessage(
                "[%s][all buckets] — %d bucket(s)"
                % (self.profile_name, len(buckets))
                + (" (cached — Refresh to update)"
                   if payload.get("cached") else ""), 0)
            self._remember_current_tab()
            self.update_s3_path_label()

            if self._nav_pending_restore_name and self._select_by_name(self._nav_pending_restore_name):
                self.enable_action_buttons()
                return

            if getattr(self, "_disable_restore_last_bucket_once", False):
                self._disable_restore_last_bucket_once = False
                self.select_first()
                self.enable_action_buttons()
                return

            if self._last_selected_bucket and self._select_by_name(self._last_selected_bucket):
                self.enable_action_buttons()
                return

            self.select_first()
            self.enable_action_buttons()
            return

        stale_marks = set()
        if mode == "bucket_items" and payload.get("append"):
            # A "Load more" batch: from here on it is the listing it
            # completes, cached and drawn as one.
            # The rows already shown stay as stale as they were.
            stale_marks = set(self.__dict__.get("_listing_stale_marks") or ())
            payload = self._merge_more(payload)
            if payload is None:
                self.enable_action_buttons()
                return

        if mode == "bucket_items":
            items = payload.get("items") or []
            if (not payload.get("cached") and not stale_marks
                    and getattr(self, "_nav_cache_generation", 0)
                    == getattr(self, "_listing_cache_generation", 0)):
                cache = getattr(self, "_listing_cache", None)
                key = getattr(self, "_nav_cache_key", None)
                if cache is not None and key is not None:
                    cache.put(key, payload)
            # The rows are the listing of the payload's prefix, whatever the
            # model was nudged to since; key resolution follows the rows.
            if payload.get("bucket") == (self.data_model.bucket or ""):
                self.data_model.current_folder = payload.get("prefix") or ""
            hdr = self.listview.header()
            sort_col = hdr.sortIndicatorSection()
            sort_order = hdr.sortIndicatorOrder()

            self.modelToListView(items)
            if stale_marks:
                self._listing_stale_marks = stale_marks

            self.listview.setSortingEnabled(True)
            self.listview.sortByColumn(sort_col, sort_order)

            shown = getattr(self, "_listing_payload", None)
            if shown is not None:
                shown.update(truncated=bool(payload.get("truncated")),
                             marker=payload.get("marker") or "",
                             flat=bool(payload.get("flat")))

            if not self.data_model.bucket:
                self.statusBar().showMessage(f"[{self.profile_name}][all buckets]", 0)
            else:
                self._show_listing_status(
                    dict(payload, bucket=self.data_model.bucket,
                         prefix=self.data_model.current_folder or ""),
                    cached=bool(payload.get("cached")))

            self._set_listing_truncated(
                bool(payload.get("truncated")), len(items),
                can_resume=self.can_load_more())
            self._remember_current_tab()

            self.update_s3_path_label()

            keep_scroll = getattr(self, "_nav_keep_scroll", None)
            if keep_scroll is not None:
                # "Load more": same place, more rows beneath it.
                self._nav_keep_scroll = None
                if self._nav_pending_restore_name:
                    self._select_by_name(self._nav_pending_restore_name)
                self.listview.verticalScrollBar().setValue(keep_scroll)
                self.enable_action_buttons()
                return

            if self._nav_pending_restore_name and self._select_by_name(self._nav_pending_restore_name):
                self.enable_action_buttons()
                return

            if self._nav_select_up_entry and self.select_up_entry():
                self.enable_action_buttons()
                return

            key = (self.data_model.bucket or "", self.data_model.current_folder or "")
            last = self._last_selected_in_prefix.get(key)
            if last and self._select_by_name(last):
                self.enable_action_buttons()
                return

            self.select_first()
            self.enable_action_buttons()
            return

    def goUp(self):

        if not self.data_model.bucket:
            return

        if self._refuse_navigation():
            return

        self._clear_selection()

        was_sorting = self.listview.isSortingEnabled()
        self.listview.setSortingEnabled(False)
        self.listview.setUpdatesEnabled(False)
        try:
            if not self.data_model.current_folder:
                self._return_to_bucket_list_mode()
                self.navigate(use_cache=True)

                ix = self.listview.currentIndex()
                if not ix.isValid() and self.proxy.rowCount() > 0:
                    ix = self.proxy.index(0, 0)

                QTimer.singleShot(0, lambda ix=QModelIndex(ix): self._normalize_selection_to_index(ix))
                return

            p = self.data_model.current_folder
            leaving = p.rstrip("/").split("/")[-1] if p else ""
            new_path_list = p.split("/")[:-2]
            new_path = "/".join(new_path_list)
            if new_path:
                new_path = new_path + "/"

            self.change_current_folder(new_path)
            self.navigate(restore_name=leaving, use_cache=True)

            ix = self.listview.currentIndex()
            if not ix.isValid() and self.proxy.rowCount() > 0:
                ix = self.proxy.index(0, 0)

            QTimer.singleShot(0, lambda ix=QModelIndex(ix): self._normalize_selection_to_index(ix))

        finally:
            self.listview.setUpdatesEnabled(True)
            self.listview.setSortingEnabled(was_sorting)

    def goHome(self):
        if self._refuse_navigation():
            return
        self._return_to_bucket_list_mode()
        self.navigate(use_cache=True)

    def current_s3_path(self) -> str:
        if not self.data_model.bucket:
            return "s3://"
        prefix = self.data_model.current_folder or ""
        return f"s3://{self.data_model.bucket}/{prefix}"

    def update_s3_path_label(self):
        self.breadcrumb.set_location(
            self.data_model.bucket or "",
            self.data_model.current_folder or "",
            self.in_bucket_list_mode(),
        )
        self.breadcrumb.setToolTip(self.current_s3_path())

    def _breadcrumb_go(self, prefix: str):
        if self.in_bucket_list_mode():
            return
        self._go_to_prefix(prefix or "", select_up_entry=(not prefix))

    def _last_location_key(self) -> str:
        return self.store.profile_key("last_location")

    def _save_last_location(self):
        """Remember where this profile was browsing, per profile."""
        with self.store.group():
            self.settings.setValue(
                self._last_location_key(),
                serialize_location(self.data_model.bucket,
                                   self.data_model.current_folder))

    def restore_last_location(self, location=None) -> str:
        """
        Reopen the stored location, if there is one. *location*, a
        ``(bucket, prefix)`` with a bucket, is opened instead of it.

        Returns the bucket it is opening, or "" when it stays on the bucket
        list. Entering a bucket makes S3 calls, so this goes through the same
        async path as a double-click — and a bucket that has since been
        deleted simply leaves the bucket list showing.
        """
        with self.store.group():
            stored = self.settings.value(self._last_location_key(), "") or ""
        bucket, prefix = parse_location(stored)
        if location and location[0]:
            bucket, prefix = location[0], location[1] or ""
        if not bucket:
            return ""
        self.log(f"reopening {serialize_location(bucket, prefix)}")
        # The tab restore waits for this landing rather than settling on the
        # bucket list that usually arrives first (see _restore_tab_for).
        self._tab_restore_target = (bucket, prefix)
        self.enter_bucket_async(bucket, target_prefix=prefix)
        return bucket

    def goto_location(self):
        """Jump to a pasted s3://bucket/prefix (or a prefix in this bucket)."""
        current = self.current_s3_path()
        text, ok = QInputDialog.getText(
            self, "Go to location",
            "s3://bucket/prefix  (or just a prefix in the current bucket):",
            text=current,
        )
        if not ok:
            return
        bucket, prefix = self._parse_s3_location(text, self.data_model.bucket)
        if not bucket:
            self.statusBar().showMessage("Nothing to go to", 2000)
            return
        if bucket == self.data_model.bucket:
            self._go_to_prefix(prefix, select_up_entry=True)
            return
        self.enter_bucket_async(bucket, target_prefix=prefix)

    def goto_key(self, key: str):
        """Navigate to the folder containing 'key' and select it."""
        if self.in_bucket_list_mode() or not key:
            return
        k = key.rstrip("/")
        if "/" in k:
            parent, name = k.rsplit("/", 1)
            parent += "/"
        else:
            parent, name = "", k
        self._go_to_prefix(parent, restore_name=name)
