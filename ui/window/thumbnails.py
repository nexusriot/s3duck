"""The thumbnail grid: switching to it, and filling its tiles."""

from PyQt6.QtCore import QTimer
from PyQt6.QtGui import QIcon, QPixmap
from core.entries import FSObjectType
from ui.widgets.thumbnails import (
    THUMBS_PER_LISTING, ThumbnailCache, ThumbnailDiskCache, ThumbnailGrid,
    ThumbnailLoader, wants_thumbnail,
)

# How long the view must hold still before its tiles are asked for. Dragging
# the scrollbar through a long folder passes thousands of tiles nobody looks
# at; only the ones it comes to rest on are worth a request.
THUMB_SCROLL_SETTLE_MS = 120


class ThumbnailMixin:
    """The thumbnail grid: switching to it, and filling its tiles."""

    def _attach_thumbnail_grid(self, layout):
        """Create the grid on the listing's model and selection."""
        self.thumb_grid = ThumbnailGrid(self)
        self.thumb_grid.setModel(self.proxy)
        self.thumb_grid.setSelectionModel(self.listview.selectionModel())
        self.thumb_grid.doubleClicked.connect(self.list_doubleClicked)
        self.thumb_grid.installEventFilter(self)
        self.thumb_grid.hide()
        layout.addWidget(self.thumb_grid)
        self._thumb_cache = ThumbnailCache()
        self._thumb_loader = ThumbnailLoader(
            self, disk_cache=ThumbnailDiskCache())
        self._thumb_loader.loaded.connect(self._on_thumbnail_loaded)
        self._thumb_targets = {}
        # Keys settled for this listing (painted, or failed once): scrolling
        # back over them asks for nothing.
        self._thumb_settled = set()
        self._thumb_clone = None
        self._thumb_scroll_timer = QTimer(self)
        self._thumb_scroll_timer.setSingleShot(True)
        self._thumb_scroll_timer.setInterval(THUMB_SCROLL_SETTLE_MS)
        self._thumb_scroll_timer.timeout.connect(
            self.request_visible_thumbnails)
        self.thumb_grid.view_moved.connect(self._thumbnail_view_moved)
        # A re-sort puts other tiles on screen without any scrolling.
        self.proxy.layoutChanged.connect(self._thumbnail_view_moved)

    def thumbnail_view_active(self) -> bool:
        grid = getattr(self, "thumb_grid", None)
        return grid is not None and not grid.isHidden()

    def set_thumbnail_view(self, on):
        """Show the listing as a grid of thumbnails, or as the list again."""
        on = bool(on)
        self.thumb_grid.setVisible(on)
        self.listview.setVisible(not on)
        (self.thumb_grid if on else self.listview).setFocus()
        self.store.set("thumbnail_view", "true" if on else "false")
        action = getattr(self, "actThumbnails", None)
        if action is not None and action.isChecked() != on:
            action.blockSignals(True)
            action.setChecked(on)
            action.blockSignals(False)
        if on:
            self.request_thumbnails()
        else:
            self._thumb_loader.new_generation()

    def request_thumbnails(self):
        """
        Start over for the current listing, and queue the tiles on screen.

        Only those: this used to queue every image row up to 300, visible or
        not, each a whole GET of up to 8 MiB. The rest are asked for as they
        scroll into view (request_visible_thumbnails).
        """
        self._thumb_loader.new_generation()
        self._thumb_targets = {}
        self._thumb_settled = set()
        self._thumb_clone = None
        self._thumb_scroll_timer.stop()
        return self.request_visible_thumbnails()

    def _thumbnail_view_moved(self):
        if self.thumbnail_view_active():
            self._thumb_scroll_timer.start()

    def _thumbnail_endpoint(self) -> str:
        """The endpoint half of a disk-cache key: the profile's, which stays
        the same when a bucket's region moves the client elsewhere."""
        model = self.data_model
        return str(getattr(model, "profile_endpoint_url", "")
                   or getattr(model, "endpoint_url", "") or "")

    def request_visible_thumbnails(self):
        """
        Queue a thumbnail for each image row now on screen, and take back
        the queued ones that scrolled away before a fetch started.
        """
        loader = self._thumb_loader
        if not self.thumbnail_view_active() or self.in_bucket_list_mode():
            return 0
        if not self.listing_settled():
            # The rows are the folder being left, named under the one being
            # entered; the landing listing asks again.
            return 0
        bucket = self.data_model.bucket
        folder = self.data_model.current_folder or ""
        endpoint = self._thumbnail_endpoint()
        # What the user encrypts with a key of their own is not left readable
        # in a cache folder.
        private = bool(getattr(self.data_model, "sse_c_key", b""))
        visible = set()
        queued = 0
        for view_row in self.thumb_grid.visible_rows():
            row = self.proxy.mapToSource(self.proxy.index(view_row, 0)).row()
            item = self.model.item(row, 0)
            if item is None or getattr(item, "t", None) != FSObjectType.FILE:
                continue
            name = item.text()
            key = folder + name
            visible.add(key)
            if key in self._thumb_settled or key in self._thumb_targets:
                continue
            size = int(getattr(item, "size", 0) or 0)
            etag_item = self.model.item(row, 4)
            etag = etag_item.text() if etag_item is not None else ""
            ident = (bucket, key, etag)
            cached = self._thumb_cache.get(ident)
            if cached is not None:
                item.setIcon(QIcon(QPixmap.fromImage(cached)))
                self._thumb_settled.add(key)
                continue
            if not wants_thumbnail(name, size):
                self._thumb_settled.add(key)
                continue
            if queued >= THUMBS_PER_LISTING:
                continue
            if self._thumb_clone is None:
                self._thumb_clone = self.data_model.clone_for_worker()
            self._thumb_targets[key] = ident
            loader.request(self._thumb_clone, key,
                           None if private else (endpoint, bucket, key, etag))
            queued += 1
        # After queueing, so a tile that is visible again is not dropped and
        # re-queued behind the others.
        for key in loader.retain(visible):
            self._thumb_targets.pop(key, None)
        return queued

    def _on_thumbnail_loaded(self, generation, key, image):
        if generation != self._thumb_loader.generation:
            return
        ident = self._thumb_targets.pop(key, None)
        if ident is None:
            return
        # Failed ones too: a picture that would not decode is not fetched
        # again each time it scrolls past.
        self._thumb_settled.add(key)
        if image is None:
            return
        self._thumb_cache.put(ident, image)
        name = key[len(self.data_model.current_folder or ""):]
        for row in range(self.model.rowCount()):
            item = self.model.item(row, 0)
            if item is not None and item.text() == name:
                item.setIcon(QIcon(QPixmap.fromImage(image)))
                break

    def shutdown_thumbnails(self):
        timer = getattr(self, "_thumb_scroll_timer", None)
        if timer is not None:
            timer.stop()
        loader = getattr(self, "_thumb_loader", None)
        if loader is not None:
            loader.new_generation()
            loader.shutdown()
