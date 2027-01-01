"""Size over time, as one line."""

import time

from PyQt6.QtCore import QPointF, QRectF, Qt
from PyQt6.QtGui import QColor, QFontMetricsF, QPainter, QPainterPath, QPen
from PyQt6.QtWidgets import QWidget
from core.naming import _human_bytes
from core.usage_history import DAY, size_ticks

LIGHT = {"surface": "#ffffff", "line": "#257de0", "ink": "#191919",
         "muted": "#666666", "grid": "#e7e7e7", "axis": "#c2c2c2"}
DARK = {"surface": "#191919", "line": "#338ced", "ink": "#efefef",
        "muted": "#9c9c9c", "grid": "#303030", "axis": "#474747"}


class UsageChart(QWidget):
    """
    ``[(time, bytes or None), ...]``; None leaves a gap in the line.

    The size axis starts at zero: cut off, a one-percent change would look
    like a doubling. Time is to scale, as counts are rarely evenly spaced.
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self._points = []
        self._hover = -1
        self.setMinimumHeight(190)
        self.setMouseTracking(True)

    def set_points(self, points, description=""):
        self._points = list(points)
        self._hover = -1
        self.setAccessibleName(description)
        self.update()

    def _known(self) -> list:
        return [index for index, (_at, size) in enumerate(self._points)
                if size is not None]

    def _ticks(self):
        return size_ticks(max((self._points[i][1] for i in self._known()),
                              default=0))

    def _plot(self) -> QRectF:
        metrics = QFontMetricsF(self.font())
        left = max(metrics.horizontalAdvance(label)
                   for _value, label in self._ticks()) + 14
        return QRectF(left, metrics.height() + 8, self.width() - left - 16,
                      self.height() - 2 * metrics.height() - 20)

    def _places(self) -> dict:
        """Where each known point is drawn, by its index."""
        plot, top = self._plot(), self._ticks()[-1][0]
        first, last = self._points[0][0], self._points[-1][0]
        return {
            index: QPointF(
                plot.left() + plot.width() * (
                    (at - first) / (last - first) if last > first else 0.5),
                plot.bottom() - size / top * plot.height())
            for index, (at, size) in enumerate(self._points)
            if size is not None}

    def _runs(self) -> list:
        """The stretches of points with nothing unknown between them."""
        runs = [[]]
        for index, (_at, size) in enumerate(self._points):
            if size is None:
                runs.append([])
            else:
                runs[-1].append(index)
        return [run for run in runs if run]

    def _dates(self, metrics, plot) -> list:
        """``[(x, text), ...]`` along the bottom, as many as fit."""
        first, last = self._points[0][0], self._points[-1][0]
        pattern = "%Y-%m-%d" if last - first >= 2 * DAY else "%m-%d %H:%M"
        if last <= first:
            return [(plot.center().x(), time.strftime(
                "%Y-%m-%d %H:%M", time.localtime(first)))]
        room = metrics.horizontalAdvance("2026-00-00") * 1.6
        steps = max(1, min(5, int(plot.width() / room)))
        out = []
        for step in range(steps + 1):
            text = time.strftime(pattern, time.localtime(
                first + (last - first) * step / steps))
            if not out or out[-1][1] != text:
                out.append((plot.left() + plot.width() * step / steps, text))
        return out

    def paintEvent(self, _event):
        dark = self.palette().base().color().lightness() < 128
        colours = {name: QColor(value)
                   for name, value in (DARK if dark else LIGHT).items()}
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.fillRect(self.rect(), colours["surface"])
        known = self._known()
        if not known:
            painter.setPen(colours["muted"])
            painter.drawText(self.rect(), Qt.AlignmentFlag.AlignCenter,
                             "Nothing to show yet")
            return
        metrics, plot = QFontMetricsF(self.font()), self._plot()
        spots = self._places()
        ticks = self._ticks()
        for value, label in ticks:
            y = round(plot.bottom() - value / ticks[-1][0] * plot.height()) + .5
            painter.setPen(QPen(colours["grid" if value else "axis"], 1))
            painter.drawLine(QPointF(plot.left(), y), QPointF(plot.right(), y))
            painter.setPen(colours["muted"])
            painter.drawText(QRectF(0, y - metrics.height() / 2,
                                    plot.left() - 8, metrics.height()),
                             Qt.AlignmentFlag.AlignRight, label)
        for x, text in self._dates(metrics, plot):
            width = metrics.horizontalAdvance(text) + 2
            painter.drawText(
                QRectF(min(max(0, x - width / 2), self.width() - width),
                       plot.bottom() + 6, width, metrics.height()),
                Qt.AlignmentFlag.AlignHCenter, text)

        line = QPen(colours["line"], 2)
        line.setJoinStyle(Qt.PenJoinStyle.RoundJoin)
        line.setCapStyle(Qt.PenCapStyle.RoundCap)
        wash = QColor(colours["line"])
        wash.setAlphaF(0.1)
        for run in self._runs():
            places = [spots[index] for index in run]
            path = QPainterPath(places[0])
            for place in places[1:]:
                path.lineTo(place)
            area = QPainterPath(path)
            area.lineTo(places[-1].x(), plot.bottom())
            area.lineTo(places[0].x(), plot.bottom())
            painter.fillPath(area, wash)
            painter.setPen(line)
            painter.setBrush(Qt.BrushStyle.NoBrush)
            painter.drawPath(path)
            if len(run) == 1:
                self._dot(painter, places[0], colours)

        shown = self._hover if self._hover >= 0 else known[-1]
        place = spots[shown]
        at, size = self._points[shown]
        text = _human_bytes(size)
        if self._hover >= 0:
            painter.setPen(QPen(colours["axis"], 1))
            painter.drawLine(QPointF(place.x(), plot.top()),
                             QPointF(place.x(), plot.bottom()))
            text += time.strftime("  ·  %Y-%m-%d %H:%M", time.localtime(at))
        self._dot(painter, place, colours)
        # Over the plot rather than over the dot, where no line can cross it.
        width = metrics.horizontalAdvance(text) + 2
        painter.setPen(colours["ink"])
        painter.drawText(
            QRectF(min(max(0, place.x() - width / 2), self.width() - width),
                   2, width, metrics.height()),
            Qt.AlignmentFlag.AlignHCenter, text)

    @staticmethod
    def _dot(painter, place, colours):
        painter.setPen(QPen(colours["surface"], 2))
        painter.setBrush(colours["line"])
        painter.drawEllipse(place, 5, 5)

    def mouseMoveEvent(self, event):
        x = event.position().x()
        spots = self._places() if self._points else {}
        nearest = min(spots, default=-1,
                      key=lambda index: abs(spots[index].x() - x))
        if nearest != self._hover:
            self._hover = nearest
            self.update()

    def leaveEvent(self, event):
        self._hover = -1
        self.update()
        super().leaveEvent(event)
