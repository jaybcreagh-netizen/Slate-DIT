# ui_components.py
import os
import platform
import sys
import subprocess

import psutil
from PySide6.QtCore import Qt, Signal, QSize, QPropertyAnimation, QEasingCurve, Property, QEvent, QParallelAnimationGroup, QPoint
from PySide6.QtGui import QMouseEvent, QAction, QPainter, QColor, QBrush
from PySide6.QtWidgets import (
    QWidget, QVBoxLayout, QHBoxLayout, QPushButton, QLabel, QFrame,
    QListWidget, QListWidgetItem, QFileDialog, QDialog, QLineEdit,
    QMenu, QMessageBox, QTextEdit, QFormLayout, QGroupBox,
    QTabWidget, QSpinBox, QGraphicsOpacityEffect, QSizePolicy,
    QInputDialog
)

from app_log import log
from utils import get_icon, get_icon_for_path, format_bytes, resolve_path_template, job_status_style
import preset_manager

DESTINATION_ROLES = ("Primary", "Secondary", "Tertiary")

class ToggleSwitch(QWidget):
    toggled = Signal(bool)
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedSize(44, 24)
        self.setCursor(Qt.PointingHandCursor)
        self.setToolTip("Toggle")
        self._checked = False
        
        # --- START REFACTOR: Remove hardcoded styles ---
        # These properties will now be set by the style.qss file via qproperty.
        # We initialize them to basic colors as fallbacks.
        self._inactive_color = QColor(Qt.darkGray)
        self._active_color = QColor(Qt.blue)
        self._disabled_color = QColor(Qt.gray)
        self._knob_color = QColor(Qt.white)
        self._disabled_knob_color = QColor(Qt.lightGray)
        self._track_indent_color = QColor(Qt.black) 
        # --- END REFACTOR ---

        self._knob_position = 3.0
        self._background_color = self._inactive_color
        self.pos_animation = QPropertyAnimation(self, b"knob_position")
        self.pos_animation.setDuration(350)
        self.pos_animation.setEasingCurve(QEasingCurve.OutBack)
        self.color_animation = QPropertyAnimation(self, b"background_color_prop")
        self.color_animation.setDuration(250)
        self.color_animation.setEasingCurve(QEasingCurve.InOutQuad)
        self.animation_group = QParallelAnimationGroup(self)
        self.animation_group.addAnimation(self.pos_animation)
        self.animation_group.addAnimation(self.color_animation)
        self.toggled.connect(self.setChecked)
        self._update_visuals(animated=False)
        
    # These @Property decorators are what allow QSS to access the attributes
    @Property(QColor)
    def inactive_color(self): return self._inactive_color
    @inactive_color.setter
    def inactive_color(self, value): self._inactive_color = value
    @Property(QColor)
    def active_color(self): return self._active_color
    @active_color.setter
    def active_color(self, value): self._active_color = value
    @Property(QColor)
    def disabled_color(self): return self._disabled_color
    @disabled_color.setter
    def disabled_color(self, value): self._disabled_color = value
    @Property(QColor)
    def knob_color(self): return self._knob_color
    @knob_color.setter
    def knob_color(self, value): self._knob_color = value
    @Property(QColor)
    def disabled_knob_color(self): return self._disabled_knob_color
    @disabled_knob_color.setter
    def disabled_knob_color(self, value): self._disabled_knob_color = value
    @Property(QColor)
    def track_indent_color(self): return self._track_indent_color
    @track_indent_color.setter
    def track_indent_color(self, value): self._track_indent_color = value
        
    @Property(float)
    def knob_position(self): return self._knob_position
    @knob_position.setter
    def knob_position(self, value):
        self._knob_position = value
        self.update()
    @Property(QColor)
    def background_color_prop(self): return self._background_color
    @background_color_prop.setter
    def background_color_prop(self, color):
        self._background_color = color
        self.update()
    def isChecked(self): return self._checked
    def setChecked(self, checked):
        if self._checked == checked:
            return
        self._checked = checked
        self._update_visuals()
        self.toggled.emit(self._checked)
    def _update_visuals(self, animated=True):
        pos_target = 21.0 if self._checked else 3.0
        color_target = self._active_color if self._checked else self._inactive_color
        if animated:
            self.animation_group.stop()
            self.pos_animation.setEndValue(pos_target)
            self.color_animation.setEndValue(color_target)
            self.animation_group.start()
        else:
            self.knob_position = pos_target
            self.background_color_prop = color_target
    def mousePressEvent(self, e: QMouseEvent):
        e.accept()
        self.setChecked(not self.isChecked())
    def paintEvent(self, event):
        painter = QPainter(self)
        painter.setRenderHint(QPainter.Antialiasing)
        bg_color = self._background_color
        knob_color = self._knob_color
        if not self.isEnabled():
            bg_color = self._disabled_color
            knob_color = self._disabled_knob_color
        painter.setPen(Qt.NoPen)
        if not self.isChecked():
            painter.setBrush(QBrush(self._track_indent_color))
            painter.drawRoundedRect(0, 0, self.width(), self.height(), 12, 12)
        painter.setBrush(QBrush(bg_color))
        painter.drawRoundedRect(0, 0, self.width(), self.height(), 12, 12)
        painter.setBrush(QBrush(knob_color))
        painter.drawEllipse(int(self.knob_position), 3, 18, 18)

# ... (Rest of the file is unchanged)
class ModernDropdown(QPushButton):
    currentIndexChanged = Signal(int)
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setText("Select an option")
        self.setCursor(Qt.PointingHandCursor)
        self.setObjectName("ModernDropdown")
        self._items = []
        self._current_index = -1
        self.menu = QMenu(self)
        self.menu.setObjectName("ModernDropdownMenu")
        self.menu.triggered.connect(self._on_item_selected)
        self.clicked.connect(self.show_menu)
    def addItems(self, items):
        self._items = list(items)
        self.menu.clear()
        for item_text in self._items:
            self.menu.addAction(item_text)
        if self._items:
            self.setCurrentIndex(0)
    def show_menu(self):
        point = self.mapToGlobal(QPoint(0, self.height()))
        self.menu.exec(point)
    def _on_item_selected(self, action):
        try:
            index = self._items.index(action.text())
            self.setCurrentIndex(index)
        except ValueError:
            pass
    def setCurrentIndex(self, index):
        if 0 <= index < len(self._items) and self._current_index != index:
            self._current_index = index
            self.setText(self._items[index])
            self.currentIndexChanged.emit(index)
    def currentIndex(self):
        return self._current_index
    def currentText(self):
        if 0 <= self._current_index < len(self._items):
            return self._items[self._current_index]
        return ""

class JobListItem(QWidget):
    remove_requested = Signal(str)
    def __init__(self, job_data, parent=None):
        super().__init__(parent)
        self.job_id = job_data['id']
        self.job_data = job_data
        main_layout = QHBoxLayout(self)
        main_layout.setContentsMargins(12, 10, 12, 10)
        main_layout.setSpacing(10)
        self.status_icon = QLabel()
        self.job_label = QLabel()
        self.job_label.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Preferred)
        self.job_label.setWordWrap(False)
        self.remove_button = QPushButton(get_icon("xmark", "fa5s.times", color="gray"), "")
        self.remove_button.setFixedSize(20, 20)
        self.remove_button.setObjectName("ToolbarButton")
        self.remove_button.setStyleSheet("background-color: transparent;")
        self.remove_button.setCursor(Qt.PointingHandCursor)
        self.remove_button.clicked.connect(lambda: self.remove_requested.emit(self.job_id))
        self.remove_button.hide()
        main_layout.addWidget(self.status_icon)
        main_layout.addWidget(self.job_label, 1)
        main_layout.addStretch()
        main_layout.addWidget(self.remove_button)
        self.update_status(job_data)
    def enterEvent(self, event):
        if self.job_data.get('status') not in ['Running', 'Scanning', 'Post-processing']:
             self.remove_button.show()
        super().enterEvent(event)
    def leaveEvent(self, event):
        self.remove_button.hide()
        super().leaveEvent(event)
    def update_status(self, job_data):
        self.job_data = job_data
        status = job_data['status']
        item_text = ""
        tooltip_text = f"<b>Job ID:</b> {job_data['id']}<br><b>Status:</b> {status}"
        if job_data.get("job_type") == "mhl_verify":
            job_name = os.path.basename(job_data['mhl_file'])
            item_text = f"<b>MHL Verify:</b> {job_name}"
            tooltip_text += f"<br><b>MHL File:</b> {job_data['mhl_file']}"
            tooltip_text += f"<br><b>Target:</b> {job_data['target_dir']}"
        else:
            sources = job_data.get('sources', [])
            source_text = os.path.basename(sources[0]) if sources else "N/A"
            if len(sources) > 1:
                source_text += f" (+{len(sources) - 1})"
            dests = job_data.get('destinations', [])
            dest_text = os.path.basename(dests[0]) if dests else "N/A"
            if len(dests) > 1:
                dest_text += f" (+{len(dests) - 1})"
            item_text = f"<b>{source_text}</b> &rarr; {dest_text}"
            if sources:
                tooltip_text += "<br><br><b>Sources:</b><ul>" + "".join(f"<li>{s}</li>" for s in sources) + "</ul>"
            if dests:
                tooltip_text += "<b>Destinations:</b><ul>" + "".join(f"<li>{d}</li>" for d in dests) + "</ul>"
        report = job_data.get('report') or {}
        problems = report.get('errors') or []
        if problems:
            item_text += f" &nbsp;<span style='color:#F44336'>{len(problems)} problem(s)</span>"
            shown = "".join(f"<li>{p}</li>" for p in problems[:5])
            more = f"<li>...and {len(problems) - 5} more</li>" if len(problems) > 5 else ""
            tooltip_text += f"<br><b>Problems:</b><ul>{shown}{more}</ul>"
        manifests = [m['path'] for m in report.get('manifests', []) if m.get('path')]
        if manifests:
            tooltip_text += "<b>Manifests written:</b><ul>" + "".join(f"<li>{m}</li>" for m in manifests) + "</ul>"
        fm = self.job_label.fontMetrics()
        elided_text = fm.elidedText(item_text, Qt.ElideRight, self.job_label.width())
        self.job_label.setText(elided_text)
        self.setToolTip(tooltip_text)
        icon_color, sfs_name, fa_name = job_status_style(status)
        icon = get_icon(sfs_name, fa_name, color=icon_color)
        self.status_icon.setPixmap(icon.pixmap(QSize(18, 18)))
        if sys.platform == "darwin":
            self.status_icon.setStyleSheet(f"color: {icon_color};")
    def resizeEvent(self, event):
        super().resizeEvent(event)
        if hasattr(self, 'job_data'):
            self.update_status(self.job_data)

class PathListItem(QWidget):
    remove_clicked = Signal(str)
    ROLE_BADGE_STYLES = {
        "Primary": ("PRIMARY", "color: #ffffff; background-color: #0a84ff;"),
        "Secondary": ("SECONDARY", "color: #30d158; background-color: #1c3a2a;"),
        "Tertiary": ("TERTIARY", "color: #ff9f0a; background-color: #3a2c14;"),
    }
    def __init__(self, path, parent=None, role=None):
        super().__init__(parent)
        self.path = path
        self.role = role
        layout = QHBoxLayout(self)
        layout.setContentsMargins(5, 5, 5, 5)
        self.icon_label = QLabel()
        self.icon_label.setPixmap(get_icon_for_path(path).pixmap(QSize(32, 32)))
        text_layout = QVBoxLayout()
        text_layout.setSpacing(1)
        self.name_label = QLabel()
        font_name = self.name_label.font()
        font_name.setPointSize(font_name.pointSize() + 1)
        self.name_label.setFont(font_name)
        self.path_label = QLabel()
        font_path = self.path_label.font()
        font_path.setPointSize(font_path.pointSize() - 2)
        self.path_label.setFont(font_path)
        self.path_label.setStyleSheet("color: #999;")
        self.name_label.setText(f"<b>{os.path.basename(path) or path}</b>")
        self.path_label.setText(os.path.dirname(path))
        text_layout.addWidget(self.name_label)
        text_layout.addWidget(self.path_label)
        if os.path.ismount(path):
            try:
                usage = psutil.disk_usage(path)
                space_info = f"{format_bytes(usage.free)} free of {format_bytes(usage.total)}"
                self.space_label = QLabel(space_info)
                font_space = self.space_label.font()
                font_space.setPointSize(font_space.pointSize() - 3)
                self.space_label.setFont(font_space)
                self.space_label.setStyleSheet("color: #888;")
                text_layout.addWidget(self.space_label)
            except Exception as e:
                log.warning("Could not get disk usage for %s: %s", path, e)
        self.remove_button = QPushButton(get_icon("xmark.circle.fill", "fa5s.times", color="gray"), "")
        self.remove_button.setFlat(True)
        self.remove_button.setFixedSize(24, 24)
        self.remove_button.setStyleSheet("background-color: transparent;")
        self.remove_button.clicked.connect(lambda: self.remove_clicked.emit(self.path))
        layout.addWidget(self.icon_label)
        layout.addLayout(text_layout)
        self.role_label = QLabel()
        self.role_label.hide()
        layout.addWidget(self.role_label)
        layout.addStretch()
        layout.addWidget(self.remove_button)
        if role:
            self.set_role(role)
    def set_role(self, role):
        self.role = role
        style_info = self.ROLE_BADGE_STYLES.get(role) if role else None
        if not style_info:
            self.role_label.hide()
            return
        text, style = style_info
        self.role_label.setText(text)
        self.role_label.setStyleSheet(f"{style} border-radius: 4px; padding: 1px 6px; font-size: 9px; font-weight: bold;")
        self.role_label.show()
    def resizeEvent(self, event):
        super().resizeEvent(event)
        fm_path = self.path_label.fontMetrics()
        elided_path_text = fm_path.elidedText(os.path.dirname(self.path), Qt.ElideMiddle, self.path_label.width())
        self.path_label.setText(elided_path_text)
        fm_name = self.name_label.fontMetrics()
        raw_name = os.path.basename(self.path) or self.path
        elided_name_text = fm_name.elidedText(raw_name, Qt.ElideRight, self.name_label.width())
        self.name_label.setText(f"<b>{elided_name_text}</b>")

class PathListWidget(QListWidget):
    metadata_requested = Signal(str)
    eject_requested = Signal(str)
    role_changed = Signal(str, str)  # (path, role)
    path_added = Signal(str)
    def __init__(self, parent=None):
        super().__init__(parent)
        self.roles = {}
        self.uses_roles = False  # only the destination list has Primary/Secondary/Tertiary
        self.setContextMenuPolicy(Qt.CustomContextMenu)
        self.customContextMenuRequested.connect(self.show_context_menu)
    def _resolve_role(self, path, role):
        if not self.uses_roles:
            return None
        if role in DESTINATION_ROLES:
            return role
        existing = self.roles.get(path)
        if existing in DESTINATION_ROLES:
            return existing
        return "Primary" if self.count() == 0 else "Secondary"
    def add_path(self, path, role=None):
        if self.path_exists(path):
            return
        resolved_role = self._resolve_role(path, role)
        self.roles[path] = resolved_role
        item = QListWidgetItem(self)
        widget = PathListItem(path, role=resolved_role)
        self.addItem(item)
        self.setItemWidget(item, widget)
        self.path_added.emit(path)
    def remove_path(self, path_to_remove):
        self.roles.pop(path_to_remove, None)
        for i in range(self.count()):
            item = self.item(i)
            widget = self.itemWidget(item)
            if widget and widget.path == path_to_remove:
                self.takeItem(i)
                break
    def path_exists(self, path_to_check): return path_to_check in self.get_all_paths()
    def get_all_paths(self): return [self.itemWidget(self.item(i)).path for i in range(self.count()) if self.itemWidget(self.item(i))]
    def get_roles(self):
        if not self.uses_roles:
            return {}
        paths = self.get_all_paths()
        return {p: self.roles.get(p, "Secondary") for p in paths}
    def set_roles(self, roles):
        if not roles or not self.uses_roles:
            return
        self.roles = dict(roles)
        for i in range(self.count()):
            widget = self.itemWidget(self.item(i))
            if widget and hasattr(widget, 'set_role'):
                widget.set_role(self.roles.get(widget.path))
    def _apply_role(self, path, role):
        self.roles[path] = role
        for i in range(self.count()):
            w = self.itemWidget(self.item(i))
            if w and w.path == path and hasattr(w, 'set_role'):
                w.set_role(role)
        self.role_changed.emit(path, role)
    def show_context_menu(self, pos):
        item = self.itemAt(pos)
        if not item:
            return
        widget = self.itemWidget(item)
        if not widget:
            return
        path = widget.path
        main_window = self.window()
        is_transfer_running = main_window.job_manager.is_running if main_window else False
        menu = QMenu(self)
        menu.setAttribute(Qt.WA_DeleteOnClose)
        if os.path.ismount(path):
            eject_action = QAction(get_icon("eject.fill", "fa5s.eject", color="white"), "Eject Drive", self)
            eject_action.triggered.connect(lambda: self.eject_requested.emit(path))
            eject_action.setEnabled(not is_transfer_running)
            if is_transfer_running:
                eject_action.setToolTip("Cannot eject while a transfer is in progress.")
            menu.addAction(eject_action)
            menu.addSeparator()
        open_action_text = "Open in Explorer" if platform.system() == "Windows" else "Open in Finder"
        open_action = QAction(open_action_text, self)
        open_action.triggered.connect(lambda: self.open_in_explorer(path))
        menu.addAction(open_action)
        metadata_action = QAction("Add/Edit Metadata...", self)
        metadata_action.triggered.connect(lambda: self.metadata_requested.emit(path))
        menu.addAction(metadata_action)
        if self.uses_roles:
            role_menu = QMenu("Destination Role", menu)
            for role in DESTINATION_ROLES:
                act = QAction(role + ("  ✓" if self.roles.get(path) == role else ""), role_menu)
                act.triggered.connect(lambda checked=False, p=path, r=role: self._apply_role(p, r))
                role_menu.addAction(act)
            menu.addMenu(role_menu)
        remove_action = QAction("Remove From List", self)
        remove_action.triggered.connect(lambda: self.remove_path(path))
        menu.addAction(remove_action)
        menu.exec(self.mapToGlobal(pos))
    def open_in_explorer(self, path):
        try:
            if platform.system() == "Windows":
                os.startfile(path)
            elif platform.system() == "Darwin":
                subprocess.run(["open", path])
            else:
                subprocess.run(["xdg-open", path])
        except Exception as e:
            log.warning("Error opening path %s: %s", path, e)

class AnimatedPathListWidget(PathListWidget):
    def __init__(self, parent=None):
        super().__init__(parent)
    def add_path(self, path, role=None):
        if self.path_exists(path):
            return
        resolved_role = self._resolve_role(path, role)
        self.roles[path] = resolved_role
        item = QListWidgetItem(self)
        widget = PathListItem(path, role=resolved_role)
        widget.remove_clicked.connect(self.remove_path_animated)
        item.setSizeHint(widget.sizeHint())
        self.addItem(item)
        self.setItemWidget(item, widget)
        self.path_added.emit(path)
        effect = QGraphicsOpacityEffect(widget)
        widget.setGraphicsEffect(effect)
        # Each row owns its own fade-in. Sharing one animation between rows left
        # earlier rows invisible when several paths were added at once.
        anim_in = QPropertyAnimation(effect, b"opacity", widget)
        anim_in.setDuration(300)
        anim_in.setStartValue(0.0)
        anim_in.setEndValue(1.0)
        anim_in.setEasingCurve(QEasingCurve.InOutQuad)
        anim_in.start(QPropertyAnimation.DeleteWhenStopped)
    def remove_path(self, path_to_remove):
        self.roles.pop(path_to_remove, None)
        for i in range(self.count()):
            item = self.item(i)
            widget = self.itemWidget(item)
            if widget and widget.path == path_to_remove:
                self.takeItem(i)
                break
    def remove_path_animated(self, path_to_remove):
        for i in range(self.count()):
            item = self.item(i)
            widget = self.itemWidget(item)
            if widget and widget.path == path_to_remove:
                effect = widget.graphicsEffect()
                if not effect:
                    effect = QGraphicsOpacityEffect(widget)
                    widget.setGraphicsEffect(effect)
                anim_out = QPropertyAnimation(effect, b"opacity", widget)
                anim_out.setDuration(250)
                anim_out.setStartValue(1.0)
                anim_out.setEndValue(0.0)
                anim_out.setEasingCurve(QEasingCurve.InOutQuad)
                anim_out.finished.connect(lambda p=path_to_remove: self.remove_path(p))
                anim_out.start(QPropertyAnimation.DeleteWhenStopped)
                break

class DropFrame(QFrame):
    def __init__(self, title, parent=None, uses_roles=False):
        super().__init__(parent)
        self.setObjectName("DropFrame")
        self.setAcceptDrops(True)
        main_layout = QVBoxLayout(self)
        title_layout = QHBoxLayout()
        title_layout.setContentsMargins(0, 0, 0, 5)
        self.title_label = QLabel(f"<b>{title}</b>", objectName="TitleLabel")
        title_layout.addWidget(self.title_label)
        title_layout.addStretch()
        self.add_button = QPushButton(get_icon("plus", "fa5s.plus"), "")
        self.add_button.setFixedSize(28, 28)
        self.add_button.setObjectName("ToolbarButton")
        self.add_button.setToolTip(f"Add {title.lower()}")
        title_layout.addWidget(self.add_button)
        self.path_list = AnimatedPathListWidget()
        self.path_list.uses_roles = uses_roles
        main_layout.addLayout(title_layout)
        main_layout.addWidget(self.path_list)
        self.add_button.clicked.connect(self._on_add_clicked)
        self.add_button.setIconSize(QSize(14, 14))
        self.button_anim = QPropertyAnimation(self.add_button, b"iconSize")
        self.button_anim.setDuration(120)
        self.button_anim.setEasingCurve(QEasingCurve.OutQuad)
        self.add_button.installEventFilter(self)
    def eventFilter(self, watched, event):
        if watched == self.add_button:
            if event.type() == QEvent.Type.Enter:
                self.button_anim.setStartValue(self.add_button.iconSize())
                self.button_anim.setEndValue(QSize(18, 18))
                self.button_anim.start()
            elif event.type() == QEvent.Type.Leave:
                self.button_anim.setStartValue(self.add_button.iconSize())
                self.button_anim.setEndValue(QSize(14, 14))
                self.button_anim.start()
        return super().eventFilter(watched, event)
    def _on_add_clicked(self):
        path = QFileDialog.getExistingDirectory(self, f"Select a {self.title_label.text().lower()}")
        if path:
            self.path_list.add_path(path)
    def mouseDoubleClickEvent(self, event: QMouseEvent):
        self._on_add_clicked()
        super().mouseDoubleClickEvent(event)
    def dragEnterEvent(self, event: QMouseEvent):
        if event.mimeData().hasUrls():
            event.acceptProposedAction()
    def dragLeaveEvent(self, event: QMouseEvent):
        event.accept()
    def dropEvent(self, event: QMouseEvent):
        if event.mimeData().hasUrls():
            for url in event.mimeData().urls():
                if os.path.isdir(url.toLocalFile()):
                    self.path_list.add_path(url.toLocalFile())
            event.acceptProposedAction()
        else:
            event.ignore()

def _is_ascmhl_folder(path):
    """An ASC MHL history folder: it holds at least one generation file."""
    try:
        return any(n.lower().endswith(('.mhl', '.ascmhl')) and not n.startswith('.') for n in os.listdir(path))
    except OSError:
        return False


class MHLVerifyDialog(QDialog):
    add_job_requested = Signal(str, str)
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Verify from MHL File")
        self.setMinimumWidth(500)
        self.setModal(True)
        layout = QFormLayout(self)
        layout.setRowWrapPolicy(QFormLayout.RowWrapPolicy.WrapAllRows)
        self.mhl_path_edit = QLineEdit()
        self.mhl_path_edit.setPlaceholderText("Select an .mhl file or an ascmhl folder")
        browse_mhl_btn = QPushButton("Browse...")
        browse_mhl_btn.setObjectName("ToolbarButton")
        browse_mhl_btn.clicked.connect(self.browse_mhl)
        browse_ascmhl_btn = QPushButton("Choose ascmhl folder...")
        browse_ascmhl_btn.setObjectName("ToolbarButton")
        browse_ascmhl_btn.clicked.connect(self.browse_ascmhl_dir)
        mhl_layout = QHBoxLayout()
        mhl_layout.addWidget(self.mhl_path_edit)
        mhl_layout.addWidget(browse_mhl_btn)
        mhl_layout.addWidget(browse_ascmhl_btn)
        layout.addRow(QLabel("<b>MHL file (.mhl) or ASC MHL history folder (ascmhl):</b>"), mhl_layout)
        self.target_dir_edit = QLineEdit()
        self.target_dir_edit.setPlaceholderText("Select the root directory to verify")
        browse_dir_btn = QPushButton("Browse...")
        browse_dir_btn.setObjectName("ToolbarButton")
        browse_dir_btn.clicked.connect(self.browse_dir)
        dir_layout = QHBoxLayout()
        dir_layout.addWidget(self.target_dir_edit)
        dir_layout.addWidget(browse_dir_btn)
        layout.addRow(QLabel("<b>Target Directory:</b>"), dir_layout)
        self.add_button = QPushButton(get_icon("plus.circle", "fa5s.plus-circle", color="white"), " Add Job to Queue")
        self.add_button.setObjectName("PrimaryButton")
        self.add_button.clicked.connect(self.add_job)
        self.add_button.setEnabled(False)
        layout.addRow("", self.add_button)
        self.mhl_path_edit.textChanged.connect(self.check_inputs)
        self.target_dir_edit.textChanged.connect(self.check_inputs)
    def browse_mhl(self):
        path, _ = QFileDialog.getOpenFileName(self, "Select MHL File", "", "MHL Files (*.mhl)")
        if path:
            self.mhl_path_edit.setText(path)
    def browse_ascmhl_dir(self):
        path = QFileDialog.getExistingDirectory(self, "Select the ascmhl Folder")
        if path:
            if not _is_ascmhl_folder(path):
                QMessageBox.warning(self, "Not an ASC MHL Folder",
                                    "Choose the folder called 'ascmhl' that sits at the top of a copied card. "
                                    "It holds the .mhl history files.")
                return
            self.mhl_path_edit.setText(path)
            if not self.target_dir_edit.text():
                # The history describes the folder it sits in.
                self.target_dir_edit.setText(os.path.dirname(os.path.normpath(path)))
    def browse_dir(self):
        path = QFileDialog.getExistingDirectory(self, "Select Target Directory")
        if path:
            self.target_dir_edit.setText(path)
    def check_inputs(self):
        t = self.mhl_path_edit.text()
        if t.lower().endswith('.mhl'):
            mhl_ok = os.path.isfile(t)
        elif os.path.isdir(t):
            mhl_ok = _is_ascmhl_folder(t)
        else:
            mhl_ok = False
        dir_ok = os.path.isdir(self.target_dir_edit.text())
        self.add_button.setEnabled(mhl_ok and dir_ok)
    def add_job(self):
        self.add_job_requested.emit(self.mhl_path_edit.text(), self.target_dir_edit.text())
        self.accept()

class ProjectManagerDialog(QDialog):
    project_selected = Signal(str)
    new_project_requested = Signal()
    def __init__(self, recent_projects, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Project Manager")
        self.setMinimumWidth(400)
        self.setModal(True)
        layout = QVBoxLayout(self)
        layout.addWidget(QLabel("<h2>Select a Project</h2>"))
        self.project_list = QListWidget()
        self.project_list.addItems([os.path.basename(p) for p in recent_projects])
        self.project_list.itemDoubleClicked.connect(self.open_selected)
        self.recent_projects_paths = recent_projects
        layout.addWidget(self.project_list)
        buttons_layout = QHBoxLayout()
        new_button = QPushButton("Create New Project")
        new_button.setObjectName("ToolbarButton")
        new_button.clicked.connect(self.new_project_requested)
        open_other_button = QPushButton("Open Other...")
        open_other_button.setObjectName("ToolbarButton")
        open_other_button.clicked.connect(self.open_other)
        open_selected_button = QPushButton("Open Selected")
        open_selected_button.setObjectName("PrimaryButton")
        open_selected_button.clicked.connect(self.open_selected)
        open_selected_button.setDefault(True)
        quit_button = QPushButton("Quit")
        quit_button.setObjectName("ToolbarButton")
        quit_button.clicked.connect(self.reject)
        buttons_layout.addWidget(new_button)
        buttons_layout.addWidget(open_other_button)
        buttons_layout.addStretch()
        buttons_layout.addWidget(open_selected_button)
        buttons_layout.addWidget(quit_button)
        layout.addLayout(buttons_layout)
    def open_selected(self):
        selected_item = self.project_list.currentItem()
        if selected_item:
            index = self.project_list.currentRow()
            path = self.recent_projects_paths[index]
            self.project_selected.emit(path)
            self.accept()
    def open_other(self):
        from config import PROJECTS_BASE_DIR
        path = QFileDialog.getExistingDirectory(self, "Select Project Folder", dir=PROJECTS_BASE_DIR)
        if path and os.path.isdir(os.path.join(path, ".dit_project")):
            self.project_selected.emit(path)
            self.accept()
        elif path:
            QMessageBox.warning(self, "Invalid Project", "The selected folder is not a valid project.")

class SettingsDialog(QDialog):
    def __init__(self, global_settings, project_naming_preset, project_loaded, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Settings")
        self.setMinimumWidth(600)
        self.global_settings = global_settings.copy()
        self.naming_preset = project_naming_preset.copy()
        main_layout = QVBoxLayout(self)
        self.tabs = QTabWidget()
        main_layout.addWidget(self.tabs)
        self.performance_tab = QWidget()
        self.pdf_tab = QWidget()
        self.naming_tab = QWidget()
        self.tabs.addTab(self.performance_tab, "Performance")
        self.tabs.addTab(self.pdf_tab, "PDF Reports")
        self.tabs.addTab(self.naming_tab, "Naming Preset")
        self._setup_performance_tab()
        self._setup_pdf_tab()
        self._setup_naming_tab()
        self.naming_tab.setEnabled(project_loaded)
        if not project_loaded:
            self.tabs.setTabToolTip(2, "A project must be open to configure naming presets.")
        button_layout = QHBoxLayout()
        save_button = QPushButton("Save"); save_button.setObjectName("PrimaryButton"); save_button.clicked.connect(self.accept)
        cancel_button = QPushButton("Cancel"); cancel_button.setObjectName("ToolbarButton"); cancel_button.clicked.connect(self.reject)
        button_layout.addStretch()
        button_layout.addWidget(cancel_button); button_layout.addWidget(save_button)
        main_layout.addLayout(button_layout)
    def _setup_performance_tab(self):
        layout = QVBoxLayout(self.performance_tab)
        concurrency_group = QGroupBox("Concurrency")
        form_layout_c = QFormLayout(concurrency_group)
        self.concurrent_jobs_spinbox = QSpinBox()
        self.concurrent_jobs_spinbox.setMinimum(1)
        self.concurrent_jobs_spinbox.setMaximum(os.cpu_count() or 1)
        self.concurrent_jobs_spinbox.setValue(self.global_settings.get("concurrent_jobs", 1))
        form_layout_c.addRow("Max Concurrent Jobs:", self.concurrent_jobs_spinbox)
        layout.addWidget(concurrency_group)
        transfer_group = QGroupBox("Transfer & Verification")
        form_layout_t = QFormLayout(transfer_group)
        self.verification_mode_combo = ModernDropdown()
        self.verification_mode_combo.addItems(["Full (Hash Verification)", "File Size Check Only", "Copy Only (Unverified)"])
        self.defer_post_process_checkbox = ToggleSwitch()
        self.defer_post_process_checkbox.setToolTip("Run heavy tasks like thumbnail generation manually later.")
        form_layout_t.addRow("Verification Mode:", self.verification_mode_combo)
        form_layout_t.addRow("Defer Post-Processing:", self.defer_post_process_checkbox)
        layout.addWidget(transfer_group)
        verify_map = {"full": 0, "size": 1, "none": 2}
        self.verification_mode_combo.setCurrentIndex(verify_map.get(self.global_settings.get("verification_mode", "full")))
        self.defer_post_process_checkbox.setChecked(self.global_settings.get("defer_post_process", False))
        layout.addStretch()
    def _setup_pdf_tab(self):
        layout = QVBoxLayout(self.pdf_tab)
        branding_group = QGroupBox("Report Branding")
        form_layout = QFormLayout(branding_group)
        self.prod_title_input = QLineEdit(self.global_settings.get("production_title", ""))
        self.dit_name_input = QLineEdit(self.global_settings.get("dit_name", ""))
        form_layout.addRow("Production Title:", self.prod_title_input)
        form_layout.addRow("DIT Name:", self.dit_name_input)
        logo_layout = QHBoxLayout()
        self.logo_path_label = QLabel(os.path.basename(self.global_settings.get("company_logo", "No logo selected")))
        self.logo_path_label.setStyleSheet("color: #999;")
        select_logo_button = QPushButton("Select Logo..."); select_logo_button.setObjectName("ToolbarButton"); select_logo_button.clicked.connect(self.select_logo)
        logo_layout.addWidget(self.logo_path_label); logo_layout.addStretch(); logo_layout.addWidget(select_logo_button)
        form_layout.addRow("Company Logo:", logo_layout)
        layout.addWidget(branding_group)
        layout_group = QGroupBox("Report Layout")
        layout_form = QFormLayout(layout_group)
        self.report_type_combo = ModernDropdown()
        self.report_type_combo.addItems(["Detailed Transfer Report", "Contact Sheet"])
        layout_form.addRow("Default PDF Report Type:", self.report_type_combo)
        self.thumb_mode_label = QLabel("Thumbnail Mode (for Detailed Report):")
        self.thumb_mode_combo = ModernDropdown()
        self.thumb_mode_combo.addItems(["Single Thumbnail", "Filmstrip (5)", "No Thumbnails"])
        layout_form.addRow(self.thumb_mode_label, self.thumb_mode_combo)
        self.report_type_combo.currentIndexChanged.connect(self.on_report_type_changed)
        layout.addWidget(layout_group)
        report_map = {"detailed": 0, "contact_sheet": 1}
        self.report_type_combo.setCurrentIndex(report_map.get(self.global_settings.get("pdf_report_type", "detailed")))
        thumb_map = {"single": 0, "filmstrip": 1, "none": 2}
        self.thumb_mode_combo.setCurrentIndex(thumb_map.get(self.global_settings.get("pdf_thumbnail_mode", "single")))
        self.on_report_type_changed(self.report_type_combo.currentIndex())
        layout.addStretch()
    def on_report_type_changed(self, index):
        is_detailed = (index == 0)
        self.thumb_mode_label.setVisible(is_detailed)
        self.thumb_mode_combo.setVisible(is_detailed)
    def _setup_naming_tab(self):
        main_layout = QVBoxLayout(self.naming_tab)
        token_group = QGroupBox("User-defined Tokens")
        form_layout = QFormLayout(token_group)
        self.project_name_input = QLineEdit()
        self.camera_id_input = QLineEdit()
        form_layout.addRow("Project Name:", self.project_name_input)
        form_layout.addRow("Camera ID:", self.camera_id_input)
        main_layout.addWidget(token_group)
        template_group = QGroupBox("Folder Template")
        template_layout = QVBoxLayout(template_group)
        self.template_input = QLineEdit()
        self.template_input.setPlaceholderText("e.g., {date_yyyymmdd}/{project_name}/{camera_id}_{card_num}")
        template_layout.addWidget(self.template_input)
        available_tokens = "<b>Available Tokens:</b><br>" \
                           "<code>{date_yyyy-mm-dd}</code>, <code>{date_yyyymmdd}</code>, <code>{date_yy-mm-dd}</code><br>" \
                           "<code>{project_name}</code>, <code>{camera_id}</code><br>" \
                           "<code>{card_num}</code> (auto-increments), <code>{source_name}</code>"
        tokens_label = QLabel(available_tokens); tokens_label.setWordWrap(True)
        template_layout.addWidget(tokens_label)
        main_layout.addWidget(template_group)
        preview_group = QGroupBox("Live Preview")
        preview_layout = QVBoxLayout(preview_group)
        self.preview_label = QLabel("<i>Preview will appear here...</i>")
        self.preview_label.setStyleSheet("background-color: #1e1e1e; padding: 5px; border-radius: 3px;")
        self.preview_label.setWordWrap(True)
        preview_layout.addWidget(self.preview_label)
        main_layout.addWidget(preview_group)
        main_layout.addStretch()
        self.project_name_input.textChanged.connect(self.update_naming_preview)
        self.camera_id_input.textChanged.connect(self.update_naming_preview)
        self.template_input.textChanged.connect(self.update_naming_preview)
        self.project_name_input.setText(self.naming_preset.get("project_name", ""))
        self.camera_id_input.setText(self.naming_preset.get("camera_id", ""))
        self.template_input.setText(self.naming_preset.get("template", ""))
        self.update_naming_preview()
    def select_logo(self):
        path, _ = QFileDialog.getOpenFileName(self, "Select Logo Image", "", "Image Files (*.png *.jpg *.jpeg)")
        if path:
            self.global_settings["company_logo"] = path
            self.logo_path_label.setText(os.path.basename(path))
    def update_naming_preview(self):
        preview_path = resolve_path_template(template=self.template_input.text(), user_tokens=self._get_naming_data(), card_num=1, source_name="A001C002")
        self.preview_label.setText(f"<i>Example Path:</i><br><b>.../Destination/{preview_path}</b>")
    def _get_naming_data(self):
        return {"project_name": self.project_name_input.text(), "camera_id": self.camera_id_input.text(), "template": self.template_input.text()}
    def get_settings(self):
        self.global_settings["concurrent_jobs"] = self.concurrent_jobs_spinbox.value()
        verify_map = {0: "full", 1: "size", 2: "none"}
        self.global_settings["verification_mode"] = verify_map.get(self.verification_mode_combo.currentIndex())
        self.global_settings["defer_post_process"] = self.defer_post_process_checkbox.isChecked()
        self.global_settings["production_title"] = self.prod_title_input.text()
        self.global_settings["dit_name"] = self.dit_name_input.text()
        report_map = {0: "detailed", 1: "contact_sheet"}
        self.global_settings["pdf_report_type"] = report_map.get(self.report_type_combo.currentIndex())
        thumb_map = {0: "single", 1: "filmstrip", 2: "none"}
        self.global_settings["pdf_thumbnail_mode"] = thumb_map.get(self.thumb_mode_combo.currentIndex())
        return {"global": self.global_settings, "naming_preset": self._get_naming_data()}

class MetadataDialog(QDialog):
    def __init__(self, existing_data=None, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Source Metadata")
        self.setMinimumWidth(350)
        layout = QFormLayout(self)
        self.camera_input = QLineEdit(); self.lens_input = QLineEdit()
        self.notes_input = QTextEdit(); self.notes_input.setFixedHeight(80)
        layout.addRow("Camera:", self.camera_input); layout.addRow("Lens:", self.lens_input)
        layout.addRow("Notes/Shot Type:", self.notes_input)
        if existing_data:
            self.camera_input.setText(existing_data.get("camera", ""))
            self.lens_input.setText(existing_data.get("lens", ""))
            self.notes_input.setPlainText(existing_data.get("notes", ""))
        button_box = QPushButton("Save Metadata"); button_box.setObjectName("PrimaryButton"); button_box.clicked.connect(self.accept)
        layout.addRow(button_box)
    def get_data(self):
        return {"camera": self.camera_input.text(), "lens": self.lens_input.text(), "notes": self.notes_input.toPlainText()}

class OffloadPresetDialog(QDialog):
    preset_applied = Signal(dict)
    def __init__(self, collect_callback, parent=None):
        super().__init__(parent)
        self.collect_callback = collect_callback
        self.setWindowTitle("Offload Presets")
        self.setMinimumWidth(420)
        self.setModal(True)
        layout = QVBoxLayout(self)
        layout.addWidget(QLabel("<h2>Offload Presets</h2>"))
        self.preset_list = QListWidget()
        self.preset_list.itemDoubleClicked.connect(self.apply_preset)
        self.preset_list.itemSelectionChanged.connect(self._update_button_states)
        layout.addWidget(self.preset_list)
        buttons_layout = QHBoxLayout()
        self.save_button = QPushButton("Save Current...")
        self.save_button.setObjectName("ToolbarButton")
        self.save_button.clicked.connect(self.save_current)
        self.apply_button = QPushButton("Apply")
        self.apply_button.setObjectName("PrimaryButton")
        self.apply_button.setDefault(True)
        self.apply_button.clicked.connect(self.apply_preset)
        self.delete_button = QPushButton("Delete")
        self.delete_button.setObjectName("ToolbarButton")
        self.delete_button.clicked.connect(self.delete_selected)
        close_button = QPushButton("Close")
        close_button.setObjectName("ToolbarButton")
        close_button.clicked.connect(self.reject)
        buttons_layout.addWidget(self.save_button)
        buttons_layout.addStretch()
        buttons_layout.addWidget(self.apply_button)
        buttons_layout.addWidget(self.delete_button)
        buttons_layout.addWidget(close_button)
        layout.addLayout(buttons_layout)
        self.refresh_presets()
    def refresh_presets(self):
        self.preset_list.clear()
        presets = preset_manager.list_presets()
        if not presets:
            placeholder = QListWidgetItem("No presets yet — save your current setup")
            placeholder.setFlags(Qt.ItemFlag.NoItemFlags)
            self.preset_list.addItem(placeholder)
        else:
            self.preset_list.addItems(presets)
            self.preset_list.setCurrentRow(0)
        self._update_button_states()
    def _update_button_states(self):
        has_selection = bool(self.preset_list.selectedItems())
        self.apply_button.setEnabled(has_selection)
        self.delete_button.setEnabled(has_selection)
    def save_current(self):
        name, ok = QInputDialog.getText(self, "Save Offload Preset", "Preset name:")
        if not ok:
            return
        name = name.strip()
        if not name:
            QMessageBox.warning(self, "Invalid Name", "Please enter a preset name.")
            return
        try:
            saved_name = preset_manager.save_preset(name, self.collect_callback())
        except Exception as e:
            QMessageBox.critical(self, "Error", f"Could not save preset: {e}")
            return
        self.refresh_presets()
        matches = self.preset_list.findItems(saved_name, Qt.MatchExactly)
        if matches:
            self.preset_list.setCurrentItem(matches[0])
    def apply_preset(self, *args):
        selected = self.preset_list.currentItem()
        if not selected or not (selected.flags() & Qt.ItemIsSelectable):
            return
        try:
            data = preset_manager.load_preset(selected.text())
        except Exception as e:
            QMessageBox.critical(self, "Error", f"Could not load preset: {e}")
            return
        data["name"] = selected.text()
        self.preset_applied.emit(data)
        self.accept()
    def delete_selected(self):
        selected = self.preset_list.currentItem()
        if not selected:
            return
        reply = QMessageBox.question(self, "Delete Preset", f"Delete preset '{selected.text()}'?", QMessageBox.Yes | QMessageBox.No, QMessageBox.No)
        if reply == QMessageBox.Yes:
            preset_manager.delete_preset(selected.text())
            self.refresh_presets()