from __future__ import annotations

import shlex
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from textual import events, work
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.coordinate import Coordinate
from textual.screen import ModalScreen
from textual.widgets import (
    Button,
    Checkbox,
    DataTable,
    Footer,
    Header,
    Input,
    Label,
    RichLog,
    Select,
    Static,
    TabbedContent,
    TabPane,
)

from distributed_worker.domain.states import TaskState
from distributed_worker.domain.task_spec import ExecutionSpec, ResourceSpec, RetrySpec, TaskSpec
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry
from distributed_worker.monitoring import QueueMonitor
from distributed_worker.units import parse_capacity_mib, parse_duration_seconds

LogStream = Literal["stdout", "stderr", "agent"]


@dataclass(frozen=True, slots=True)
class QueueSnapshot:
    tasks: list[dict[str, Any]]
    workers: list[dict[str, Any]]


@dataclass(frozen=True, slots=True)
class TaskSnapshot:
    task: dict[str, Any]
    log: dict[str, Any]


class ConfirmationScreen(ModalScreen[bool]):
    """Require an explicit decision before a task state mutation."""

    CSS = """
    ConfirmationScreen {
        align: center middle;
    }

    #confirmation-dialog {
        width: 64;
        max-width: 94%;
        height: auto;
        padding: 1 2;
        background: $surface;
        border: round $warning;
    }

    #confirmation-actions {
        width: 100%;
        height: auto;
        margin-top: 1;
    }
    """

    BINDINGS = [
        Binding("y", "confirm", "Confirm", show=False, priority=True),
        Binding("n", "cancel", "Cancel", show=False, priority=True),
        Binding("escape", "cancel", "Cancel", show=False, priority=True),
    ]

    def __init__(self, message: str, *, confirm_label: str) -> None:
        super().__init__()
        self._message = message
        self._confirm_label = confirm_label

    def compose(self) -> ComposeResult:
        with Vertical(id="confirmation-dialog"):
            yield Label(self._message, id="confirmation-message")
            yield Static("Press y to confirm, or n/Esc to cancel.")
            with Horizontal(id="confirmation-actions"):
                yield Button(
                    self._confirm_label,
                    id="confirm-operation",
                    variant="error",
                )
                yield Button("Cancel", id="cancel-operation")

    def action_confirm(self) -> None:
        self.dismiss(True)

    def action_cancel(self) -> None:
        self.dismiss(False)

    def on_button_pressed(self, event: Button.Pressed) -> None:
        self.dismiss(event.button.id == "confirm-operation")


class SubmitTaskScreen(ModalScreen[TaskSpec | None]):
    """Collect the common single-process task fields without requiring JSON."""

    CSS = """
    SubmitTaskScreen {
        align: center middle;
    }

    #submit-dialog {
        width: 76;
        max-width: 96%;
        height: 92%;
        max-height: 40;
        padding: 1 2;
        background: $surface;
        border: round $primary;
    }

    #submit-title {
        width: 100%;
        text-style: bold;
        margin-bottom: 1;
    }

    .submit-label {
        height: 1;
        margin-top: 1;
    }

    .submit-input {
        width: 100%;
    }

    #submit-error {
        width: 100%;
        min-height: 1;
        color: $error;
        margin-top: 1;
    }

    #submit-actions {
        width: 100%;
        height: auto;
        margin-top: 1;
    }
    """

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False, priority=True)]

    def __init__(self, *, default_cwd: Path) -> None:
        super().__init__()
        self._default_cwd = default_cwd

    def compose(self) -> ComposeResult:
        with Vertical(id="submit-dialog"):
            yield Label("Submit task", id="submit-title")
            with VerticalScroll():
                yield Label("Name", classes="submit-label")
                yield Input(placeholder="baseline", id="submit-name", classes="submit-input")
                yield Label("Project", classes="submit-label")
                yield Input(value="default", id="submit-project", classes="submit-input")
                yield Label("Queue", classes="submit-label")
                yield Input(value="default", id="submit-queue", classes="submit-input")
                yield Label("Working directory", classes="submit-label")
                yield Input(
                    value=str(self._default_cwd),
                    id="submit-cwd",
                    classes="submit-input",
                )
                yield Label("Command", classes="submit-label")
                yield Input(
                    placeholder="python train.py --epochs 10",
                    id="submit-command",
                    classes="submit-input",
                )
                yield Checkbox("Use one GPU", id="submit-gpu")
                yield Label("Minimum GPU memory", classes="submit-label")
                yield Input(value="12GiB", id="submit-gpu-memory", classes="submit-input")
                yield Label("CPU cores", classes="submit-label")
                yield Input(value="1", id="submit-cpu", classes="submit-input")
                yield Label("RAM", classes="submit-label")
                yield Input(value="1GiB", id="submit-ram", classes="submit-input")
                yield Label("Timeout", classes="submit-label")
                yield Input(value="0s", id="submit-timeout", classes="submit-input")
                yield Label("Maximum attempts", classes="submit-label")
                yield Input(value="2", id="submit-attempts", classes="submit-input")
                yield Static("", id="submit-error", markup=False)
            with Horizontal(id="submit-actions"):
                yield Button("Submit", id="submit-task", variant="primary")
                yield Button("Cancel", id="cancel-submit")

    def action_cancel(self) -> None:
        self.dismiss(None)

    def on_button_pressed(self, event: Button.Pressed) -> None:
        if event.button.id == "cancel-submit":
            self.dismiss(None)
            return
        if event.button.id != "submit-task":
            return
        try:
            self.dismiss(self._build_spec())
        except (ValueError, OSError) as exc:
            self.query_one("#submit-error", Static).update(str(exc))

    def _build_spec(self) -> TaskSpec:
        name = self.query_one("#submit-name", Input).value.strip()
        command = self.query_one("#submit-command", Input).value.strip()
        cwd = Path(self.query_one("#submit-cwd", Input).value).expanduser().resolve()
        if not name:
            raise ValueError("Name is required")
        if not command:
            raise ValueError("Command is required")
        if not cwd.is_dir():
            raise ValueError(f"Working directory does not exist: {cwd}")
        argv = shlex.split(command)
        use_gpu = self.query_one("#submit-gpu", Checkbox).value
        gpu_memory = (
            parse_capacity_mib(self.query_one("#submit-gpu-memory", Input).value)
            if use_gpu
            else 0
        )
        return TaskSpec(
            name=name,
            project=self.query_one("#submit-project", Input).value.strip(),
            queue=self.query_one("#submit-queue", Input).value.strip(),
            execution=ExecutionSpec(
                argv=argv,
                cwd=str(cwd),
                timeout_seconds=parse_duration_seconds(
                    self.query_one("#submit-timeout", Input).value
                ),
            ),
            resources=ResourceSpec(
                gpu_count=1 if use_gpu else 0,
                gpu_memory_min_mib=gpu_memory if use_gpu else 0,
                cpu_cores=int(self.query_one("#submit-cpu", Input).value),
                ram_mib=parse_capacity_mib(self.query_one("#submit-ram", Input).value),
            ),
            retry=RetrySpec(
                max_attempts=int(self.query_one("#submit-attempts", Input).value)
            ),
        )


class DistributedWorkerTUI(App[None]):
    """SSH-friendly monitor and task control interface for a shared queue."""

    TITLE = "DistributedWorker"
    SUB_TITLE = "Shared queue"

    CSS = """
    Screen {
        layout: vertical;
        overflow-x: hidden;
    }

    Header {
        height: 1;
    }

    #queue-status {
        width: 100%;
        height: auto;
        min-height: 1;
        max-height: 3;
        padding: 0 1;
        background: $surface;
        color: $text;
        overflow-x: hidden;
    }

    #main-tabs {
        width: 100%;
        height: 1fr;
        overflow-x: hidden;
    }

    TabPane {
        width: 100%;
        height: 1fr;
        padding: 0 1;
        overflow-x: hidden;
        overflow-y: hidden;
    }

    DataTable {
        width: 100%;
        height: 1fr;
    }

    #task-summary {
        width: 100%;
        height: 5;
        padding: 0 1;
        background: $panel;
        overflow: hidden;
    }

    #attempt-controls,
    #log-controls {
        width: 100%;
        height: auto;
        padding: 0 1;
    }

    #attempt-select {
        width: 42;
        max-width: 60%;
    }

    #log-stream {
        width: 18;
    }

    #log-path {
        width: 1fr;
        height: auto;
        max-height: 2;
        padding: 0 1;
        overflow-x: hidden;
    }

    #log-view {
        width: 100%;
        height: 1fr;
        padding: 0 1;
        border: solid $primary-background;
        background: $surface;
    }

    Footer {
        height: 1;
    }

    Screen.-narrow #task-summary {
        height: 5;
    }

    Screen.-narrow #attempt-select {
        width: 1fr;
        max-width: 100%;
    }

    Screen.-narrow #log-path {
        display: none;
    }
    """

    BINDINGS = [
        Binding("q", "quit", "Quit"),
        Binding("r", "refresh", "Refresh"),
        Binding("1", "show_tasks", "Tasks", show=False),
        Binding("2", "show_workers", "Workers", show=False),
        Binding("3", "show_attempts", "Attempts", show=False),
        Binding("4", "show_logs", "Logs", show=False),
        Binding("s", "submit_task", "Submit task"),
        Binding("c", "confirm_cancel", "Cancel task"),
        Binding("t", "confirm_retry", "Retry task"),
        Binding("d", "drain_worker", "Drain worker"),
        Binding("u", "run_worker", "Run worker"),
        Binding("x", "confirm_stop_worker", "Stop worker"),
        Binding("left_square_bracket", "previous_attempt", "Previous attempt", show=False),
        Binding("right_square_bracket", "next_attempt", "Next attempt", show=False),
    ]

    def __init__(
        self,
        root: Path,
        *,
        refresh_interval_seconds: float = 2.0,
        queue: FilesystemQueue | None = None,
        worker_registry: WorkerRegistry | None = None,
    ) -> None:
        if refresh_interval_seconds <= 0:
            raise ValueError("refresh_interval_seconds must be positive")
        super().__init__()
        resolved_root = root.expanduser().resolve()
        self._queue = queue or FilesystemQueue(resolved_root, create=False)
        self._worker_registry = worker_registry or WorkerRegistry(
            resolved_root,
            create=False,
        )
        self._monitor = QueueMonitor(
            resolved_root,
            queue=self._queue,
            worker_registry=self._worker_registry,
        )
        self._root = self._queue.root
        self._refresh_interval_seconds = refresh_interval_seconds
        self._snapshot = QueueSnapshot(tasks=[], workers=[])
        self._task_detail: dict[str, Any] | None = None
        self._selected_task_id: str | None = None
        self._selected_worker_id: str | None = None
        self._selected_attempt_id: str | None = None
        self._selected_stream: LogStream = "stdout"
        self._refresh_in_progress = False
        self._last_error: str | None = None
        self._last_action = "Ready"
        self._table_signatures: dict[str, tuple[tuple[str, ...], ...]] = {}
        self._text_signatures: dict[str, object] = {}

    @property
    def selected_task_id(self) -> str | None:
        return self._selected_task_id

    @property
    def selected_attempt_id(self) -> str | None:
        return self._selected_attempt_id

    @property
    def selected_worker_id(self) -> str | None:
        return self._selected_worker_id

    @property
    def snapshot(self) -> QueueSnapshot:
        return self._snapshot

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        yield Static("Connecting to shared queue...", id="queue-status", markup=False)
        with TabbedContent(initial="tasks-tab", id="main-tabs"):
            with TabPane("Tasks", id="tasks-tab"):
                yield Static("No task selected", id="task-summary", markup=False)
                yield DataTable(id="tasks-table", cursor_type="row", zebra_stripes=True)
            with TabPane("Workers", id="workers-tab"):
                yield DataTable(id="workers-table", cursor_type="row", zebra_stripes=True)
            with TabPane("Attempts", id="attempts-tab"):
                with Horizontal(id="attempt-controls"):
                    yield Select[str](
                        (("Latest attempt", "latest"),),
                        value="latest",
                        allow_blank=False,
                        id="attempt-select",
                    )
                yield DataTable(id="attempts-table", cursor_type="row", zebra_stripes=True)
            with TabPane("Logs", id="logs-tab"):
                with Horizontal(id="log-controls"):
                    yield Select[LogStream](
                        (("stdout", "stdout"), ("stderr", "stderr"), ("agent", "agent")),
                        value="stdout",
                        allow_blank=False,
                        id="log-stream",
                    )
                    yield Static("No log selected", id="log-path", markup=False)
                yield RichLog(
                    id="log-view",
                    highlight=False,
                    markup=False,
                    wrap=True,
                    max_lines=10_000,
                )
        yield Footer()

    def on_mount(self) -> None:
        self._configure_tables()
        self._update_narrow_class()
        self.set_interval(self._refresh_interval_seconds, self.action_refresh)
        self.action_refresh()

    def on_resize(self, _event: events.Resize) -> None:
        self._update_narrow_class()

    def _update_narrow_class(self) -> None:
        self.screen.set_class(self.size.width < 72, "-narrow")

    def _configure_tables(self) -> None:
        tasks = self.query_one("#tasks-table", DataTable)
        tasks.add_columns("State", "Task", "Project", "Name", "Attempts", "Updated")
        workers = self.query_one("#workers-table", DataTable)
        workers.add_columns("Status", "Worker", "Host", "Tasks", "CPU", "RAM", "GPUs")
        attempts = self.query_one("#attempts-table", DataTable)
        attempts.add_columns("No.", "State", "Attempt", "Worker", "GPU", "Exit", "Reason")

    def action_refresh(self) -> None:
        if not self._refresh_in_progress:
            self._refresh_in_progress = True
            self._refresh_snapshot()

    @work(thread=True, exclusive=True, group="queue-refresh")
    def _refresh_snapshot(self) -> None:
        try:
            snapshot = self._monitor.snapshot(task_limit=1_000)
            tasks = snapshot["tasks"]
            workers = snapshot["workers"]
            task_id = self._selected_task_id
            detail: TaskSnapshot | None = None
            if task_id is not None and any(item["task_id"] == task_id for item in tasks):
                task = self._queue.get_task(task_id)
                log = self._queue.read_log(
                    task_id,
                    attempt_id=self._selected_attempt_id,
                    stream=self._selected_stream,
                    limit_bytes=1_048_576,
                )
                detail = TaskSnapshot(task=task, log=log)
            self.call_from_thread(self._apply_snapshot, QueueSnapshot(tasks, workers), detail)
        except Exception as exc:
            self.call_from_thread(self._record_error, exc)
        finally:
            self._refresh_in_progress = False

    def _apply_snapshot(
        self,
        snapshot: QueueSnapshot,
        detail: TaskSnapshot | None,
    ) -> None:
        self._snapshot = snapshot
        self._last_error = None
        available_ids = {str(item["task_id"]) for item in snapshot.tasks}
        if self._selected_task_id not in available_ids:
            self._selected_task_id = str(snapshot.tasks[0]["task_id"]) if snapshot.tasks else None
            detail = None
        elif detail is not None and detail.task.get("task_id") != self._selected_task_id:
            detail = None
        if detail is None and self._selected_task_id is not None:
            self._load_selected_task()
        else:
            self._task_detail = detail.task if detail else None
            if detail is not None:
                self._selected_attempt_id = _resolve_attempt_id(
                    detail.task,
                    self._selected_attempt_id,
                )
            self._render_all(detail.log if detail else None)

    @work(thread=True, exclusive=True, group="task-detail")
    def _load_selected_task(self) -> None:
        task_id = self._selected_task_id
        if task_id is None:
            self.call_from_thread(self._render_all, None)
            return
        try:
            task = self._queue.get_task(task_id)
            attempt_id = _resolve_attempt_id(task, self._selected_attempt_id)
            log = self._queue.read_log(
                task_id,
                attempt_id=attempt_id,
                stream=self._selected_stream,
                limit_bytes=1_048_576,
            )
            self.call_from_thread(self._apply_task_detail, task, attempt_id, log)
        except Exception as exc:
            self.call_from_thread(self._record_error, exc)

    def _apply_task_detail(
        self,
        task: dict[str, Any],
        attempt_id: str | None,
        log: dict[str, Any],
    ) -> None:
        if task.get("task_id") != self._selected_task_id:
            return
        self._task_detail = task
        self._selected_attempt_id = attempt_id
        self._render_all(log)

    def _record_error(self, exc: BaseException) -> None:
        self._last_error = str(exc) or type(exc).__name__
        self._render_status()

    def _render_all(self, log: dict[str, Any] | None) -> None:
        self._render_tasks()
        self._render_workers()
        self._render_task_summary()
        self._render_attempts()
        self._render_log(log)
        self._render_status()

    def _sync_table(
        self,
        table: DataTable[Any],
        name: str,
        rows: list[tuple[str, ...]],
        keys: list[str],
        selected_row: int | None,
    ) -> None:
        """Update a table without rebuilding it when only cell values change.

        A full ``clear`` collapses the virtual height, which resets the scroll
        offset and makes the view jump to the top on every refresh. Rows are
        therefore patched in place while the row keys keep their order, and the
        previous scroll offset is restored for the rarer structural changes.
        """
        signature = tuple(rows)
        if self._table_signatures.get(name) == signature:
            return
        self._table_signatures[name] = signature
        existing = [str(row_key.value) for row_key in table.rows]
        if existing == keys and table.row_count == len(rows):
            for row_index, values in enumerate(rows):
                for column_index, value in enumerate(values):
                    coordinate = Coordinate(row_index, column_index)
                    if table.get_cell_at(coordinate) != value:
                        table.update_cell_at(
                            coordinate,
                            value,
                            update_width=False,
                        )
            return
        scroll_y = table.scroll_offset.y
        with table.prevent(DataTable.RowHighlighted):
            table.clear()
            for values, key in zip(rows, keys, strict=True):
                table.add_row(*values, key=key)
            if selected_row is not None:
                table.move_cursor(row=selected_row, scroll=False)
        if scroll_y:
            table.scroll_to(y=scroll_y, animate=False, force=True)

    def _render_tasks(self) -> None:
        table = self.query_one("#tasks-table", DataTable)
        rows: list[tuple[str, ...]] = []
        keys: list[str] = []
        selected_row: int | None = None
        for index, item in enumerate(self._snapshot.tasks):
            task_id = str(item["task_id"])
            if task_id == self._selected_task_id:
                selected_row = index
            rows.append(
                (
                    _state_label(str(item.get("state", "UNKNOWN"))),
                    _compact_id(task_id),
                    str(item.get("project", "")),
                    str(item.get("name", "")),
                    str(item.get("attempt_count", 0)),
                    _short_time(item.get("updated_at")),
                )
            )
            keys.append(task_id)
        self._sync_table(table, "tasks", rows, keys, selected_row)

    def _render_workers(self) -> None:
        table = self.query_one("#workers-table", DataTable)
        available_ids = {str(item.get("worker_id", "")) for item in self._snapshot.workers}
        if self._selected_worker_id not in available_ids:
            self._selected_worker_id = (
                str(self._snapshot.workers[0].get("worker_id", ""))
                if self._snapshot.workers
                else None
            )
        rows: list[tuple[str, ...]] = []
        keys: list[str] = []
        selected_row: int | None = None
        for index, item in enumerate(self._snapshot.workers):
            worker_id = str(item.get("worker_id", ""))
            if worker_id == self._selected_worker_id:
                selected_row = index
            registration = _mapping(item.get("registration"))
            heartbeat = _mapping(item.get("heartbeat"))
            snapshot = _mapping(heartbeat.get("snapshot"))
            gpus = snapshot.get("gpus")
            gpu_items = gpus if isinstance(gpus, list) else []
            online_gpus = sum(bool(_mapping(gpu).get("available")) for gpu in gpu_items)
            active_tasks = item.get("active_tasks")
            task_items = active_tasks if isinstance(active_tasks, list) else []
            task_labels = [_worker_task_label(_mapping(task)) for task in task_items]
            control = _mapping(item.get("control"))
            desired_state = str(control.get("desired_state", "RUN"))
            rows.append(
                (
                    f"{_state_label(str(item.get('status', 'UNKNOWN')))} / {desired_state}",
                    _compact_id(worker_id),
                    str(registration.get("hostname", "")),
                    ", ".join(task_labels) or "-",
                    str(snapshot.get("cpu_available", "-")),
                    _format_mib(snapshot.get("ram_available_mib")),
                    f"{online_gpus}/{len(gpu_items)}" if gpu_items else "-",
                )
            )
            keys.append(worker_id)
        self._sync_table(table, "workers", rows, keys, selected_row)

    def _render_task_summary(self) -> None:
        widget = self.query_one("#task-summary", Static)
        task = self._task_detail
        if task is None:
            text = "No task selected"
        else:
            spec = _mapping(task.get("spec"))
            execution = _mapping(spec.get("execution"))
            state = _mapping(task.get("state_record"))
            argv = execution.get("argv")
            command = " ".join(str(part) for part in argv) if isinstance(argv, list) else ""
            lines = [
                f"{task.get('task_id')}  {_state_label(str(task.get('state', 'UNKNOWN')))}",
                f"{task.get('project', '')} / {task.get('name', '')}",
                f"cwd: {execution.get('cwd', '')}",
                f"cmd: {command}",
            ]
            failure = state.get("last_failure_reason")
            if failure:
                lines.append(f"failure: {failure} - {state.get('last_error', '')}")
            text = "\n".join(lines)
        if self._text_signatures.get("summary") == text:
            return
        self._text_signatures["summary"] = text
        widget.update(text)

    def _render_attempts(self) -> None:
        table = self.query_one("#attempts-table", DataTable)
        task = self._task_detail
        attempts = task.get("attempts") if task else []
        attempt_items = attempts if isinstance(attempts, list) else []
        selected_row: int | None = None
        options: list[tuple[str, str]] = []
        rows: list[tuple[str, ...]] = []
        keys: list[str] = []
        for index, raw_attempt in enumerate(attempt_items):
            attempt = _mapping(raw_attempt)
            attempt_id = str(attempt.get("attempt_id", ""))
            attempt_no = int(attempt.get("attempt_no", index + 1))
            options.append((f"#{attempt_no}  {_compact_id(attempt_id)}", attempt_id))
            if attempt_id == self._selected_attempt_id:
                selected_row = index
            resources = _mapping(attempt.get("assigned_resources"))
            gpu_ids = resources.get("gpu_uuids")
            rows.append(
                (
                    str(attempt_no),
                    _state_label(str(attempt.get("state", "UNKNOWN"))),
                    _compact_id(attempt_id),
                    _compact_id(str(attempt.get("worker_id", ""))),
                    str(len(gpu_ids)) if isinstance(gpu_ids, list) else "0",
                    _display_none(attempt.get("exit_code")),
                    str(attempt.get("failure_reason") or ""),
                )
            )
            keys.append(attempt_id)
        self._sync_table(table, "attempts", rows, keys, selected_row)
        if self._text_signatures.get("attempt-options") == options:
            return
        self._text_signatures["attempt-options"] = list(options)
        selector = self.query_one("#attempt-select", Select)
        with selector.prevent(Select.Changed):
            selector.set_options(options or [("No attempts", "none")])
            selector.value = self._selected_attempt_id or "none"

    def _render_log(self, log: dict[str, Any] | None) -> None:
        view = self.query_one("#log-view", RichLog)
        path = self.query_one("#log-path", Static)
        if log is None or not log.get("attempt_id"):
            path_text = "No log selected"
            data = "No log is available for the selected task and attempt."
        else:
            path_text = str(log.get("path", ""))
            raw = str(log.get("data", ""))
            data = raw.rstrip("\n") if raw else "Log is empty."
        signature = (path_text, data)
        if self._text_signatures.get("log") == signature:
            return
        self._text_signatures["log"] = signature
        follow_tail = view.is_vertical_scroll_end
        scroll_y = view.scroll_offset.y
        path.update(path_text)
        view.clear()
        view.write(data)
        if not follow_tail and scroll_y:
            view.scroll_to(y=scroll_y, animate=False, force=True)

    def _render_status(self) -> None:
        online = sum(
            item.get("status") in {"ONLINE", "DRAINING"}
            for item in self._snapshot.workers
        )
        if self._last_error:
            text = f"Queue unavailable | {self._root} | retrying: {self._last_error}"
        else:
            text = (
                f"Queue: {self._root} | {len(self._snapshot.tasks)} tasks | "
                f"{online}/{len(self._snapshot.workers)} workers online | {self._last_action}"
            )
        if self._text_signatures.get("status") == text:
            return
        self._text_signatures["status"] = text
        self.query_one("#queue-status", Static).update(text)

    def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
        if event.data_table.id == "tasks-table":
            self._select_task(str(event.row_key.value))
        elif event.data_table.id == "workers-table":
            self._selected_worker_id = str(event.row_key.value)
        elif event.data_table.id == "attempts-table":
            self._select_attempt(str(event.row_key.value))

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        if event.data_table.id == "tasks-table":
            self._select_task(str(event.row_key.value))
            self.action_show_attempts()
        elif event.data_table.id == "attempts-table":
            self._select_attempt(str(event.row_key.value))
            self.action_show_logs()

    def on_select_changed(self, event: Select.Changed) -> None:
        if event.select.id == "attempt-select" and isinstance(event.value, str):
            if event.value not in {"none", "latest"}:
                self._select_attempt(event.value)
        elif event.select.id == "log-stream" and isinstance(event.value, str):
            self._selected_stream = _validate_stream(event.value)
            self._load_selected_task()

    def _select_task(self, task_id: str) -> None:
        if not task_id or task_id == self._selected_task_id:
            return
        self._selected_task_id = task_id
        self._selected_attempt_id = None
        self._load_selected_task()

    def _select_attempt(self, attempt_id: str) -> None:
        if not attempt_id or attempt_id == self._selected_attempt_id:
            return
        self._selected_attempt_id = attempt_id
        self._load_selected_task()

    def action_show_tasks(self) -> None:
        self._show_tab("tasks")

    def action_show_workers(self) -> None:
        self._show_tab("workers")

    def action_show_attempts(self) -> None:
        self._show_tab("attempts")

    def action_show_logs(self) -> None:
        self._show_tab("logs")

    def _show_tab(self, name: str) -> None:
        self.query_one("#main-tabs", TabbedContent).active = f"{name}-tab"

    def action_previous_attempt(self) -> None:
        self._cycle_attempt(-1)

    def action_next_attempt(self) -> None:
        self._cycle_attempt(1)

    def _cycle_attempt(self, offset: int) -> None:
        task = self._task_detail or {}
        attempts = task.get("attempts")
        ids = [str(_mapping(item).get("attempt_id", "")) for item in attempts or []]
        if not ids:
            return
        try:
            current = ids.index(self._selected_attempt_id or "")
        except ValueError:
            current = len(ids) - 1
        self._select_attempt(ids[(current + offset) % len(ids)])

    def action_confirm_cancel(self) -> None:
        task = self._task_detail
        if task is None:
            self._set_action("Select a task before cancelling")
            return
        state = TaskState(str(task["state"]))
        if state in {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED}:
            self._set_action(f"Task is already {state.value}")
            return
        task_id = str(task["task_id"])
        self.push_screen(
            ConfirmationScreen(
                f"Cancel task {task_id}? A running process will receive the configured "
                "termination sequence.",
                confirm_label="Cancel task",
            ),
            callback=lambda confirmed: self._after_confirmation(
                confirmed,
                lambda: self._cancel_task(task_id),
            ),
        )

    def action_submit_task(self) -> None:
        self.push_screen(
            SubmitTaskScreen(default_cwd=Path.cwd()),
            callback=self._submit_from_screen,
        )

    def _submit_from_screen(self, spec: TaskSpec | None) -> None:
        if spec is not None:
            self._submit_task(spec)

    @work(thread=True, exclusive=True, group="task-action")
    def _submit_task(self, spec: TaskSpec) -> None:
        try:
            task = self._queue.submit(spec, actor="tui")
            self.call_from_thread(
                self._submitted_task,
                str(task["task_id"]),
            )
        except Exception as exc:
            self.call_from_thread(self._record_error, exc)

    def _submitted_task(self, task_id: str) -> None:
        self._selected_task_id = task_id
        self._selected_attempt_id = None
        self._last_action = f"Task submitted: {task_id}"
        self.action_refresh()

    def action_drain_worker(self) -> None:
        self._set_worker_control("DRAIN")

    def action_run_worker(self) -> None:
        self._set_worker_control("RUN")

    def action_confirm_stop_worker(self) -> None:
        worker_id = self._selected_worker_id
        if worker_id is None:
            self._set_action("Select a worker before stopping")
            return
        self.push_screen(
            ConfirmationScreen(
                f"Stop worker {worker_id}? Active attempts will follow the Agent shutdown "
                "and retry policy.",
                confirm_label="Stop worker",
            ),
            callback=lambda confirmed: self._after_confirmation(
                confirmed,
                lambda: self._set_worker_control("STOP"),
            ),
        )

    @work(thread=True, exclusive=True, group="worker-action")
    def _set_worker_control(self, state: str) -> None:
        worker_id = self._selected_worker_id
        if worker_id is None:
            self.call_from_thread(self._set_action, "Select a worker first")
            return
        try:
            control = self._worker_registry.set_control(
                worker_id,
                state,
                actor="tui",
                reason="Requested from TUI",
            )
            self.call_from_thread(
                self._action_completed,
                f"Worker {worker_id}: {control.desired_state}",
            )
        except Exception as exc:
            self.call_from_thread(self._record_error, exc)

    def action_confirm_retry(self) -> None:
        task = self._task_detail
        if task is None:
            self._set_action("Select a task before retrying")
            return
        state = TaskState(str(task["state"]))
        if state not in {TaskState.FAILED, TaskState.CANCELLED}:
            self._set_action(
                f"Only FAILED or CANCELLED tasks can be retried; task is {state.value}"
            )
            return
        task_id = str(task["task_id"])
        self.push_screen(
            ConfirmationScreen(
                f"Retry task {task_id}? The task will return to the shared queue.",
                confirm_label="Retry task",
            ),
            callback=lambda confirmed: self._after_confirmation(
                confirmed,
                lambda: self._retry_task(task_id),
            ),
        )

    def _after_confirmation(
        self,
        confirmed: bool | None,
        operation: Callable[[], object],
    ) -> None:
        if confirmed:
            operation()

    @work(thread=True, exclusive=True, group="task-action")
    def _cancel_task(self, task_id: str) -> None:
        try:
            task = self._queue.cancel_task(task_id, reason="Cancelled from TUI", actor="tui")
            self.call_from_thread(self._action_completed, f"Cancel requested: {task['state']}")
        except Exception as exc:
            self.call_from_thread(self._record_error, exc)

    @work(thread=True, exclusive=True, group="task-action")
    def _retry_task(self, task_id: str) -> None:
        try:
            task = self._queue.retry_task(task_id, actor="tui")
            self.call_from_thread(self._action_completed, f"Task retried: {task['state']}")
        except Exception as exc:
            self.call_from_thread(self._record_error, exc)

    def _action_completed(self, message: str) -> None:
        self._last_action = message
        self.action_refresh()

    def _set_action(self, message: str) -> None:
        self._last_action = message
        self._render_status()


def _resolve_attempt_id(task: Mapping[str, Any], requested: str | None) -> str | None:
    attempts = task.get("attempts")
    if not isinstance(attempts, list) or not attempts:
        return None
    ids = [str(_mapping(item).get("attempt_id", "")) for item in attempts]
    return requested if requested in ids else ids[-1]


def _mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _compact_id(value: str, *, width: int = 20) -> str:
    if len(value) <= width:
        return value
    edge = (width - 1) // 2
    return f"{value[:edge]}...{value[-edge:]}"


def _worker_task_label(task: Mapping[str, Any]) -> str:
    task_id = _compact_id(str(task.get("task_id", "")), width=12)
    return f"{task.get('task_name', '')} ({task_id})"


def _short_time(value: object) -> str:
    text = str(value or "")
    if "T" in text:
        return text.split("T", maxsplit=1)[1].removesuffix("Z").split("+", maxsplit=1)[0]
    return text


def _format_mib(value: object) -> str:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return "-"
    return f"{value / 1024:.1f}GiB" if value >= 1024 else f"{value:.0f}MiB"


def _display_none(value: object) -> str:
    return "-" if value is None else str(value)


def _state_label(value: str) -> str:
    return value.replace("_", " ")


def _validate_stream(value: str) -> LogStream:
    if value == "stdout":
        return "stdout"
    if value == "stderr":
        return "stderr"
    if value == "agent":
        return "agent"
    raise ValueError(f"invalid log stream: {value}")
