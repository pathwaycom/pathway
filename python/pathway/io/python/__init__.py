# Copyright © 2026 Pathway
import ast
import inspect
import json
import queue
import textwrap
import threading
import time
import warnings
from abc import ABC, abstractmethod
from functools import cached_property
from queue import Queue
from typing import Any, Callable, Iterable, Literal, final

import pandas as pd

from pathway.internals import Table, api, datasource
from pathway.internals.api import Pointer, PythonConnectorEventType, SessionType
from pathway.internals.expression import ColumnReference
from pathway.internals.runtime_type_check import check_arg_types
from pathway.internals.schema import Schema
from pathway.internals.table_io import table_from_datasource
from pathway.internals.table_subscription import subscribe
from pathway.internals.trace import trace_user_frame
from pathway.io._utils import (
    MetadataSchema,
    PlaintextDataSchema,
    RawDataSchema,
    _get_unique_name,
    assert_schema_not_none,
    get_data_format_type,
    read_schema,
)

SUPPORTED_INPUT_FORMATS: set[str] = {
    "json",
    "raw",
    "binary",
}

COMMIT_LITERAL = "*COMMIT*"
ENABLE_COMMITS_LITERAL = "*ENABLE_COMMITS*"
DISABLE_COMMITS_LITERAL = "*DISABLE_COMMITS*"
FINISH_LITERAL = "*FINISH*"

PW_SPECIAL_OFFSET_KEY = "_pw_offset"


class ConnectorSubject(ABC):
    """An abstract class allowing to create custom python input connectors. Use with
    :py:func:`~pathway.io.python.read`.

    Custom python connector can be created by extending this class and implementing
    :py:meth:`run` function responsible for filling the buffer with data.
    This function will be started by pathway engine in a separate thread. When
    the :py:meth:`run` function terminates, the connector will be considered finished
    and pathway won't wait for new messages from it.

    In order to send a message :py:meth:`next` method can be used.

    By default the subject runs a **native** session: every ``next`` call is an
    insertion of a new row, and sending two rows with the same primary key is an
    error. A subject that periodically re-reads an external source and re-sends
    everything it sees - the typical shape of a polling connector - should be
    constructed with ``session_type="upsert"`` instead: a row sent with an
    already-present primary key then **replaces** the previous row, and
    :py:meth:`delete` removes a row. Upsert sessions require the schema passed
    to :py:func:`~pathway.io.python.read` to define a primary key.

    If the subject won't delete records, set the class property ``deletions_enabled``
    to ``False`` as it may help to improve the performance.

    **Note**: If the ``read`` method is called with this subject and ``max_backlog_size``
    is set, many method calls may block when the number of events waiting to be processed
    reaches ``max_backlog_size``. They will resume only after the queue size drops below
    the limit.
    """

    _buffer: Queue
    _thread: threading.Thread | None
    _exception: BaseException | None
    _already_used: bool
    _pw_format: str
    _datasource_name: str

    def __init__(
        self,
        datasource_name: str = "python",
        *,
        session_type: Literal["native", "upsert"] = "native",
    ) -> None:
        self._buffer = Queue()
        self._thread = None
        self._exception = None
        self._already_used = False
        self._started = False
        self._datasource_name = datasource_name
        match session_type:
            case "native":
                self._session_type_value = SessionType.NATIVE
            case "upsert":
                self._session_type_value = SessionType.UPSERT
            case _:
                raise ValueError(
                    f"invalid session_type {session_type!r}: "
                    "expected 'native' or 'upsert'"
                )

    @abstractmethod
    def run(self) -> None: ...

    @final
    def seek(self, state: bytes) -> None:
        """Called by Rust core on start to resume reading from the last stopping point."""
        assert not self._started
        self._seek(state)

    def _seek(self, state: bytes) -> None:
        """Connector-dependent logic to perform seek up to specific state."""
        pass

    def on_persisted_run(self) -> None:
        """
        This method is called by Rust core to notify that the state will be persisted in this run.
        """
        pass

    def on_stop(self) -> None:
        """Called after the end of the :py:meth:`run` function."""
        pass

    def _is_finite(self) -> bool:
        """
        Denotes if the connector terminates after the code inside run() routine
        is completed.
        """
        return True

    def next(self, **kwargs) -> None:
        """Sends a message to the engine.

        The arguments should be compatible with the schema passed to :py:func:`~pathway.io.python.read`.
        Values for all fields should be passed to this method unless they have a default value
        specified in the schema.

        Example:

        >>> import pathway as pw
        >>> import pandas as pd
        >>>
        >>> class InputSchema(pw.Schema):
        ...     a: pw.DateTimeNaive
        ...     b: bytes
        ...     c: int
        ...
        >>> class InputSubject(pw.io.python.ConnectorSubject):
        ...     def run(self):
        ...         self.next(a=pd.Timestamp("2021-03-21T18:34:12"), b="abc".encode(), c=3)
        ...         self.next(a=pd.Timestamp("2022-04-01T11:12:12"), b="def".encode(), c=42)
        ...
        >>> t = pw.io.python.read(InputSubject(), schema=InputSchema)
        >>> pw.debug.compute_and_print(t, include_id=False)
        a                   | b      | c
        2021-03-21 18:34:12 | b'abc' | 3
        2022-04-01 11:12:12 | b'def' | 42
        """
        self._add_inner(None, kwargs)

    def next_json(self, message: dict) -> None:
        """Sends a message.

        Args:
            message: Dict representing json.
        """
        if self._pw_format != "json":
            warnings.warn(
                f"Using `next_json` when format is {self._pw_format!r} is deprecated. Please use `next` instead.",
                DeprecationWarning,
            )
        self._add(
            None, json.dumps(message, ensure_ascii=False).encode(encoding="utf-8")
        )

    def next_str(self, message: str) -> None:
        """Sends a message.

        Args:
            message: a message represented as a string.
        """
        if self._pw_format != "raw":
            warnings.warn(
                f"Using `next_str` when format is {self._pw_format!r} is deprecated. Please use `next` instead.",
                DeprecationWarning,
            )
        self._add(None, message.encode(encoding="utf-8"))

    def next_bytes(self, message: bytes) -> None:
        """Sends a message.

        Args:
            message: a message represented as bytes.
        """
        if self._pw_format != "binary":
            warnings.warn(
                f"Using `next_bytes` when format is {self._pw_format!r} is deprecated. Please use `next` instead.",
                DeprecationWarning,
            )
        self._add(None, message)

    def commit(self) -> None:
        """Sends a commit message."""
        self._send_special_message(COMMIT_LITERAL)

    def delete(self, **kwargs) -> None:
        """Deletes a row previously sent with :py:meth:`next`.

        The arguments should carry the same values as the row being deleted -
        in particular the primary key columns, from which the row's identity
        is derived. Requires deletions to be possible for this subject: either
        construct it with ``session_type="upsert"``, or make sure the row
        being deleted was inserted exactly once (the ``"native"`` session
        applies the deletion as an exact retraction).

        Example:

        >>> import pathway as pw
        >>> class InputSchema(pw.Schema):
        ...     key: int = pw.column_definition(primary_key=True)
        ...     value: str
        ...
        >>> class InputSubject(pw.io.python.ConnectorSubject):
        ...     def __init__(self):
        ...         super().__init__(session_type="upsert")
        ...     def run(self):
        ...         self.next(key=1, value="one")
        ...         self.next(key=2, value="two")
        ...         self.delete(key=1, value="one")
        ...
        >>> t = pw.io.python.read(InputSubject(), schema=InputSchema)
        >>> pw.debug.compute_and_print(t, include_id=False)
        key | value
        2   | two
        """
        self._remove_inner(None, kwargs)

    def _enable_commits(self) -> None:
        """Enables autocommits."""
        self._send_special_message(ENABLE_COMMITS_LITERAL)

    def _disable_commits(self) -> None:
        """Disables autocommits. Useful if you want to have a few messages in the same batch."""
        self._send_special_message(DISABLE_COMMITS_LITERAL)

    def _report_offset(self, offset) -> None:
        self._buffer.put(
            (
                PythonConnectorEventType.EXTERNAL_OFFSET,
                None,
                {PW_SPECIAL_OFFSET_KEY: offset},
            )
        )

    def close(self) -> None:
        """Sends a sentinel message.

        Should be called to indicate that no new messages will be sent.
        """
        self._send_special_message(FINISH_LITERAL)

    def _send_special_message(self, msg: str) -> None:
        self._buffer.put((PythonConnectorEventType.INSERT, None, {"_pw_special": msg}))

    def start(self) -> None:
        """Runs a separate thread with function feeding data into buffer.

        Should not be called directly.
        """

        def target():
            try:
                self.run()
            except BaseException as e:
                self._exception = e
            finally:
                if self._is_finite() or self._exception is not None:
                    self.on_stop()
                    self.close()

        self._started = True
        self._thread = threading.Thread(target=target)
        self._thread.start()

    def end(self) -> None:
        """Joins a thread running :py:meth:`run`.

        Should not be called directly.
        """
        assert self._thread is not None
        self._thread.join()
        if self._exception is not None:
            raise self._exception

    def _add(
        self, key: Pointer | None, message: bytes, metadata: bytes | None = None
    ) -> None:
        self._add_inner(key, self._get_values_dict(message, metadata))

    def _get_values_dict(
        self, message: bytes, metadata: bytes | None
    ) -> dict[str, Any]:
        match self._pw_format:
            case "json":
                values = json.loads(message.decode(encoding="utf-8"))
            case "raw":
                values = {"data": message.decode(encoding="utf-8")}
            case _:
                assert self._pw_format == "binary"
                values = {"data": message}
        if metadata is not None:
            values["_metadata"] = json.loads(metadata.decode(encoding="utf-8"))
        return values

    def _add_inner(self, key: Pointer | None, values: dict[str, Any]) -> None:
        if self._session_type == SessionType.NATIVE:
            self._buffer.put((PythonConnectorEventType.INSERT, key, values))
        elif self._session_type == SessionType.UPSERT:
            if not self._deletions_enabled:
                raise ValueError(
                    f"Trying to modify a row in {type(self)} but deletions_enabled is set to False."
                )
            self._buffer.put((PythonConnectorEventType.INSERT, key, values))
        else:
            raise NotImplementedError(f"session type {self._session_type} not handled")

    def _remove(
        self, key: Pointer, message: bytes, metadata: bytes | None = None
    ) -> None:
        self._remove_inner(key, self._get_values_dict(message, metadata))

    def _remove_inner(self, key: Pointer | None, values: dict[str, Any]) -> None:
        if not self._deletions_enabled:
            raise ValueError(
                f"Trying to delete a row in {type(self)} but deletions_enabled is set to False."
            )
        self._buffer.put((PythonConnectorEventType.DELETE, key, values))

    def _read(self) -> Any:
        """Allows to retrieve data from a buffer.

        Should not be called directly.
        """
        return self._buffer.get()

    def _interrupt_read(self) -> None:
        """Wakes up a pending :py:meth:`_read`, which then returns ``None``.

        Called by the engine when the computation is stopped before the subject
        has finished (e.g. on SIGTERM), so that the engine's reader thread can
        exit before ``pw.run`` returns. Should not be called directly.
        """
        try:
            self._buffer.put_nowait(None)
        except queue.Full:
            pass  # a full buffer does not block `_read`

    def _is_internal(self) -> bool:
        """
        The Python connector is internal in case it is used to implement an internal
        The Pathway Live Data Framework feature rather than to read the data from an external source.

        We need this distinction, because internal usages don't read user data and
        aren't a part of the external perimeter, which is currently persisted. Therefore
        we need to tell the engine not to require name from such connectors
        and not to store the snapshot of its inputs.
        """
        return False

    def _set_max_backlog_size(self, max_backlog_size: int):
        assert (
            not self._started
        ), "Attempted to set max backlog size, but the connector has already started"
        self._buffer = Queue(max_backlog_size)

    @property
    def _with_metadata(self) -> bool:
        return False

    @property
    def _session_type(self) -> SessionType:
        # subclasses may override this property; the attribute may be absent
        # if a subclass replaced __init__ without delegating to this class
        return getattr(self, "_session_type_value", SessionType.NATIVE)

    @cached_property
    def _deletions_enabled(self) -> bool:
        return self._session_type == SessionType.UPSERT or _are_deletions_reachable(
            self
        )


def _create_python_datasource(
    subject: ConnectorSubject,
    *,
    schema: type[Schema],
    autocommit_duration_ms: int | None = 1500,
    name: str | None = None,
    max_backlog_size: int | None = None,
    _stacklevel: int = 1,
    **kwargs,
) -> datasource.GenericDataSource:
    schema, api_schema = read_schema(schema)
    # Only the public constructor path is validated: rows sent with `next` /
    # `delete` carry no explicit key, so their identity must come from the
    # schema's primary key. Subjects that override the `_session_type`
    # property (the internal connectors) pass explicit keys instead and work
    # without one.
    if (
        getattr(subject, "_session_type_value", SessionType.NATIVE)
        == SessionType.UPSERT
        and not schema.primary_key_columns()
    ):
        raise ValueError(
            "session_type='upsert' requires a schema with at least one "
            "primary_key column: upserts replace the previous row with the "
            "same primary key, so without one every entry would get an "
            "autogenerated, unique key and nothing would ever be replaced."
        )
    data_format = api.DataFormat(
        **api_schema,
        format_type="transparent",
        session_type=subject._session_type,
    )
    if max_backlog_size is not None:
        subject._set_max_backlog_size(max_backlog_size)
    data_storage = api.DataStorage(
        storage_type="python",
        python_subject=api.PythonSubject(
            start=subject.start,
            seek=subject.seek,
            on_persisted_run=subject.on_persisted_run,
            read=subject._read,
            end=subject.end,
            interrupt_read=subject._interrupt_read,
            is_internal=subject._is_internal(),
            deletions_enabled=subject._deletions_enabled,
        ),
    )
    data_source_options = datasource.DataSourceOptions(
        commit_duration_ms=autocommit_duration_ms,
        max_backlog_size=max_backlog_size,
        unique_name=_get_unique_name(name, kwargs, stacklevel=_stacklevel + 1),
    )
    return datasource.GenericDataSource(
        datastorage=data_storage,
        dataformat=data_format,
        data_source_options=data_source_options,
        schema=schema,
        datasource_name=subject._datasource_name,
        append_only=not subject._deletions_enabled,
    )


def _are_deletions_reachable(subject) -> bool:
    """
    Heuristically detect, if the Python connector uses deletions. It may still have
    false-negatives, but should suffice for the most common cases.

    If the user wants to override the behavior, it's still possible with a manual
    override of ``_deletions_enabled`` method.

    Limitations:
    - Only detects direct calls: self._buffer.put((PythonConnectorEventType.DELETE, ...))
    - May miss aliased or dynamic calls
    - Attributes are resolved statically, so a method reached through a property is
      not followed
    - Returns False on parsing errors
    """

    if not hasattr(subject, "run") or not callable(subject.run):
        return False

    class BufferPutDeleteVisitor(ast.NodeVisitor):
        SELF_IDENTIFIER: str = "self"
        BUFFER_NAME: str = "_buffer"
        PUT_METHOD_NAME: str = "put"

        def __init__(self):
            self.calls = set()
            self.uses_removal_api = False

        def visit_Call(self, node: ast.Call):
            if self._is_deletion_put(node):
                self.uses_removal_api = True
                return

            if (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == self.SELF_IDENTIFIER
            ):
                self.calls.add(node.func.attr)

            self.generic_visit(node)

        def _is_deletion_put(self, node: ast.Call) -> bool:
            try:
                # self._buffer.put(...)
                if not (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == self.PUT_METHOD_NAME
                ):
                    return False

                buf = node.func.value
                if not (
                    isinstance(buf, ast.Attribute)
                    and isinstance(buf.value, ast.Name)
                    and buf.value.id == self.SELF_IDENTIFIER
                    and buf.attr == self.BUFFER_NAME
                ):
                    return False

                # args[0] exists and is a tuple
                if not node.args:
                    return False

                first = node.args[0]
                if not isinstance(first, ast.Tuple) or not first.elts:
                    return False

                # first element == PythonConnectorEventType.DELETE
                elt = first.elts[0]
                if not isinstance(elt, ast.Attribute):
                    return False

                if isinstance(elt.value, ast.Name):
                    maybe_enum_name = elt.value.id
                elif isinstance(elt.value, ast.Attribute):
                    maybe_enum_name = elt.value.attr
                else:
                    return False
                maybe_enum_variant = elt.attr

                return (
                    maybe_enum_name == PythonConnectorEventType.__name__
                    and maybe_enum_variant == PythonConnectorEventType.DELETE.name
                )
            except (AttributeError, IndexError):
                return False

    def get_method_ast(method: Callable) -> ast.stmt | None:
        try:
            src = inspect.getsource(method)
            tree = ast.parse(textwrap.dedent(src))
            return tree.body[0] if tree.body else None
        except (OSError, TypeError, SyntaxError):
            return None

    def is_removal_api_found(
        method: Callable, class_methods: dict[str, Callable], visited: set[Callable]
    ) -> bool:
        if method in visited:
            return False

        visited.add(method)

        maybe_tree = get_method_ast(method)
        if maybe_tree is None:
            return False
        visitor = BufferPutDeleteVisitor()
        visitor.visit(maybe_tree)

        if visitor.uses_removal_api:
            return True

        for name in visitor.calls:
            if name in class_methods:
                if is_removal_api_found(class_methods[name], class_methods, visited):
                    return True

        return False

    methods = {}
    for name in dir(subject):
        if name == "_deletions_enabled":
            continue
        try:
            # The attribute is resolved statically on purpose: a plain ``getattr``
            # evaluates properties, and a connector's property may well perform I/O.
            # The SharePoint subject, for instance, authenticates against the site
            # and queries it in ``_context``, so a plain ``getattr`` turned this
            # inspection into a network round trip that ran while the computation
            # graph was still being built - outside of any of the connector's own
            # error handling. Inspecting a subject must have no side effects.
            subject_method = inspect.getattr_static(subject, name)
            if callable(subject_method):
                methods[name] = subject_method
        except AttributeError:
            continue

    return is_removal_api_found(
        inspect.getattr_static(subject, "run"), methods, visited=set()
    )


@check_arg_types
@trace_user_frame
def read(
    subject: ConnectorSubject,
    *,
    schema: type[Schema] | None = None,
    format: Literal["json", "raw", "binary"] | None = None,
    autocommit_duration_ms: int | None = 1500,
    debug_data=None,
    name: str | None = None,
    max_backlog_size: int | None = None,
    _stacklevel: int = 1,
    **kwargs,
) -> Table:
    """Reads a table from a ConnectorSubject.

    Args:
        subject: An instance of a :py:class:`~pathway.python.ConnectorSubject`.
        schema: Schema of the resulting table. Nested ``pw.Schema`` annotations
            validate JSON-compatible objects and provide typed field access.
            Encoded leaves use JSON representations, such as base64 for bytes.
            Missing fields require defaults; explicit nulls never select defaults.
            See the `schema guide </developers/user-guide/connect/schema/#nested-json-schemas-and-field-access>`_ .
        format: Deprecated. Pass values of proper types to ``subject``'s ``next`` instead.
            Format of the data produced by a subject, "json", "raw" or "binary". In case of
            a "raw"/"binary" format, table with single "data" column will be produced.
        debug_data: Static data replacing original one when debug mode is active.
        autocommit_duration_ms: the maximum time between two commits. Every
            autocommit_duration_ms milliseconds, the updates received by the connector are
            committed and pushed into Pathway Live Data Framework's computation graph
        name: A unique name for the connector. If provided, this name will be used in
            logs and monitoring dashboards. Additionally, if persistence is enabled, it
            will be used as the name for the snapshot that stores the connector's progress.
        max_backlog_size: Limit on the number of entries read from the input source and kept
            in processing at any moment. Reading pauses when the limit is reached and resumes
            as processing of some entries completes. Useful with large sources that
            emit an initial burst of data to avoid memory spikes. **Note**: The ``next``,
            ``next_json``, ``next_str``, and ``next_bytes`` methods of ``subject`` will
            block when the internal queue holding events before they are sent to the
            processing reaches ``max_backlog_size``. These methods will resume only when
            the queue size drops below this limit.

    Returns:
        Table: The table read.

    Example:

    >>> import pathway as pw
    >>> from pathway.io.python import ConnectorSubject
    >>>
    >>> class MySchema(pw.Schema):
    ...     a: int
    ...     b: str
    ...
    >>>
    >>> class MySubject(ConnectorSubject):
    ...     def run(self) -> None:
    ...         for i in range(4):
    ...             self.next(a=i, b=f"x{i}")
    ...     @property
    ...     def _deletions_enabled(self) -> bool:
    ...         return False
    ...
    >>>
    >>> s = MySubject()
    >>>
    >>> table = pw.io.python.read(s, schema=MySchema)
    >>> pw.debug.compute_and_print(table, include_id=False)
    a | b
    0 | x0
    1 | x1
    2 | x2
    3 | x3

    A nested object keeps its JSON container and exposes typed leaves:

    >>> class Payload(pw.Schema):
    ...     price: float
    ...     content: bytes
    ...     currency: str = pw.column_definition(default_value="USD")
    >>> class NestedInput(pw.Schema):
    ...     payload: Payload
    >>> class NestedSubject(pw.io.python.ConnectorSubject):
    ...     def run(self):
    ...         self.next(payload={"price": 12.5, "content": "AQI="})
    >>> records = pw.io.python.read(NestedSubject(), schema=NestedInput)
    >>> result = records.select(
    ...     price=records.payload.price,
    ...     content=records.payload.content,
    ...     currency=records.payload.currency,
    ... )

    ``result.content`` is bytes; ``records.payload`` remains ``pw.Json``.
    Invalid nested values become error values with a full field path; use
    ``records.remove_errors()`` to discard affected rows.
    """

    if format is None:
        format = "json"  # previous default
    else:
        warnings.warn(
            "Setting `format` in Python connector is deprecated."
            + " Please just pass values of proper types to the `next` method.",
            DeprecationWarning,
        )

    if subject._already_used:
        raise ValueError(
            "You can't use the same ConnectorSubject object in more than one Python connector."
            + "If you want to use the same ConnectorSubject twice, create two separate objects of this class."
        )
    subject._already_used = True
    subject._pw_format = format

    data_format_type = get_data_format_type(format, SUPPORTED_INPUT_FORMATS)

    if data_format_type == "identity":
        if format == "binary":
            schema = RawDataSchema
        else:
            schema = PlaintextDataSchema
        if subject._with_metadata is True:
            schema |= MetadataSchema

    schema = assert_schema_not_none(schema, data_format_type)
    return table_from_datasource(
        _create_python_datasource(
            subject,
            schema=schema,
            autocommit_duration_ms=autocommit_duration_ms,
            name=name,
            max_backlog_size=max_backlog_size,
            _stacklevel=_stacklevel + 5,
            **kwargs,
        ),
        debug_datasource=datasource.debug_datasource(debug_data),
    )


class InteractiveCsvPlayer(ConnectorSubject):
    q: queue.Queue

    def __init__(self, csv_file="") -> None:
        super().__init__()

        import panel as pn
        from IPython.display import display

        self.q = queue.Queue()

        self.df = pd.read_csv(csv_file)

        state = pn.widgets.Spinner(value=0, width=0)
        int_slider = pn.widgets.IntSlider(
            name="Row position in csv",
            start=0,
            end=len(self.df),
            step=1,
            value=0,
            disabled=True,
        )
        int_slider.jscallback(
            value="""
        if (int_slider.value < state.value)
        int_slider.value = state.value
        """,
            args={"int_slider": int_slider, "state": state},
        )

        def updatecallback(target, event):
            if event.new > event.old:
                target.value = event.new
                self.q.put_nowait(target.value)

        int_slider.link(state, callbacks={"value": updatecallback})

        self.state = state
        self.int_slider = int_slider
        display(pn.Row(state, int_slider, f"{len(self.df)} rows in csv"))

    def run(self):
        last_streamed_idx = -1
        while True:
            try:
                new_pos = self.q.get()
                for i in range(last_streamed_idx + 1, new_pos):
                    self.next_json(self.df.iloc[i].to_dict())
                last_streamed_idx = new_pos - 1
                if new_pos == len(self.df):
                    break
            except queue.Empty:
                pass
            time.sleep(0.1)
        self.close()

    def on_stop(self) -> None:
        self.int_slider.disabled = True


class _BaseConnectorObserver:
    def on_time_end(self, time: int) -> None:
        """
        Called when a processing time is closed.

        Args:
            time: The finished processing time.
        """
        pass

    def on_end(self) -> None:
        """
        Called when the stream of changes ends.
        """
        pass


class ConnectorObserver(_BaseConnectorObserver, ABC):
    """An abstract class for creating custom Python writers.
    At least ``on_change`` method must be implemented.
    Use with :py:func:`~pathway.io.python.write`.
    """

    @abstractmethod
    def on_change(
        self, key: Pointer, row: dict[str, Any], time: int, is_addition: bool
    ) -> None:
        """
        Called on every change in the table. It is called on table entries in order of increasing processing
        time. For entries with the same processing time (the same batch) the method can be called in any
        order. The function must accept:

        Args:
            key: the key of the changed row;
            row: the changed row as a dict mapping from the field name to the value;
            time: the processing time of the modification, also can be referred as minibatch ID of the change;
            is_addition: boolean value, equals to true if the row is inserted into the
                table, false otherwise. Please note that update is basically two operations: the
                deletion of the old value and the insertion of a new value, which happen within a single
                batch;
        """
        ...


class AsyncConnectorObserver(_BaseConnectorObserver, ABC):
    """An abstract class for creating custom Python async writers.
    At least ``on_change`` method must be implemented.
    Use with :py:func:`~pathway.io.python.write`.
    """

    @abstractmethod
    async def on_change(
        self, key: Pointer, row: dict[str, Any], time: int, is_addition: bool
    ) -> None:
        """
        Called on every change in the table. It is called on table entries in order of increasing processing
        time. For entries with the same processing time (the same batch) the method can be called in any
        order. The function must accept:

        Args:
            key: the key of the changed row;
            row: the changed row as a dict mapping from the field name to the value;
            time: the processing time of the modification, also can be referred as minibatch ID of the change;
            is_addition: boolean value, equals to true if the row is inserted into the
                table, false otherwise. Please note that update is basically two operations: the
                deletion of the old value and the insertion of a new value, which happen within a single
                batch;
        """
        ...


@check_arg_types
@trace_user_frame
def write(
    table: Table,
    observer: ConnectorObserver | AsyncConnectorObserver,
    *,
    name: str | None = None,
    sort_by: Iterable[ColumnReference] | None = None,
):
    """Writes stream of changes from a table to a Python observer.

    Args:
        table: The table to write.
        observer: An instance of a :py:class:`~pathway.io.python.ConnectorObserver`.
        name: A unique name for the writer. If provided, this name will be used in
            logs and monitoring dashboards. Additionally, if persistence is enabled, it
            will be used as the name for the snapshot that stores the writer's progress.
        sort_by: If specified, the output will be sorted in ascending order based on the
            values of the given columns within each minibatch. When multiple columns are provided,
            the corresponding value tuples will be compared lexicographically.

    Example:

    >>> from pathway.tests import utils  # NODOCS
    >>> utils.skip_on_multiple_workers()  # NODOCS
    >>> import pathway as pw
    ...
    >>> table = pw.debug.table_from_markdown('''
    ...      | pet  | owner   | age | __time__ | __diff__
    ...    1 | dog  | Alice   | 10  | 0        | 1
    ...    2 | cat  | Alice   | 8   | 2        | 1
    ...    3 | dog  | Bob     | 7   | 4        | 1
    ...    2 | cat  | Alice   | 8   | 6        | -1
    ... ''')
    ...
    >>> class Observer(pw.io.python.ConnectorObserver):
    ...     def on_change(self, key: pw.Pointer, row: dict, time: int, is_addition: bool):
    ...         print(f"{row}, {time}, {is_addition}")
    ...
    ...     def on_end(self):
    ...         print("End of stream.")
    ...
    >>> pw.io.python.write(table, Observer())
    >>> pw.run(monitoring_level=pw.MonitoringLevel.NONE)
    {'pet': 'dog', 'owner': 'Alice', 'age': 10}, 0, True
    {'pet': 'cat', 'owner': 'Alice', 'age': 8}, 2, True
    {'pet': 'dog', 'owner': 'Bob', 'age': 7}, 4, True
    {'pet': 'cat', 'owner': 'Alice', 'age': 8}, 6, False
    End of stream.
    """

    subscribe(
        table,
        skip_persisted_batch=True,
        on_change=observer.on_change,
        on_time_end=observer.on_time_end,
        on_end=observer.on_end,
        name=name,
        sort_by=sort_by,
    )
