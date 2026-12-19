"""Define the shared LandWeaver client/server wire contract.

Requests carry a message type and a parameter mapping; responses carry a
message type and request correlation ID where applicable. Request and response
classes validate and convert payloads to and from JSON-compatible mappings.
Cerberus schemas provide validation at the wire boundary. ClientProxy handles
socket transport, while PipelineOrchestrator interprets requests and emits
responses. Internal worker IPC packets are a separate contract.

The client configuration directory is a consistency assertion, not authority
to select arbitrary server-side files. Severity values describe job and server
lifecycle outcomes rather than an ordered numeric scale.
"""

from dataclasses import asdict, dataclass
from enum import IntEnum, StrEnum
from pathlib import Path
import re
import math
from typing import Any, Mapping

SERVER_CONFIG = "config/land_weaver_settings.yml"
SERVER_SOCKET_FILE = "/tmp/land_weaver.sock"

_CONFIG_FILENAME_PATTERN = r"^(?!\.{1,2}$)[a-zA-Z0-9_.-]+$"
_IDENTIFIER_PATTERN = r"^[a-zA-Z0-9_]+$"

_CONFIG_FILENAME_RE = re.compile(_CONFIG_FILENAME_PATTERN)
_IDENTIFIER_RE = re.compile(_IDENTIFIER_PATTERN)


class ClientMsgType(StrEnum):
    """Message types sent from the client to the server.

    Values are serialized in the top-level ``msg`` field and identify how the
    server should interpret the accompanying request payload.
    """

    RENDER_REQUEST = "render_request"
    REPORT_REQUEST = "report_request"


class ServerMsgType(StrEnum):
    """Message types sent from the  server to the client.

    Values are serialized in the top-level ``msg`` field and distinguish
    progress notifications, successful completion, and protocol error/status
    messages for a submitted job.
    """

    PROGRESS = "progress"
    COMPLETE = "complete"
    REPORT_COMPLETE = "report_complete"
    ERROR = "error"


class Severity(IntEnum):
    """Protocol status codes attached to server ``error`` messages.

    A severity tells the client both how the current render job should be
    treated and whether the server process remains usable afterward.  The
    numeric values are stable wire-protocol identifiers; they are not an
    ordered severity scale and must not be compared numerically.

    Unknown numeric values decode as :attr:`UNKNOWN` so a newer server can send
    an unfamiliar status without causing enum construction to fail.
    """

    UNKNOWN = -1  # Unrecognized severity code.
    FATAL = 0  # Unrecoverable server failure; server shuts down.
    CANCEL = 1  # Current job stops; server remains available.
    WARNING = 2  # Current job continues with warning text sent to client.
    REBUILD = 3  # Persistent resources are stale; server shuts down for rebuild.

    def __str__(self) -> str:
        return self.name

    @classmethod
    def _missing_(cls, value: object):
        return cls.UNKNOWN


def _validate_pixel_trace(target: Any) -> None:
    """Validate the optional trace target's canonical geographic payload."""
    if not isinstance(target, dict) or set(target) != {"latitude", "longitude"}:
        raise ValueError("pixel_trace requires exactly latitude and longitude.")
    for key, limit in (("latitude", 90), ("longitude", 180)):
        value = target[key]
        if (type(value) not in (int, float) or not -limit <= value <= limit
                or not math.isfinite(value)):
            raise ValueError(f"pixel_trace.{key} must be finite and within ±{limit}.")


def _check_pixel_trace(field, value, error) -> None:
    """Apply the same validation at the Cerberus wire boundary."""
    try:
        _validate_pixel_trace(value)
    except ValueError as exc:
        error(field, str(exc))


@dataclass(frozen=True, slots=True)
class RenderRequest:
    """Payload  for a client ``render_request`` message.

    The client sends these fields inside the message ``params`` object.

    ``config_file`` is the render config. it is deliberately a filename rather than a path. the client
    cannot select server-side files outside of the project directory.
    ``region`` identifies the render region
     ``output_suffix`` participates in the output filename contract. filename is {region}{output_suffix}.tif
    between client and server.
    ``render_fraction`` controls render size, 1.0 for full render, < 1.0 for a preview render.
    ``preview_center_vertical`` and ``preview_center_horizontal`` locate the center of the
    preview using normalized raster coordinates.

    Attributes:
        config_file: Render configuration filename available to the server.
        config_dir: Client configuration directory. This is ONLY for validation not selection.
        manifest_file: Optional build-manifest filename (never a path).
        render_fraction: Fraction of the full raster to render, in the range
            ``(0, 1]``. Values below one indicate a preview render.
        preview_center_vertical: Normalized vertical preview position from
            top (0.0) to bottom (1.0).
        preview_center_horizontal: Normalized horizontal preview position from
            left (0.0) to right (1.0).
        region: Identifier for the render region/output family.
        output_suffix: Identifier appended according to the output naming contract.
        pixel_trace: Optional WGS84 latitude/longitude target for a trace preview.
    """

    config_file: str
    config_dir: str  # Comparison only; never used to locate server resources.
    region: str
    output_suffix: str
    manifest_file: str | None = None  # Filename only; optional for standalone mode.
    render_fraction: float = 1.0
    preview_center_vertical: float = 0.5
    preview_center_horizontal: float = 0.5
    pixel_trace: dict[str, float] | None = None

    def __post_init__(self) -> None:
        """Validate request fields against the LandWeaver protocol contract.

        Raises:
            ValueError: If a filename, identifier, render_fraction, or preview
                coordinate is outside the range or syntax allowed by the protocol.
        """
        if (not isinstance(self.config_dir, str) or not self.config_dir
                or "\x00" in self.config_dir or "\n" in self.config_dir
                or "\r" in self.config_dir or not Path(self.config_dir).is_absolute()):
            raise ValueError("Render config_dir must be an absolute directory path.")

        if self.manifest_file is not None:
            if (not isinstance(self.manifest_file, str) or
                    not _CONFIG_FILENAME_RE.fullmatch(self.manifest_file)):
                raise ValueError(
                    "Render manifest_file must be a filename only (no directory or path).")

        if not isinstance(self.config_file, str) or not self.config_file:
            raise ValueError("Render config_file is required.")

        if Path(self.config_file).name != self.config_file:
            raise ValueError(
                f"Render config must be a filename only, not a path: '{self.config_file}'")

        if not _CONFIG_FILENAME_RE.fullmatch(self.config_file):
            raise ValueError(
                f"Render config filename contains unsupported characters: '{self.config_file}'")

        if not self.region or not _IDENTIFIER_RE.fullmatch(self.region):
            raise ValueError(f"Render region ('region') is invalid: '{self.region}'")

        if not self.output_suffix or not _IDENTIFIER_RE.fullmatch(self.output_suffix):
            raise ValueError(f"Render output suffix is invalid: '{self.output_suffix}'")

        if not 0.0 < self.render_fraction <= 1.0:
            raise ValueError(f"Render size must be greater than 0% and no more than 100%; "
                             f"got {self.render_fraction * 100:g}%.")

        if not 0.0 <= self.preview_center_vertical <= 1.0:
            raise ValueError(f"Preview vertical position must be between Top and Bottom "
                             f"(0.0–1.0); got {self.preview_center_vertical:g}.")

        if not 0.0 <= self.preview_center_horizontal <= 1.0:
            raise ValueError(f"Preview horizontal position must be between Left and Right "
                             f"(0.0–1.0); got {self.preview_center_horizontal:g}.")

        if self.pixel_trace is not None:
            _validate_pixel_trace(self.pixel_trace)
            object.__setattr__(self, "pixel_trace", dict(self.pixel_trace))

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON-compatible ``params`` mapping sent on the wire.

        Returns:
            Dictionary containing the validated render-request fields.
        """
        if self.pixel_trace is not None:
            _validate_pixel_trace(self.pixel_trace)
        payload = asdict(self)
        if self.pixel_trace is None:
            del payload["pixel_trace"]
        return payload

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "RenderRequest":
        """Decode and validate a ``render_request`` ``params`` mapping.

        This is the server-side construction path after the enclosing JSON message
        has been decoded.  Required string fields retain their protocol types; the
        numeric fields are converted to ``float`` before normal dataclass validation.

        Args:
            payload: Decoded JSON object from the request's ``params`` field.

        Returns:
            Validated render-request payload.

        Raises:
            ValueError: If a required field is missing, has an invalid protocol
                type, or fails :class:`RenderRequest` field validation.
        """
        try:
            config_dir = payload["config_dir"]
            config_file = payload["config_file"]
            render_fraction = payload["render_fraction"]
            preview_center_vertical = payload["preview_center_vertical"]
            preview_center_horizontal = payload["preview_center_horizontal"]
            region = payload["region"]
            output_suffix = payload["output_suffix"]
            manifest_file = payload.get("manifest_file")
            pixel_trace = payload.get("pixel_trace")
            if "pixel_trace" in payload and pixel_trace is None:
                raise ValueError("pixel_trace must be a dictionary when supplied.")
        except KeyError as exc:
            raise ValueError(
                f"Missing required field in RenderRequest params: '{exc.args[0]}'") from exc

        if not isinstance(config_dir, str):
            raise ValueError("RenderRequest 'config_dir' must be a string.")

        if manifest_file is not None and not isinstance(manifest_file, str):
            raise ValueError("RenderRequest 'manifest_file' must be a string or null.")

        if not isinstance(config_file, str):
            raise ValueError("RenderRequest 'config_file' must be a string.")

        if not isinstance(region, str):
            raise ValueError("RenderRequest 'region' must be a string.")

        if not isinstance(output_suffix, str):
            raise ValueError("RenderRequest 'output_suffix' must be a string.")

        try:
            return cls(
                config_file=config_file, config_dir=config_dir, manifest_file=manifest_file,
                render_fraction=float(render_fraction),
                       preview_center_vertical=float(preview_center_vertical),
                       preview_center_horizontal=float(preview_center_horizontal), region=region,
                       output_suffix=output_suffix, pixel_trace=pixel_trace, )
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid RenderRequest params: {exc}") from exc



@dataclass(frozen=True, slots=True)
class ReportRequest:
    """Identify a server-side render configuration for metadata reporting.

    The client directory is a consistency assertion, not an input-file selector.
    No raster parameters or manifest are needed for the initial protocol test.

    Args:
        config_file: Filename in the server's trusted ``config`` directory.
        config_dir: Absolute client configuration directory for comparison.
    """

    config_file: str
    config_dir: str

    def __post_init__(self) -> None:
        if not isinstance(self.config_file, str) or not _CONFIG_FILENAME_RE.fullmatch(self.config_file):
            raise ValueError("Report config_file must be a filename only.")
        if (not isinstance(self.config_dir, str) or not self.config_dir
                or any(c in self.config_dir for c in ("\x00", "\n", "\r"))
                or not Path(self.config_dir).is_absolute()):
            raise ValueError("Report config_dir must be an absolute directory path.")

    def to_dict(self) -> dict[str, Any]:
        """Return validated JSON-compatible report parameters."""
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ReportRequest":
        """Decode and validate report parameters."""
        if not isinstance(payload, Mapping):
            raise ValueError("ReportRequest params must be a mapping.")
        try:
            return cls(config_file=payload["config_file"], config_dir=payload["config_dir"])
        except KeyError as exc:
            raise ValueError(f"Missing ReportRequest parameter: {exc.args[0]}") from exc


# ---------------------------------------------------------------------------
# SERVER RESPONSE
# ---------------------------------------------------------------------------

_REQUEST_ID_PATTERN = r"^\d{1,11}$"
_REQUEST_ID_RE = re.compile(_REQUEST_ID_PATTERN)


def _validate_request_id(request_id: str | None) -> None:
    """Validate a request correlation ID, allowing request-independent errors.

    Args:
        request_id: Client-assigned numeric identifier, or None for system errors.

    Raises:
        ValueError: If the supplied identifier is invalid.
    """
    if request_id is not None and (
            not isinstance(request_id, str) or
            not _REQUEST_ID_RE.fullmatch(request_id)):
        raise ValueError("RequestID must be a string of 1 to 11 digits.")


@dataclass(frozen=True, slots=True)
class ProgressResponse:
    """Report render progress for a correlated client request.

    Attributes:
        request_id: Client-assigned correlation identifier.
        progress: Progress expressed as a percentage.
        remaining: Estimated whole seconds remaining; -1 means unavailable.
        message: Optional human-readable progress text.
    """

    request_id: str
    progress: float
    remaining: int
    message: str = ""

    def __post_init__(self) -> None:
        _validate_request_id(self.request_id)
        if self.request_id is None:
            raise ValueError("ProgressResponse requires request_id.")
        if not isinstance(self.progress, (int, float)) or isinstance(self.progress, bool):
            raise ValueError("Progress must be numeric.")
        if type(self.remaining) is not int or self.remaining < -1:
            raise ValueError("Progress remaining must be an integer greater than or equal to -1.")
        if not isinstance(self.message, str):
            raise ValueError("Progress message must be a string.")

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-compatible server response."""
        return {"msg": ServerMsgType.PROGRESS, "request_id": self.request_id,
                "progress": self.progress, "remaining": self.remaining, "message": self.message}

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ProgressResponse":
        """Validate and decode a progress response."""
        _check_response_type(payload, ServerMsgType.PROGRESS)
        try:
            return cls(request_id=payload["request_id"], progress=payload["progress"], remaining=payload["remaining"],
                       message=payload.get("message", ""))
        except KeyError as exc:
            raise ValueError(f"Missing progress response field: {exc.args[0]}") from exc


@dataclass(frozen=True, slots=True)
class CompleteResponse:
    """Report successful completion of a render request.

    Attributes:
        request_id: Client-assigned correlation identifier.
        path: Server-reported output file path.
    """

    request_id: str
    path: str

    def __post_init__(self) -> None:
        _validate_request_id(self.request_id)
        if self.request_id is None:
            raise ValueError("CompleteResponse requires request_id.")
        if not isinstance(self.path, str):
            raise ValueError("Completion path must be a string.")

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-compatible server response."""
        return {"msg": ServerMsgType.COMPLETE, "request_id": self.request_id,
                "path": self.path}

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "CompleteResponse":
        """Validate and decode a completion response."""
        _check_response_type(payload, ServerMsgType.COMPLETE)
        try:
            return cls(request_id=payload["request_id"], path=payload["path"])
        except KeyError as exc:
            raise ValueError(f"Missing completion response field: {exc.args[0]}") from exc



@dataclass(frozen=True, slots=True)
class ReportCompleteResponse:
    """Return a metadata-only structural report to the client.

    Attributes:
        request_id: Client-assigned correlation identifier.
        report: JSON-compatible report mapping.
    """

    request_id: str
    report: dict[str, Any]

    def __post_init__(self) -> None:
        _validate_request_id(self.request_id)
        if self.request_id is None:
            raise ValueError("ReportCompleteResponse requires request_id.")
        if not isinstance(self.report, dict):
            raise ValueError("Report must be a JSON-compatible dictionary.")

    def to_dict(self) -> dict[str, Any]:
        """Return the report response for NDJSON transport."""
        return {"msg": ServerMsgType.REPORT_COMPLETE, "request_id": self.request_id,
                "report": self.report}

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ReportCompleteResponse":
        """Decode a completed report response."""
        _check_response_type(payload, ServerMsgType.REPORT_COMPLETE)
        try:
            return cls(request_id=payload["request_id"], report=payload["report"])
        except KeyError as exc:
            raise ValueError(f"Missing report response field: {exc.args[0]}") from exc


@dataclass(frozen=True, slots=True)
class ErrorResponse:
    """Report a job warning, cancellation or server-level failure.

    Attributes:
        request_id: Client correlation identifier, or None for a system error.
        severity: Protocol status determining job/server lifecycle semantics.
        message: Human-readable error or warning.
        report: Optional detailed diagnostic text.
    """

    request_id: str | None
    severity: Severity
    message: str
    report: str | None = None

    def __post_init__(self) -> None:
        _validate_request_id(self.request_id)
        if not isinstance(self.severity, Severity):
            raise ValueError("Error severity must be a Severity value.")
        if not isinstance(self.message, str):
            raise ValueError("Error message must be a string.")
        if self.report is not None and not isinstance(self.report, str):
            raise ValueError("Error report must be a string or None.")

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-compatible server response."""
        payload: dict[str, Any] = {
            "msg": ServerMsgType.ERROR, "severity": int(self.severity),
            "message": self.message,
        }
        if self.request_id is not None:
            payload["request_id"] = self.request_id
        if self.report is not None:
            payload["report"] = self.report
        return payload

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ErrorResponse":
        """Validate and decode an error or warning response."""
        _check_response_type(payload, ServerMsgType.ERROR)
        try:
            severity = payload["severity"]
            if not isinstance(severity, int) or isinstance(severity, bool):
                raise ValueError("Error severity must be an integer.")
            return cls(request_id=payload.get("request_id"),
                       severity=Severity(severity), message=payload["message"],
                       report=payload.get("report"))
        except KeyError as exc:
            raise ValueError(f"Missing error response field: {exc.args[0]}") from exc


def _check_response_type(payload: Mapping[str, Any], expected: ServerMsgType) -> None:
    """Ensure a decoded server response has its expected wire message type."""
    if not isinstance(payload, Mapping) or payload.get("msg") != expected:
        raise ValueError(f"Expected response message type {expected.value!r}.")


# --- CERBERUS SCHEMAS ---

RENDER_REQUEST_SCHEMA = {
    "msg": {
        "type": "string", "allowed": [ClientMsgType.RENDER_REQUEST], "required": True,
    }, "request_id": {
        "type": "string", "regex": _REQUEST_ID_PATTERN, "required": True,
    }, "params": {
        "type": "dict", "required": True, "schema": {
            "render_fraction": {
                "type": "number", "min": 0.0, "max": 1.0, "required": True,
            }, "preview_center_vertical": {
                "type": "number", "min": 0.0, "max": 1.0, "required": True,
            }, "preview_center_horizontal": {
                "type": "number", "min": 0.0, "max": 1.0, "required": True,
            }, "region": {
                "type": "string", "regex": _IDENTIFIER_PATTERN, "required": True,
            }, "output_suffix": {
                "type": "string", "regex": _IDENTIFIER_PATTERN, "required": True,
            },
            "config_file": {
                "type": "string", "regex": _CONFIG_FILENAME_PATTERN, "required": True,
            },
            "config_dir": {
                "type": "string", "regex": r"^/[^\x00\r\n]*$", "required": True,
                "empty": False,
            },
            "pixel_trace": {
                "type": "dict", "required": False, "allow_unknown": False,
                "check_with": _check_pixel_trace,
                "schema": {
                    "latitude": {"type": "number", "required": True, "min": -90, "max": 90},
                    "longitude": {"type": "number", "required": True, "min": -180, "max": 180},
                },
            },
            "manifest_file": {
                "type": "string", "regex": _CONFIG_FILENAME_PATTERN,
                "required": False, "nullable": True, "empty": False,
            },

        },
    },
}


REPORT_REQUEST_SCHEMA = {
    "msg": {"type": "string", "allowed": [ClientMsgType.REPORT_REQUEST], "required": True},
    "request_id": {"type": "string", "regex": _REQUEST_ID_PATTERN, "required": True},
    "params": {
        "type": "dict", "required": True,
        "schema": {
            "config_file": {"type": "string", "regex": _CONFIG_FILENAME_PATTERN, "required": True},
            "config_dir": {"type": "string", "regex": r"^/[^\x00\r\n]*$",
                           "required": True, "empty": False},
        },
    },
}
