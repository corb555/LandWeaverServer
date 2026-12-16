## `landweaverserver`

**Modules:**

Name | Description
---- | -----------
[`common`](#landweaverserver.common) | 
[`contract`](#landweaverserver.contract) | 
[`lighting`](#landweaverserver.lighting) | 
[`pipeline`](#landweaverserver.pipeline) | 
[`render`](#landweaverserver.render) | 
[`tests`](#landweaverserver.tests) | 

### `landweaverserver.common`

**Modules:**

Name | Description
---- | -----------
[`challenge`](#landweaverserver.common.challenge) | 
[`errors`](#landweaverserver.common.errors) | Shared exceptions used across LandWeaver subsystems.
[`ipc_packets`](#landweaverserver.common.ipc_packets) | 
[`keys`](#landweaverserver.common.keys) | 
[`yml_reader`](#landweaverserver.common.yml_reader) | 

#### `landweaverserver.common.challenge`

**Functions:**

Name | Description
---- | -----------
[`compute_auth_response`](#landweaverserver.common.challenge.compute_auth_response) | Compute the expected HMAC-SHA256 response for a challenge.
[`generate_challenge_nonce`](#landweaverserver.common.challenge.generate_challenge_nonce) | Generate a cryptographically strong per-connection nonce.
[`get_shared_secret`](#landweaverserver.common.challenge.get_shared_secret) | Return the pre-shared secret from the environment.
[`verify_challenge_response`](#landweaverserver.common.challenge.verify_challenge_response) | Verify a client response against the expected HMAC.

##### `landweaverserver.common.challenge.compute_auth_response`

```python
compute_auth_response(challenge: str) -> str
```

Compute the expected HMAC-SHA256 response for a challenge.

The client proves possession of the shared secret by returning the
HMAC of the server-provided challenge.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`challenge` | <code>[str](#str)</code> | One-time server nonce. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | Hex-encoded HMAC digest.

##### `landweaverserver.common.challenge.generate_challenge_nonce`

```python
generate_challenge_nonce() -> str
```

Generate a cryptographically strong per-connection nonce.

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | Hex-encoded nonce string.

##### `landweaverserver.common.challenge.get_shared_secret`

```python
get_shared_secret() -> str
```

Return the pre-shared secret from the environment.

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | Shared secret string.

**Raises:**

Type | Description
---- | -----------
<code>[RuntimeError](#RuntimeError)</code> | If the environment variable is missing.

##### `landweaverserver.common.challenge.verify_challenge_response`

```python
verify_challenge_response(challenge: str, client_response: str) -> bool
```

Verify a client response against the expected HMAC.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`challenge` | <code>[str](#str)</code> | One-time server nonce. | *required*
`client_response` | <code>[str](#str)</code> | Client-provided hex digest. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[bool](#bool)</code> | True if valid, otherwise False.

#### `landweaverserver.common.errors`

Shared exceptions used across LandWeaver subsystems.

These exceptions describe the scope of a failure without prescribing pipeline
lifecycle policy. Rendering code may raise ``JobError`` when the current job
cannot produce a correct result, while pipeline orchestration decides how that
error affects job state.

**Classes:**

Name | Description
---- | -----------
[`JobError`](#landweaverserver.common.errors.JobError) | Raised when the current job cannot complete correctly.

##### `landweaverserver.common.errors.JobError`

Bases: <code>[Exception](#Exception)</code>

Raised when the current job cannot complete correctly.

A ``JobError`` represents an expected, job-scoped failure such as invalid
configuration, missing required parameters, unusable input resources, or
other conditions that make the current render invalid without implying that
the daemon itself is unhealthy.

Pipeline orchestration should treat this as a job cancellation condition.
Unexpected exceptions should remain distinct so they can be handled as
programming or infrastructure failures.

#### `landweaverserver.common.ipc_packets`

**Classes:**

Name | Description
---- | -----------
[`Envelope`](#landweaverserver.common.ipc_packets.Envelope) | The standard container for all Queue communications.
[`PacketIds`](#landweaverserver.common.ipc_packets.PacketIds) | Safe packet identifiers for error reporting.

**Functions:**

Name | Description
---- | -----------
[`packet_ids`](#landweaverserver.common.ipc_packets.packet_ids) | Extract packet identifiers safely.
[`send_cancel_error`](#landweaverserver.common.ipc_packets.send_cancel_error) | Send a recoverable job-level error.
[`send_fatal_error`](#landweaverserver.common.ipc_packets.send_fatal_error) | Send a fatal process-level error.

##### `landweaverserver.common.ipc_packets.Envelope`

```python
Envelope(op: Op, payload: Any = None) -> None
```

The standard container for all Queue communications.

##### `landweaverserver.common.ipc_packets.PacketIds`

```python
PacketIds(job_id: str = UNKNOWN_ID, tile_id: int = UNKNOWN_ID) -> None
```

Safe packet identifiers for error reporting.

##### `landweaverserver.common.ipc_packets.packet_ids`

```python
packet_ids(packet: Any) -> PacketIds
```

Extract packet identifiers safely.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`packet` | <code>[Any](#typing.Any)</code> | IPC packet or payload object. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[PacketIds](#landweaverserver.common.ipc_packets.PacketIds)</code> | Safe job and tile identifiers for logging/error reporting.

##### `landweaverserver.common.ipc_packets.send_cancel_error`

```python
send_cancel_error(*, status_q: Queue, packet: Any, section: str, message: str) -> None
```

Send a recoverable job-level error.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`status_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Status queue. | *required*
`packet` | <code>[Any](#typing.Any)</code> | Current packet or payload object. | *required*
`section` | <code>[str](#str)</code> | Logical section name. | *required*
`message` | <code>[str](#str)</code> | Human-readable error message. | *required*

##### `landweaverserver.common.ipc_packets.send_fatal_error`

```python
send_fatal_error(*, status_q: Queue, packet: Any, section: str, exc: BaseException, include_traceback: bool = True, prefix: str = 'CRITICAL') -> None
```

Send a fatal process-level error.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`status_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Status queue. | *required*
`packet` | <code>[Any](#typing.Any)</code> | Current packet or payload object. | *required*
`section` | <code>[str](#str)</code> | Logical section name. | *required*
`exc` | <code>[BaseException](#BaseException)</code> | Exception that triggered the failure. | *required*
`include_traceback` | <code>[bool](#bool)</code> | Whether to append traceback text. | <code>True</code>
`prefix` | <code>[str](#str)</code> | Leading message prefix. | <code>'CRITICAL'</code>

#### `landweaverserver.common.keys`

**Classes:**

Name | Description
---- | -----------
[`BlendSpec`](#landweaverserver.common.keys.BlendSpec) | Configure one ordered step of the rendering compositing pipeline.
[`FactorSpec`](#landweaverserver.common.keys.FactorSpec) | Define a raster signal used to control rendering effects.
[`FileKey`](#landweaverserver.common.keys.FileKey) | Non-source file keys stored under `cfg['files']`.
[`NoiseSpec`](#landweaverserver.common.keys.NoiseSpec) | Describe the spatial scales and pattern of a named noise profile.
[`RequiredResources`](#landweaverserver.common.keys.RequiredResources) | The master manifest produced by scanning the pipeline.
[`SourceRndrSpec`](#landweaverserver.common.keys.SourceRndrSpec) | Configure raster sampling for rendering.
[`SurfaceModifierSpec`](#landweaverserver.common.keys.SurfaceModifierSpec) | Configure noise-driven color variation applied to a surface.
[`SurfaceSpec`](#landweaverserver.common.keys.SurfaceSpec) | Define a named color surface used by the compositing pipeline.

##### `landweaverserver.common.keys.BlendSpec`

```python
BlendSpec(op: str, desc: str = '', enabled: bool = True, factor: Optional[str] = None, mask_nm: Optional[str] = None, input_surfaces: List[SurfaceKey] = list(), output_surface: Optional[SurfaceKey] = None, buffer: str = DEFAULT_BUFFER, merge_buffer: Optional[str] = None, scale: float = 1.0, contrast: float = 0.0, bias: float = 0.0, params: Dict[str, Any] = dict(), system_params: Dict[str, Any] = dict(), name: str = '', source_index: int = -1) -> None
```

Configure one ordered step of the rendering compositing pipeline.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

name:
    Unique step identity used for navigation and diagnostics.

op:
    Compositing operation to execute.

enabled:
    Whether the step executes; false skips it without removing the definition.

desc:
    Description.

factor:
    Named spatial factor controlling the operation.

input_surfaces:
    Ordered names of source surfaces read by the operation.

output_surface:
    Name of the new surface produced by an operation that writes a surface.

buffer:
    Named working image read or written by the operation; defaults to canvas.

merge_buffer:
    Name of the second working buffer for a buffer merge.

scale:
    Multiplier applied to the selected factor before bias and contrast; 1 is neutral.

bias:
    Offset added after scaling; nonzero bias clips the result to 0..1.

contrast:
    Contrast adjustment around 0.5 after scaling and bias. Zero is neutral; nonzero values use gain 1 + 10 * contrast and clip to 0..1.

params:
    Operation-specific configuration settings.

system_params:
    Separate operation-specific system settings, such as specular highlight color and intensity.

mask_nm:
    Named factor used by operations that support a region mask.

hidden:
    Exclude the step from the runtime pipeline.

</details>

##### `landweaverserver.common.keys.FactorSpec`

```python
FactorSpec(name: str, op: str, sources: Tuple[str, ...] = tuple(), files: Tuple[str, ...] = tuple(), required_factors: Tuple[str, ...] = tuple(), noise_id: Optional[str] = None, desc: str = '', categories: Dict[str, Any] = dict(), params: Dict[str, Any] = dict()) -> None
```

Define a raster signal used to control rendering effects.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

op:
    Factor operation that computes the signal.

sources:
    Ordered logical raster source identifiers; required inputs depend on the operation.

files:
    Logical supporting-file keys required by the factor.

required_factors:
    Other factor identifiers required before this factor can be evaluated.

noise_id:
    Named noise profile used by operations that read a top-level noise reference.

desc:
    Description.

categories:
    Category configuration consumed by applicable factor operations.

params:
    Operation-specific settings; consult the selected operation for their meanings.

hidden:
    Exclude this definition from the runtime factor collection.

</details>

##### `landweaverserver.common.keys.FileKey`

Bases: <code>[StrEnum](#enum.StrEnum)</code>

Non-source file keys stored under `cfg['files']`.

##### `landweaverserver.common.keys.NoiseSpec`

```python
NoiseSpec(id: str, sigmas: Tuple[float, ...], weights: Tuple[float, ...], stretch: Tuple[float, float] = (1.0, 1.0), seed_offset: int = 0, desc: str = '') -> None
```

Describe the spatial scales and pattern of a named noise profile.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

sigmas:
    Spatial scales in pixels; small values produce fine texture and large values broad patches.

weights:
    Relative layer strengths, in the same order as sigmas. Nonpositive weights disable a layer.

stretch:
    Vertical and horizontal scale multipliers; [1, 1] is isotropic.

seed_offset:
    Offset from the global seed, changing the pattern without changing its scale.

desc:
    Human-readable explanation of the noise profile purpose.

hidden:
    Exclude the definition from the runtime noise specification collection.

</details>

##### `landweaverserver.common.keys.RequiredResources`

```python
RequiredResources(sources: Dict[SourceKey, Path], files: Set[FileKey], factor_inputs: Set[str], anchor_key: SourceKey, noise_profiles: Dict[str, NoiseSpec], surface_inputs: Set[SurfaceKey], primary_surface: Optional[SurfaceKey], geography_hash: str = '', logic_hash: str = '', style_hash: str = '', topology_hash: str = '') -> None
```

The master manifest produced by scanning the pipeline.

**Functions:**

Name | Description
---- | -----------
[`with_hashes`](#landweaverserver.common.keys.RequiredResources.with_hashes) | Returns a copy of the resources with updated content hashes.

###### `landweaverserver.common.keys.RequiredResources.with_hashes`

```python
with_hashes(geography_hash: str, hashes: dict) -> RequiredResources
```

Returns a copy of the resources with updated content hashes.
Uses dataclasses.replace to handle the object update cleanly.

##### `landweaverserver.common.keys.SourceRndrSpec`

```python
SourceRndrSpec(halo_px: int, dtype: Any = 'float32') -> None
```

Configure raster sampling for rendering.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

halo_px:
    Extra pixels read around each tile to support neighborhood operations.

dtype:
    Data type used for the raster samples; defaults to float32.

</details>

##### `landweaverserver.common.keys.SurfaceModifierSpec`

```python
SurfaceModifierSpec(max_rgb_shift: float, rgb_shift_vector: Tuple[float, float, float], shift_noise_id: str, desc: str = '', op: str = '', shift_mode: str | None = None) -> None
```

Configure noise-driven color variation applied to a surface.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

op:
    Registered surface modifier operation, such as color_mottle.

desc:
    Human-readable explanation of the modifier purpose.

shift_noise_id:
    Named noise profile controlling the spatial pattern of RGB shifts.

max_rgb_shift:
    Maximum strength of the noise-driven RGB shift.

rgb_shift_vector:
    Three relative red, green and blue channel multipliers.

shift_mode:
    Directional or balanced RGB variation. None retains historical
    signed-noise scaling for existing configurations.

hidden:
    Exclude the modifier from the runtime modifier collection.

</details>

##### `landweaverserver.common.keys.SurfaceSpec`

```python
SurfaceSpec(key: Any, op: str, desc: str, files: FrozenSet[Any] = None, source: Optional[Any] = None, required_factors: Tuple[str, ...] = tuple(), input_factor: Optional[str] = None, color_ramp: Optional[str] = None, modifiers: Optional[List] = None) -> None
```

Define a named color surface used by the compositing pipeline.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

op:
    Surface operation, such as ramp or theme.

desc:
    Description.

files:
    Logical supporting-file keys declared under files.

source:
    Logical input raster identifier where required by the operation.

required_factors:
    Additional factor dependencies required by the surface.

input_factor:
    Named factor supplying values to a surface operation.

color_ramp:
    Logical file key for the color ramp used by a ramp surface.

modifiers:
    Configured modifier references applied to the surface.

hidden:
    Exclude this definition from the runtime surface collection.

</details>

#### `landweaverserver.common.yml_reader`

**Classes:**

Name | Description
---- | -----------
[`ConfigError`](#landweaverserver.common.yml_reader.ConfigError) | Base exception for configuration errors.
[`ConfigFileError`](#landweaverserver.common.yml_reader.ConfigFileError) | Configuration file could not be found or read.
[`ConfigIncludeError`](#landweaverserver.common.yml_reader.ConfigIncludeError) | Former include-loading error type; custom include tags are unsupported.
[`ConfigLoader`](#landweaverserver.common.yml_reader.ConfigLoader) | Read YAML and provide user-friendly schema validation.
[`ConfigSyntaxError`](#landweaverserver.common.yml_reader.ConfigSyntaxError) | The YAML document contains invalid syntax.
[`ConfigValidationError`](#landweaverserver.common.yml_reader.ConfigValidationError) | The document does not conform to the supplied schema.
[`ConfigValidationMessage`](#landweaverserver.common.yml_reader.ConfigValidationMessage) | User-facing configuration validation result.

##### `landweaverserver.common.yml_reader.ConfigError`

```python
ConfigError(summary: str, *, config_path: Path | None = None, details: str | None = None, line: int | None = None, column: int | None = None, messages: list[str] | None = None, validation_messages: list[ConfigValidationMessage] | None = None)
```

Bases: <code>[Exception](#Exception)</code>

Base exception for configuration errors.

##### `landweaverserver.common.yml_reader.ConfigFileError`

Bases: <code>[ConfigError](#landweaverserver.common.yml_reader.ConfigError)</code>

Configuration file could not be found or read.

##### `landweaverserver.common.yml_reader.ConfigIncludeError`

Bases: <code>[ConfigError](#landweaverserver.common.yml_reader.ConfigError)</code>

Former include-loading error type; custom include tags are unsupported.

##### `landweaverserver.common.yml_reader.ConfigLoader`

```python
ConfigLoader(schema: dict[str, Any] | None = None, error_modifications: list[dict[str, Any]] | None = None, validator_class: Type[Validator] = Validator)
```

Read YAML and provide user-friendly schema validation.

**Functions:**

Name | Description
---- | -----------
[`parse_yaml`](#landweaverserver.common.yml_reader.ConfigLoader.parse_yaml) | Parse YAML source text without applying schema validation.
[`read`](#landweaverserver.common.yml_reader.ConfigLoader.read) | Read, parse, and validate a YAML configuration file.
[`read_yaml`](#landweaverserver.common.yml_reader.ConfigLoader.read_yaml) | Read and parse YAML without applying schema validation.
[`validate`](#landweaverserver.common.yml_reader.ConfigLoader.validate) | Validate an already-parsed configuration document.
[`validate_text`](#landweaverserver.common.yml_reader.ConfigLoader.validate_text) | Parse and validate YAML source text.

###### `landweaverserver.common.yml_reader.ConfigLoader.parse_yaml`

```python
parse_yaml(text: str, *, config_path: Path | str | None = None) -> dict[str, Any]
```

Parse YAML source text without applying schema validation.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`text` | <code>[str](#str)</code> | YAML source text. | *required*
`config_path` | <code>[Path](#pathlib.Path) \| [str](#str) \| None</code> | Optional source path used for user-facing error messages. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Parsed YAML mapping.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigSyntaxError](#landweaverserver.common.yml_reader.ConfigSyntaxError)</code> | If YAML syntax is invalid or the root is not a mapping.

###### `landweaverserver.common.yml_reader.ConfigLoader.read`

```python
read(config_file: Path | str, allow_unknown: bool = False, root_node: str | None = None, block_descriptor: str | None = None, normalize: bool = False) -> dict[str, Any]
```

Read, parse, and validate a YAML configuration file.

This is the normal application-startup interface. File I/O is handled
here; YAML convention checks, parsing, and schema validation are shared
with ``validate_text()``.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`config_file` | <code>[Path](#pathlib.Path) \| [str](#str)</code> | YAML configuration file. | *required*
`allow_unknown` | <code>[bool](#bool)</code> | Whether unknown fields are accepted. | <code>False</code>
`root_node` | <code>[str](#str) \| None</code> | Optional root used for logical error descriptions. | <code>None</code>
`block_descriptor` | <code>[str](#str) \| None</code> | Optional field used to identify a logical block. | <code>None</code>
`normalize` | <code>[bool](#bool)</code> | Apply Cerberus normalization and defaults. | <code>False</code>

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Parsed and validated configuration, normalized when requested.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigFileError](#landweaverserver.common.yml_reader.ConfigFileError)</code> | If the file cannot be read.
<code>[ConfigSyntaxError](#landweaverserver.common.yml_reader.ConfigSyntaxError)</code> | If YAML syntax is invalid.
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If schema validation fails.

###### `landweaverserver.common.yml_reader.ConfigLoader.read_yaml`

```python
read_yaml(config_file: Path | str) -> dict[str, Any]
```

Read and parse YAML without applying schema validation.

This interface is useful for recovery editors that must display and
edit a configuration even when it does not satisfy the application
schema.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`config_file` | <code>[Path](#pathlib.Path) \| [str](#str)</code> | YAML file to read. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Parsed YAML mapping.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigFileError](#landweaverserver.common.yml_reader.ConfigFileError)</code> | If the file cannot be found or read.
<code>[ConfigSyntaxError](#landweaverserver.common.yml_reader.ConfigSyntaxError)</code> | If the YAML syntax is invalid or the root is not a mapping.

###### `landweaverserver.common.yml_reader.ConfigLoader.validate`

```python
validate(config: dict[str, Any], *, config_path: Path | str | None = None, allow_unknown: bool = False, root_node: str | None = None, block_descriptor: str | None = None, normalize: bool = False) -> dict[str, Any]
```

Validate an already-parsed configuration document.

This is the public validation interface used by editors and other
callers that already hold an in-memory YAML document.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`config` | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Parsed configuration mapping. | *required*
`config_path` | <code>[Path](#pathlib.Path) \| [str](#str) \| None</code> | Optional source path used in error messages. | <code>None</code>
`allow_unknown` | <code>[bool](#bool)</code> | Whether unknown fields are accepted. | <code>False</code>
`root_node` | <code>[str](#str) \| None</code> | Optional root used for logical error descriptions. | <code>None</code>
`block_descriptor` | <code>[str](#str) \| None</code> | Optional field used to identify a logical block. | <code>None</code>
`normalize` | <code>[bool](#bool)</code> | Apply Cerberus normalization and defaults. | <code>False</code>

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | The original configuration, or its normalized form when requested.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If the document fails schema validation.
<code>[TypeError](#TypeError)</code> | If ``config`` is not a dictionary.

###### `landweaverserver.common.yml_reader.ConfigLoader.validate_text`

```python
validate_text(text: str, *, config_path: Path | str | None = None, allow_unknown: bool = False, root_node: str | None = None, block_descriptor: str | None = None, normalize: bool = False) -> dict[str, Any]
```

Parse and validate YAML source text.

This is the in-memory counterpart to ``read()``. It applies the same
project indentation rules, YAML parsing, error translation, and schema
validation without requiring a temporary file.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`text` | <code>[str](#str)</code> | Complete YAML source text. | *required*
`config_path` | <code>[Path](#pathlib.Path) \| [str](#str) \| None</code> | Optional source path used for user-facing error messages. | <code>None</code>
`allow_unknown` | <code>[bool](#bool)</code> | Whether unknown fields are accepted. | <code>False</code>
`root_node` | <code>[str](#str) \| None</code> | Optional root used for logical error descriptions. | <code>None</code>
`block_descriptor` | <code>[str](#str) \| None</code> | Optional field used to identify a logical block. | <code>None</code>
`normalize` | <code>[bool](#bool)</code> | Apply Cerberus normalization and defaults. | <code>False</code>

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Parsed and validated configuration, normalized when requested.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigSyntaxError](#landweaverserver.common.yml_reader.ConfigSyntaxError)</code> | If YAML syntax or project indentation is invalid.
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If schema validation fails.

##### `landweaverserver.common.yml_reader.ConfigSyntaxError`

Bases: <code>[ConfigError](#landweaverserver.common.yml_reader.ConfigError)</code>

The YAML document contains invalid syntax.

##### `landweaverserver.common.yml_reader.ConfigValidationError`

Bases: <code>[ConfigError](#landweaverserver.common.yml_reader.ConfigError)</code>

The document does not conform to the supplied schema.

##### `landweaverserver.common.yml_reader.ConfigValidationMessage`

```python
ConfigValidationMessage(section: str, message: str, location: str, suggestion: str = '', details: str = '', line: int | None = None, column: int | None = None, config_path: Path | None = None) -> None
```

User-facing configuration validation result.

### `landweaverserver.contract`

**Modules:**

Name | Description
---- | -----------
[`protocol`](#landweaverserver.contract.protocol) | LandWeaver client/server wire-protocol definitions.

#### `landweaverserver.contract.protocol`

LandWeaver client/server wire-protocol definitions.

This module defines the messages between the LandWeaver client and server
and the socket name.

It defines the identifiers, request payloads, validation rules,
and  severity codes shared by client and server.
Objects defined here form the protocol contract at the process boundary: the
client serializes requests from these definitions and the server validates and
interprets the same fields after JSON decoding.

The protocol defines
what may cross the client/server boundary and the meaning of protocol status
codes.

**Classes:**

Name | Description
---- | -----------
[`ClientMsgType`](#landweaverserver.contract.protocol.ClientMsgType) | Message types sent from the client to the server.
[`CompleteResponse`](#landweaverserver.contract.protocol.CompleteResponse) | Successful completion of one client request.
[`ErrorResponse`](#landweaverserver.contract.protocol.ErrorResponse) | Job warning/error, or a request-independent server error.
[`ProgressResponse`](#landweaverserver.contract.protocol.ProgressResponse) | Render progress in percent and estimated remaining whole seconds.
[`RenderRequest`](#landweaverserver.contract.protocol.RenderRequest) | Payload  for a client ``render_request`` message.
[`ReportCompleteResponse`](#landweaverserver.contract.protocol.ReportCompleteResponse) | Structured, metadata-only response for a report request.
[`ReportRequest`](#landweaverserver.contract.protocol.ReportRequest) | Identify a server-side render configuration for metadata reporting.
[`ServerMsgType`](#landweaverserver.contract.protocol.ServerMsgType) | Message types sent from the  server to the client.
[`Severity`](#landweaverserver.contract.protocol.Severity) | Protocol status codes attached to server ``error`` messages.

##### `landweaverserver.contract.protocol.ClientMsgType`

Bases: <code>[StrEnum](#enum.StrEnum)</code>

Message types sent from the client to the server.

Values are serialized in the top-level ``msg`` field and identify how the
server should interpret the accompanying request payload.

##### `landweaverserver.contract.protocol.CompleteResponse`

```python
CompleteResponse(request_id: str, path: str) -> None
```

Successful completion of one client request.

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.contract.protocol.CompleteResponse.from_dict) | Validate and decode a completion response.
[`to_dict`](#landweaverserver.contract.protocol.CompleteResponse.to_dict) | Return a JSON-compatible server response.

###### `landweaverserver.contract.protocol.CompleteResponse.from_dict`

```python
from_dict(payload: Mapping[str, Any]) -> CompleteResponse
```

Validate and decode a completion response.

###### `landweaverserver.contract.protocol.CompleteResponse.to_dict`

```python
to_dict() -> dict[str, Any]
```

Return a JSON-compatible server response.

##### `landweaverserver.contract.protocol.ErrorResponse`

```python
ErrorResponse(request_id: str | None, severity: Severity, message: str, report: str | None = None) -> None
```

Job warning/error, or a request-independent server error.

A None request_id is reserved for errors not associated with a client request.
The existing severity values and warning behavior are unchanged.

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.contract.protocol.ErrorResponse.from_dict) | Validate and decode an error or warning response.
[`to_dict`](#landweaverserver.contract.protocol.ErrorResponse.to_dict) | Return a JSON-compatible server response.

###### `landweaverserver.contract.protocol.ErrorResponse.from_dict`

```python
from_dict(payload: Mapping[str, Any]) -> ErrorResponse
```

Validate and decode an error or warning response.

###### `landweaverserver.contract.protocol.ErrorResponse.to_dict`

```python
to_dict() -> dict[str, Any]
```

Return a JSON-compatible server response.

##### `landweaverserver.contract.protocol.ProgressResponse`

```python
ProgressResponse(request_id: str, progress: float, remaining: int, message: str = '') -> None
```

Render progress in percent and estimated remaining whole seconds.

A remaining value of -1 indicates that the estimate is unavailable.

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.contract.protocol.ProgressResponse.from_dict) | Validate and decode a progress response.
[`to_dict`](#landweaverserver.contract.protocol.ProgressResponse.to_dict) | Return a JSON-compatible server response.

###### `landweaverserver.contract.protocol.ProgressResponse.from_dict`

```python
from_dict(payload: Mapping[str, Any]) -> ProgressResponse
```

Validate and decode a progress response.

###### `landweaverserver.contract.protocol.ProgressResponse.to_dict`

```python
to_dict() -> dict[str, Any]
```

Return a JSON-compatible server response.

##### `landweaverserver.contract.protocol.RenderRequest`

```python
RenderRequest(config_file: str, config_dir: str, region: str, output_suffix: str, manifest_file: str | None = None, render_fraction: float = 1.0, preview_center_vertical: float = 0.5, preview_center_horizontal: float = 0.5, pixel_trace: dict[str, float] | None = None) -> None
```

Payload  for a client ``render_request`` message.

The client sends these fields inside the message ``params`` object.

``config_file`` is the render config. it is deliberately a filename rather than a path. the client
cannot select server-side files outside of the project directory.
``region`` identifies the render region
 ``output_suffix`` participates in the output filename contract. filename is {region}{output_suffix}.tif
between client and server.
``render_fraction`` controls render size, 1.0 for full render, < 1.0 for a preview render.
``preview_center_vertical`` and ``preview_center_horizontal`` locate the center of the
preview using normalized raster coordinates.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`config_file`](#landweaverserver.contract.protocol.RenderRequest.config_file) | <code>[str](#str)</code> | Render configuration filename available to the server.
[`config_dir`](#landweaverserver.contract.protocol.RenderRequest.config_dir) | <code>[str](#str)</code> | Client configuration directory. This is ONLY for validation not selection.
[`manifest_file`](#landweaverserver.contract.protocol.RenderRequest.manifest_file) | <code>[str](#str) \| None</code> | Optional build-manifest filename (never a path).
[`render_fraction`](#landweaverserver.contract.protocol.RenderRequest.render_fraction) | <code>[float](#float)</code> | Fraction of the full raster to render, in the range ``(0, 1]``. Values below one indicate a preview render.
[`preview_center_vertical`](#landweaverserver.contract.protocol.RenderRequest.preview_center_vertical) | <code>[float](#float)</code> | Normalized vertical preview position from top (0.0) to bottom (1.0).
[`preview_center_horizontal`](#landweaverserver.contract.protocol.RenderRequest.preview_center_horizontal) | <code>[float](#float)</code> | Normalized horizontal preview position from left (0.0) to right (1.0).
[`region`](#landweaverserver.contract.protocol.RenderRequest.region) | <code>[str](#str)</code> | Identifier for the render region/output family.
[`output_suffix`](#landweaverserver.contract.protocol.RenderRequest.output_suffix) | <code>[str](#str)</code> | Identifier appended according to the output naming contract.
[`pixel_trace`](#landweaverserver.contract.protocol.RenderRequest.pixel_trace) | <code>[dict](#dict)[[str](#str), [float](#float)] \| None</code> | Optional WGS84 latitude/longitude target for a trace preview.

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.contract.protocol.RenderRequest.from_dict) | Decode and validate a ``render_request`` ``params`` mapping.
[`to_dict`](#landweaverserver.contract.protocol.RenderRequest.to_dict) | Return the JSON-compatible ``params`` mapping sent on the wire.

###### `landweaverserver.contract.protocol.RenderRequest.from_dict`

```python
from_dict(payload: Mapping[str, Any]) -> RenderRequest
```

Decode and validate a ``render_request`` ``params`` mapping.

This is the server-side construction path after the enclosing JSON message
has been decoded.  Required string fields retain their protocol types; the
numeric fields are converted to ``float`` before normal dataclass validation.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`payload` | <code>[Mapping](#typing.Mapping)[[str](#str), [Any](#typing.Any)]</code> | Decoded JSON object from the request's ``params`` field. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[RenderRequest](#landweaverserver.contract.protocol.RenderRequest)</code> | Validated render-request payload.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If a required field is missing, has an invalid protocol type, or fails :class:`RenderRequest` field validation.

###### `landweaverserver.contract.protocol.RenderRequest.to_dict`

```python
to_dict() -> dict[str, Any]
```

Return the JSON-compatible ``params`` mapping sent on the wire.

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Dictionary containing the validated render-request fields.

##### `landweaverserver.contract.protocol.ReportCompleteResponse`

```python
ReportCompleteResponse(request_id: str, report: dict[str, Any]) -> None
```

Structured, metadata-only response for a report request.

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.contract.protocol.ReportCompleteResponse.from_dict) | Decode a completed report response.
[`to_dict`](#landweaverserver.contract.protocol.ReportCompleteResponse.to_dict) | Return the report response for NDJSON transport.

###### `landweaverserver.contract.protocol.ReportCompleteResponse.from_dict`

```python
from_dict(payload: Mapping[str, Any]) -> ReportCompleteResponse
```

Decode a completed report response.

###### `landweaverserver.contract.protocol.ReportCompleteResponse.to_dict`

```python
to_dict() -> dict[str, Any]
```

Return the report response for NDJSON transport.

##### `landweaverserver.contract.protocol.ReportRequest`

```python
ReportRequest(config_file: str, config_dir: str) -> None
```

Identify a server-side render configuration for metadata reporting.

The client directory is a consistency assertion, not an input-file selector.
No raster parameters or manifest are needed for the initial protocol test.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`config_file` | <code>[str](#str)</code> | Filename in the server's trusted ``config`` directory. | *required*
`config_dir` | <code>[str](#str)</code> | Absolute client configuration directory for comparison. | *required*

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.contract.protocol.ReportRequest.from_dict) | Decode and validate report parameters.
[`to_dict`](#landweaverserver.contract.protocol.ReportRequest.to_dict) | Return validated JSON-compatible report parameters.

###### `landweaverserver.contract.protocol.ReportRequest.from_dict`

```python
from_dict(payload: Mapping[str, Any]) -> ReportRequest
```

Decode and validate report parameters.

###### `landweaverserver.contract.protocol.ReportRequest.to_dict`

```python
to_dict() -> dict[str, Any]
```

Return validated JSON-compatible report parameters.

##### `landweaverserver.contract.protocol.ServerMsgType`

Bases: <code>[StrEnum](#enum.StrEnum)</code>

Message types sent from the  server to the client.

Values are serialized in the top-level ``msg`` field and distinguish
progress notifications, successful completion, and protocol error/status
messages for a submitted job.

##### `landweaverserver.contract.protocol.Severity`

Bases: <code>[IntEnum](#enum.IntEnum)</code>

Protocol status codes attached to server ``error`` messages.

A severity tells the client both how the current render job should be
treated and whether the server process remains usable afterward.  The
numeric values are stable wire-protocol identifiers; they are not an
ordered severity scale and must not be compared numerically.

Unknown numeric values decode as :attr:`UNKNOWN` so a newer server can send
an unfamiliar status without causing enum construction to fail.

### `landweaverserver.lighting`

**Modules:**

Name | Description
---- | -----------
[`broad_hillshade`](#landweaverserver.lighting.broad_hillshade) | Generate a broad terrain hillshade for LandWeaver.

#### `landweaverserver.lighting.broad_hillshade`

Generate a broad terrain hillshade for LandWeaver.

This command is intended as a LiteBuild companion to ``gdaldem hillshade -igor``.

The two products have deliberately separate responsibilities:

- ``gdaldem hillshade -igor`` produces the detailed hillshade used for local
  terrain texture.
- This command produces only medium/broad terrain shading used for larger-scale
  geographic form and terrain massing.

LandWeaver combines the two source rasters with the ``terrain_shading`` factor
operation. The broad raster therefore follows a simple attenuation contract:

    255 = neutral / no additional shadow
      0 = maximum shadow

The generator intentionally emits shadow only. Terrain brighter than a flat
surface under the configured light direction remains neutral (255), because
LandWeaver's ``terrain_shading`` operation only needs the broad source to
contribute additional shadow beyond the detailed Igor layer.

Processing is windowed with halo padding so Gaussian smoothing does not create
internal tile seams.

**Classes:**

Name | Description
---- | -----------
[`BroadHillshadeConfig`](#landweaverserver.lighting.broad_hillshade.BroadHillshadeConfig) | Configuration for wide terrain hillshade generation.

**Functions:**

Name | Description
---- | -----------
[`generate_broad_hillshade`](#landweaverserver.lighting.broad_hillshade.generate_broad_hillshade) | Generate a tiled medium/broad hillshade raster.
[`main`](#landweaverserver.lighting.broad_hillshade.main) | Run broad hillshade generation.

##### `landweaverserver.lighting.broad_hillshade.BroadHillshadeConfig`

```python
BroadHillshadeConfig(azimuth_deg: float = DEFAULT_AZIMUTH_DEG, altitude_deg: float = DEFAULT_ALTITUDE_DEG, gain: float = DEFAULT_GAIN, medium_sigma_px: float = DEFAULT_MEDIUM_SIGMA_PX, broad_sigma_px: float = DEFAULT_BROAD_SIGMA_PX, medium_weight: float = DEFAULT_MEDIUM_WEIGHT, broad_weight: float = DEFAULT_BROAD_WEIGHT, tile_size_px: int = DEFAULT_TILE_SIZE_PX) -> None
```

Configuration for wide terrain hillshade generation.

This tool intentionally does not use slope-adaptive dual gain. The detailed
Igor hillshade owns local terrain exaggeration. This companion layer uses a
single fixed gain on smoothed DEM scales so it contributes coherent
medium/broad geographic form without reintroducing fine-scale slope texture.

Medium and broad lighting are calculated independently and blended with
normalized weights.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`halo_px`](#landweaverserver.lighting.broad_hillshade.BroadHillshadeConfig.halo_px) | <code>[int](#int)</code> | Return padding required by the enabled Gaussian scales.
[`normalized_weights`](#landweaverserver.lighting.broad_hillshade.BroadHillshadeConfig.normalized_weights) | <code>[tuple](#tuple)[[float](#float), [float](#float)]</code> | Return medium and broad weights normalized to sum to one.

###### `landweaverserver.lighting.broad_hillshade.BroadHillshadeConfig.halo_px`

```python
halo_px: int
```

Return padding required by the enabled Gaussian scales.

###### `landweaverserver.lighting.broad_hillshade.BroadHillshadeConfig.normalized_weights`

```python
normalized_weights: tuple[float, float]
```

Return medium and broad weights normalized to sum to one.

##### `landweaverserver.lighting.broad_hillshade.generate_broad_hillshade`

```python
generate_broad_hillshade(dem_path: Path, output_path: Path, config: BroadHillshadeConfig) -> None
```

Generate a tiled medium/broad hillshade raster.

##### `landweaverserver.lighting.broad_hillshade.main`

```python
main() -> None
```

Run broad hillshade generation.

### `landweaverserver.pipeline`

**Modules:**

Name | Description
---- | -----------
[`PipelineHandlers`](#landweaverserver.pipeline.PipelineHandlers) | 
[`client_proxy`](#landweaverserver.pipeline.client_proxy) | 
[`io_manager`](#landweaverserver.pipeline.io_manager) | 
[`job_context`](#landweaverserver.pipeline.job_context) | 
[`job_control`](#landweaverserver.pipeline.job_control) | 
[`job_loops`](#landweaverserver.pipeline.job_loops) | 
[`lw_server`](#landweaverserver.pipeline.lw_server) | 
[`pipeline_orchestrator`](#landweaverserver.pipeline.pipeline_orchestrator) | 
[`pipeline_runtime`](#landweaverserver.pipeline.pipeline_runtime) | 
[`shared_memory`](#landweaverserver.pipeline.shared_memory) | 
[`system_config`](#landweaverserver.pipeline.system_config) | 
[`tile_dispatcher`](#landweaverserver.pipeline.tile_dispatcher) | 
[`worker_context_base`](#landweaverserver.pipeline.worker_context_base) | 
[`worker_contexts`](#landweaverserver.pipeline.worker_contexts) | 

#### `landweaverserver.pipeline.PipelineHandlers`

**Classes:**

Name | Description
---- | -----------
[`OrchestratorHandlers`](#landweaverserver.pipeline.PipelineHandlers.OrchestratorHandlers) | Envelope handlers for pipeline events.

##### `landweaverserver.pipeline.PipelineHandlers.OrchestratorHandlers`

```python
OrchestratorHandlers(orchestrator: PipelineOrchestrator) -> None
```

Envelope handlers for pipeline events.

#### `landweaverserver.pipeline.client_proxy`

**Classes:**

Name | Description
---- | -----------
[`ClientProxy`](#landweaverserver.pipeline.client_proxy.ClientProxy) | Handles NDJSON messaging between the Daemon and Client

##### `landweaverserver.pipeline.client_proxy.ClientProxy`

```python
ClientProxy(socket_path: str, status_q: mp.Queue, response_q: mp.Queue, request_schema) -> None
```

Handles NDJSON messaging between the Daemon and Client
Has a receive thread and a send thread
All messaaging to Daemon goes via mp queue
Ensures client messages are valid NDJSON, reasonable length and pass the specified schema

**Functions:**

Name | Description
---- | -----------
[`start`](#landweaverserver.pipeline.client_proxy.ClientProxy.start) | Initialize the Unix socket and start communication threads.
[`stop`](#landweaverserver.pipeline.client_proxy.ClientProxy.stop) | Stop threads and clean up socket resources.

###### `landweaverserver.pipeline.client_proxy.ClientProxy.start`

```python
start() -> None
```

Initialize the Unix socket and start communication threads.

###### `landweaverserver.pipeline.client_proxy.ClientProxy.stop`

```python
stop() -> None
```

Stop threads and clean up socket resources.

#### `landweaverserver.pipeline.io_manager`

**Classes:**

Name | Description
---- | -----------
[`IOManager`](#landweaverserver.pipeline.io_manager.IOManager) | 
[`IOSystem`](#landweaverserver.pipeline.io_manager.IOSystem) | 

**Functions:**

Name | Description
---- | -----------
[`get_read_geometry`](#landweaverserver.pipeline.io_manager.get_read_geometry) | Pure math to determine what to read and how to crop it.

##### `landweaverserver.pipeline.io_manager.IOManager`

```python
IOManager(render_cfg: Any, sources: Dict[Any, Path], anchor_key: Any)
```

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`anchor_src`](#landweaverserver.pipeline.io_manager.IOManager.anchor_src) | <code>[DatasetReader](#rasterio.DatasetReader)</code> | Returns the primary dataset used for spatial reference.

###### `landweaverserver.pipeline.io_manager.IOManager.anchor_src`

```python
anchor_src: rasterio.DatasetReader
```

Returns the primary dataset used for spatial reference.

##### `landweaverserver.pipeline.io_manager.IOSystem`

**Functions:**

Name | Description
---- | -----------
[`ensure_build_directory`](#landweaverserver.pipeline.io_manager.IOSystem.ensure_build_directory) | Utility to ensure the output directory exists before rendering.
[`get_anchor_windows`](#landweaverserver.pipeline.io_manager.IOSystem.get_anchor_windows) | Open the anchor dataset briefly to extract its internal block structure.
[`get_tile_geometry_refs`](#landweaverserver.pipeline.io_manager.IOSystem.get_tile_geometry_refs) | Calculates the exact Shared Memory slices and offsets for a specific tile.

###### `landweaverserver.pipeline.io_manager.IOSystem.ensure_build_directory`

```python
ensure_build_directory(path: Path)
```

Utility to ensure the output directory exists before rendering.

###### `landweaverserver.pipeline.io_manager.IOSystem.get_anchor_windows`

```python
get_anchor_windows(manifest: JobManifest, anchor_key: SourceKey) -> List[Window]
```

Open the anchor dataset briefly to extract its internal block structure.
This defines the tile grid for a full (non-preview) render.

###### `landweaverserver.pipeline.io_manager.IOSystem.get_tile_geometry_refs`

```python
get_tile_geometry_refs(manifest: JobManifest, window: Window, registry: SlotRegistry) -> Dict[SourceKey, SourceBlockRef]
```

Calculates the exact Shared Memory slices and offsets for a specific tile.

This centralizes the 'Halo Math' so the Dispatcher doesn't have to
calculate geometry internally.

##### `landweaverserver.pipeline.io_manager.get_read_geometry`

```python
get_read_geometry(window: Window, halo_px: int, src_w: int, src_h: int) -> WindowRead
```

Pure math to determine what to read and how to crop it.

#### `landweaverserver.pipeline.job_context`

**Classes:**

Name | Description
---- | -----------
[`JobContextStore`](#landweaverserver.pipeline.job_context.JobContextStore) | Manages a dedicated Shared Memory segment for Job Contexts.

##### `landweaverserver.pipeline.job_context.JobContextStore`

```python
JobContextStore(name: Optional[str] = None, size: int = 4 * 1024 * 1024)
```

Manages a dedicated Shared Memory segment for Job Contexts.
Layout: [64b JobID] [4b R_Len] [4b W_Len] [4b WR_Len] [Data Blobs...]

**Functions:**

Name | Description
---- | -----------
[`get_job_id`](#landweaverserver.pipeline.job_context.JobContextStore.get_job_id) | Reads the SHM header.
[`write_contexts`](#landweaverserver.pipeline.job_context.JobContextStore.write_contexts) | Serializes and writes all contexts to SHM.

###### `landweaverserver.pipeline.job_context.JobContextStore.get_job_id`

```python
get_job_id()
```

Reads the SHM header.
If expected_job_id is provided, raises exception on mismatch.

###### `landweaverserver.pipeline.job_context.JobContextStore.write_contexts`

```python
write_contexts(job_id: str, rdr_ctx, rndr_ctx, wtr_ctx)
```

Serializes and writes all contexts to SHM.
Data is written first; Header is written last to ensure workers
never read a new Job ID before its data is ready.

#### `landweaverserver.pipeline.job_control`

**Classes:**

Name | Description
---- | -----------
[`JobControl`](#landweaverserver.pipeline.job_control.JobControl) | Tracks runtime progress. Paths are delegated to the manifest.
[`JobManifest`](#landweaverserver.pipeline.job_control.JobManifest) | Render job description populated exclusively by JobResolver.
[`ManifestStatus`](#landweaverserver.pipeline.job_control.ManifestStatus) | Initialization status of a job manifest, not pipeline execution state.

##### `landweaverserver.pipeline.job_control.JobControl`

```python
JobControl(manifest: Optional[JobManifest] = None, total_tiles: int = 0, tiles_written: int = 0, start_time: float = time.perf_counter()) -> None
```

Tracks runtime progress. Paths are delegated to the manifest.

**Functions:**

Name | Description
---- | -----------
[`clear_job`](#landweaverserver.pipeline.job_control.JobControl.clear_job) | Put the pipeline in an IDLE state.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`elapsed`](#landweaverserver.pipeline.job_control.JobControl.elapsed) | <code>[float](#float)</code> | Return elapsed seconds since job start.

###### `landweaverserver.pipeline.job_control.JobControl.elapsed`

```python
elapsed: float
```

Return elapsed seconds since job start.

###### `landweaverserver.pipeline.job_control.JobControl.clear_job`

```python
clear_job()
```

Put the pipeline in an IDLE state.

##### `landweaverserver.pipeline.job_control.JobManifest`

```python
JobManifest(job_id: str, request_id: str, manifest_status: ManifestStatus = ManifestStatus.FAILED, render_cfg: RenderConfig | None = None, resources: RequiredResources | None = None, reuse_output: bool | None = None, final_out_path: Path | None = None, temp_out_path: Path | None = None, profile: dict | None = None, region_id: str | None = None, envelope: Optional[Window] = None, write_offset: Tuple[int, int] | None = None, render_params: Tuple[float, float, float] | None = None, source_metadata: dict[SourceKey, dict[str, int]] | None = None, trace_pixel: tuple[int, int] | None = None, pixel_trace_path: Path | None = None) -> None
```

Render job description populated exclusively by JobResolver.

Unresolved fields are unavailable until ``manifest_status`` is READY.
Failure details remain in the existing exception-handling mechanism.

##### `landweaverserver.pipeline.job_control.ManifestStatus`

Bases: <code>[StrEnum](#enum.StrEnum)</code>

Initialization status of a job manifest, not pipeline execution state.

#### `landweaverserver.pipeline.job_loops`

**Functions:**

Name | Description
---- | -----------
[`load_reader_job_ctx`](#landweaverserver.pipeline.job_loops.load_reader_job_ctx) | Load reader context for a job.
[`load_worker_job_ctx`](#landweaverserver.pipeline.job_loops.load_worker_job_ctx) | Load worker context for a job.
[`load_writer_job_ctx`](#landweaverserver.pipeline.job_loops.load_writer_job_ctx) | Load writer context for a job.
[`process_setup`](#landweaverserver.pipeline.job_loops.process_setup) | Perform common child-process initialization.
[`reader_loop`](#landweaverserver.pipeline.job_loops.reader_loop) | Reader worker main loop.
[`worker_loop`](#landweaverserver.pipeline.job_loops.worker_loop) | Renderer worker main loop.
[`write_profile`](#landweaverserver.pipeline.job_loops.write_profile) | Persist profile output for a worker.
[`writer_loop`](#landweaverserver.pipeline.job_loops.writer_loop) | Writer worker main loop.

##### `landweaverserver.pipeline.job_loops.load_reader_job_ctx`

```python
load_reader_job_ctx(job_id: str, shm_store: JobContextStore) -> ReaderContext
```

Load reader context for a job.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Unique job identifier. | *required*
`shm_store` | <code>[JobContextStore](#landweaverserver.pipeline.job_context.JobContextStore)</code> | Shared job context store. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ReaderContext](#landweaverserver.pipeline.worker_contexts.ReaderContext)</code> | Reader context for the requested job.

##### `landweaverserver.pipeline.job_loops.load_worker_job_ctx`

```python
load_worker_job_ctx(job_id: str, shm_store: JobContextStore) -> WorkerContext
```

Load worker context for a job.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Unique job identifier. | *required*
`shm_store` | <code>[JobContextStore](#landweaverserver.pipeline.job_context.JobContextStore)</code> | Shared job context store. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[WorkerContext](#landweaverserver.pipeline.worker_contexts.WorkerContext)</code> | Worker context for the requested job.

##### `landweaverserver.pipeline.job_loops.load_writer_job_ctx`

```python
load_writer_job_ctx(job_id: str, shm_store: JobContextStore) -> WriterContext
```

Load writer context for a job.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Unique job identifier. | *required*
`shm_store` | <code>[JobContextStore](#landweaverserver.pipeline.job_context.JobContextStore)</code> | Shared job context store. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[WriterContext](#landweaverserver.pipeline.worker_contexts.WriterContext)</code> | Writer context for the requested job.

##### `landweaverserver.pipeline.job_loops.process_setup`

```python
process_setup(shm_name: str) -> JobContextStore
```

Perform common child-process initialization.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`shm_name` | <code>[str](#str)</code> | Shared-memory name for the job-context store. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[JobContextStore](#landweaverserver.pipeline.job_context.JobContextStore)</code> | Attached job-context store for the current process.

##### `landweaverserver.pipeline.job_loops.reader_loop`

```python
reader_loop(reader_q: Queue, status_q: Queue, shm_name: str, pool_map: Mapping[str, SharedMemoryPool]) -> None
```

Reader worker main loop.

The Reader consumes ``LOAD_BLOCK`` packets, fills Pipeline-managed shared
memory blocks, and emits ``BLOCK_LOADED`` when done.

Control messages:
- ``SHUTDOWN``: close resources and exit
- ``JOB_CANCEL``: explicit no-op
- ``LOAD_BLOCK``: perform stage work

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`reader_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Reader input queue. | *required*
`status_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Status queue for completion and error reporting. | *required*
`shm_name` | <code>[str](#str)</code> | Shared-memory name for the job-context store. | *required*
`pool_map` | <code>[Mapping](#collections.abc.Mapping)[[str](#str), [SharedMemoryPool](#landweaverserver.pipeline.shared_memory.SharedMemoryPool)]</code> | Mapping of source id to Pipeline-managed input pools. | *required*

##### `landweaverserver.pipeline.job_loops.worker_loop`

```python
worker_loop(worker_q: Queue, writer_q: Queue, status_q: Queue, shm_name: str, out_pool: SharedMemoryPool, pool_map: Mapping[str, SharedMemoryPool]) -> None
```

Renderer worker main loop.

The Worker consumes ``RENDER_TILE`` packets, renders into a Pipeline-managed
output buffer, and forwards the resulting ``WRITE_TILE`` packet directly to
the writer queue.

Control messages:
- ``SHUTDOWN``: close resources and exit
- ``JOB_CANCEL``: explicit no-op
- ``RENDER_TILE``: perform stage work

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`worker_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Worker input queue. | *required*
`writer_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Writer queue for downstream output packets. | *required*
`status_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Status queue for error reporting. | *required*
`shm_name` | <code>[str](#str)</code> | Shared-memory name for the job-context store. | *required*
`out_pool` | <code>[SharedMemoryPool](#landweaverserver.pipeline.shared_memory.SharedMemoryPool)</code> | Pipeline-managed output shared-memory pool. | *required*
`pool_map` | <code>[Mapping](#collections.abc.Mapping)[[str](#str), [SharedMemoryPool](#landweaverserver.pipeline.shared_memory.SharedMemoryPool)]</code> | Mapping of source id to Pipeline-managed input pools. | *required*

##### `landweaverserver.pipeline.job_loops.write_profile`

```python
write_profile(profiler: Optional[cProfile.Profile], worker_id: str, job_id: str) -> None
```

Persist profile output for a worker.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`profiler` | <code>[Optional](#typing.Optional)[[Profile](#cProfile.Profile)]</code> | Optional profiler instance. | *required*
`worker_id` | <code>[str](#str)</code> | Identifier for the worker/process. | *required*
`job_id` | <code>[str](#str)</code> | Current job identifier. | *required*

##### `landweaverserver.pipeline.job_loops.writer_loop`

```python
writer_loop(write_q: Queue, status_q: Queue, shm_name: str, out_pool: SharedMemoryPool) -> None
```

Writer worker main loop.

The Writer consumes ``WRITE_TILE`` packets, writes rendered tiles to the
output file, and emits ``TILE_WRITTEN``. It also handles finalization and
cancellation.

Control messages:
- ``SHUTDOWN``: close resources, unlink active temp output, and exit
- ``JOB_CANCEL``: close current file, delete partial output, emit
  ``WRITER_ABORTED``
- ``JOB_DONE``: close current file and emit ``TILES_FINALIZED``
- ``WRITE_TILE``: perform stage work

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`write_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Writer input queue. | *required*
`status_q` | <code>[Queue](#multiprocessing.queues.Queue)</code> | Status queue for completion and error reporting. | *required*
`shm_name` | <code>[str](#str)</code> | Shared-memory name for the job-context store. | *required*
`out_pool` | <code>[SharedMemoryPool](#landweaverserver.pipeline.shared_memory.SharedMemoryPool)</code> | Pipeline-managed output shared-memory pool. | *required*

#### `landweaverserver.pipeline.lw_server`

#### `landweaverserver.pipeline.pipeline_orchestrator`

**Classes:**

Name | Description
---- | -----------
[`JobTelemetry`](#landweaverserver.pipeline.pipeline_orchestrator.JobTelemetry) | 
[`PipelineOrchestrator`](#landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator) | 

##### `landweaverserver.pipeline.pipeline_orchestrator.JobTelemetry`

```python
JobTelemetry(job_id: str = 'IDLE', start_time: float = 0.0, last_report_time: float = 0.0, total_tiles: int = 0, tiles_written: int = 0, op_counts: Counter = Counter(), last_op: Op = Op.TILES_FINALIZED, unknown_ops: int = 0, bad_job_ids: int = 0, pending_dependencies: dict[int, int] = dict()) -> None
```

**Functions:**

Name | Description
---- | -----------
[`print_report`](#landweaverserver.pipeline.pipeline_orchestrator.JobTelemetry.print_report) | Print a throttled runtime report for debugging.
[`reset`](#landweaverserver.pipeline.pipeline_orchestrator.JobTelemetry.reset) | Reset telemetry for a newly started job.

###### `landweaverserver.pipeline.pipeline_orchestrator.JobTelemetry.print_report`

```python
print_report(*, orchestrator: PipelineOrchestrator, interval: float = 5.0) -> None
```

Print a throttled runtime report for debugging.

###### `landweaverserver.pipeline.pipeline_orchestrator.JobTelemetry.reset`

```python
reset(job_id: str, total_tiles: int) -> None
```

Reset telemetry for a newly started job.

##### `landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator`

```python
PipelineOrchestrator(pipeline_runtime: PipelineRuntime, io_system: IOSystem, render_system: RenderSystem, idle_timeout) -> None
```

**Functions:**

Name | Description
---- | -----------
[`send_client_complete`](#landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_client_complete) | Notify the client that the output is ready.
[`send_client_error`](#landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_client_error) | Send a formatted error or warning notification to the client proxy.
[`send_client_progress`](#landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_client_progress) | Send a rendering progress update to the client.
[`send_to_worker`](#landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_to_worker) | IPC dispatch for worker queues.
[`valid_job_id`](#landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.valid_job_id) | Accept only the current active job outside cancellation.

###### `landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_client_complete`

```python
send_client_complete(request_id: str, path: Path | str) -> None
```

Notify the client that the output is ready.

###### `landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_client_error`

```python
send_client_error(request_id: str | None, message: str, severity: Severity = Severity.FATAL, report: Optional[str] = None) -> None
```

Send a formatted error or warning notification to the client proxy.

###### `landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_client_progress`

```python
send_client_progress(request_id: str, progress: float, remaining: int, message: str = '') -> None
```

Send a rendering progress update to the client.

###### `landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.send_to_worker`

```python
send_to_worker(queue_attr: str, envelope: Envelope) -> None
```

IPC dispatch for worker queues.

###### `landweaverserver.pipeline.pipeline_orchestrator.PipelineOrchestrator.valid_job_id`

```python
valid_job_id(job_id: Optional[str]) -> bool
```

Accept only the current active job outside cancellation.

#### `landweaverserver.pipeline.pipeline_runtime`

**Classes:**

Name | Description
---- | -----------
[`MemoryPlanReport`](#landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport) | Computed values used for SHM partition reporting.
[`PipelineRuntime`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime) | 

**Functions:**

Name | Description
---- | -----------
[`calculate_shm_partitions`](#landweaverserver.pipeline.pipeline_runtime.calculate_shm_partitions) | Determines the split between Static Cache and Transit Pool.
[`emit_memory_plan_report`](#landweaverserver.pipeline.pipeline_runtime.emit_memory_plan_report) | Print a detailed shared-memory plan report.

##### `landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport`

```python
MemoryPlanReport(input_slots: int, num_renderers: int, num_readers: int, num_sources: int, buffer_factor: float, static_count: int, transit_count: int, out_slots: int) -> None
```

Computed values used for SHM partition reporting.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`input_slots` | <code>[int](#int)</code> | Total input slots per source. | *required*
`num_renderers` | <code>[int](#int)</code> | Number of renderer workers. | *required*
`num_readers` | <code>[int](#int)</code> | Number of reader workers. | *required*
`num_sources` | <code>[int](#int)</code> | Number of configured input sources. | *required*
`buffer_factor` | <code>[float](#float)</code> | Transit/output buffer scaling factor. | *required*
`static_count` | <code>[int](#int)</code> | Number of static-cache slots. | *required*
`transit_count` | <code>[int](#int)</code> | Number of transit slots. | *required*
`out_slots` | <code>[int](#int)</code> | Number of output-pool slots. | *required*

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`load`](#landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport.load) | <code>[int](#int)</code> | Return the pipeline load estimate.
[`min_transit_slots`](#landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport.min_transit_slots) | <code>[int](#int)</code> | Return the minimum healthy transit-slot count.
[`static_cache_ratio`](#landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport.static_cache_ratio) | <code>[float](#float)</code> | Return the static-cache share of the input pool.

###### `landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport.load`

```python
load: int
```

Return the pipeline load estimate.

###### `landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport.min_transit_slots`

```python
min_transit_slots: int
```

Return the minimum healthy transit-slot count.

###### `landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport.static_cache_ratio`

```python
static_cache_ratio: float
```

Return the static-cache share of the input pool.

##### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime`

```python
PipelineRuntime(engine_cfg: SystemConfig, source_specs)
```

**Functions:**

Name | Description
---- | -----------
[`cancel_active_job`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.cancel_active_job) | Interrupt workers by setting the SHM state to CANCEL.
[`cleanup`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.cleanup) | Hard reclamation of all runtime resources.
[`manage_noise_engine`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.manage_noise_engine) | Register the active noise engine.
[`set_engine_idle`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.set_engine_idle) | Set the global SHM state to IDLE.
[`set_engine_shutdown`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.set_engine_shutdown) | Set the global SHM state to SHUTDOWN.
[`stop`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.stop) | Stop all worker processes and reclaim runtime resources.
[`sync_to_geography`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.sync_to_geography) | Purge SHM cache if the geographical region has changed.
[`update_context`](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.update_context) | Publish the current job contexts into the SHM side-channel.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.cancel_active_job`

```python
cancel_active_job()
```

Interrupt workers by setting the SHM state to CANCEL.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.cleanup`

```python
cleanup()
```

Hard reclamation of all runtime resources.

This unlinks shared memory segments and clears runtime-owned references.
This method is idempotent.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.manage_noise_engine`

```python
manage_noise_engine(noise_eng: NoiseEngine)
```

Register the active noise engine.

If a prior noise engine exists, its SHM is unlinked immediately to
prevent accumulation of orphaned segments.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.set_engine_idle`

```python
set_engine_idle()
```

Set the global SHM state to IDLE.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.set_engine_shutdown`

```python
set_engine_shutdown()
```

Set the global SHM state to SHUTDOWN.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.stop`

```python
stop() -> None
```

Stop all worker processes and reclaim runtime resources.

Shutdown sequence:
1. Flip the shared global state to SHUTDOWN so active workers can
   observe cancellation immediately.
2. Send one SHUTDOWN envelope per worker process.
3. Join each process gracefully, then force terminate if needed.
4. Unlink shared memory and close IPC via ``cleanup()``.

This method is idempotent.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.sync_to_geography`

```python
sync_to_geography(region_id: str)
```

Purge SHM cache if the geographical region has changed.

###### `landweaverserver.pipeline.pipeline_runtime.PipelineRuntime.update_context`

```python
update_context(job_id: str, reader_data, worker_data, writer_data)
```

Publish the current job contexts into the SHM side-channel.

This must be called before dispatching tile work.

##### `landweaverserver.pipeline.pipeline_runtime.calculate_shm_partitions`

```python
calculate_shm_partitions(total_slots: int, num_renderers: int, num_readers: int, num_sources: int, buffer_factor: float = 2.0, max_transit_ratio: float = 0.8) -> Tuple[int, int]
```

Determines the split between Static Cache and Transit Pool.

Formula:
transit_floor = ((Renderers * Sources) + Readers) * buffer_factor

##### `landweaverserver.pipeline.pipeline_runtime.emit_memory_plan_report`

```python
emit_memory_plan_report(report: MemoryPlanReport) -> None
```

Print a detailed shared-memory plan report.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`report` | <code>[MemoryPlanReport](#landweaverserver.pipeline.pipeline_runtime.MemoryPlanReport)</code> | Precomputed shared-memory plan values. | *required*

#### `landweaverserver.pipeline.shared_memory`

**Classes:**

Name | Description
---- | -----------
[`BlockPool`](#landweaverserver.pipeline.shared_memory.BlockPool) | 
[`SharedMemoryPool`](#landweaverserver.pipeline.shared_memory.SharedMemoryPool) | 
[`SlotRegistry`](#landweaverserver.pipeline.shared_memory.SlotRegistry) | 

##### `landweaverserver.pipeline.shared_memory.BlockPool`

```python
BlockPool(spec: PoolSpec, slots: int) -> None
```

**Functions:**

Name | Description
---- | -----------
[`write`](#landweaverserver.pipeline.shared_memory.BlockPool.write) | Coerces any input into the (Band, H, W) storage slot.

###### `landweaverserver.pipeline.shared_memory.BlockPool.write`

```python
write(slot_id: int, data: np.ndarray, mask: np.ndarray, inner_slices: Optional[Tuple[slice, slice]] = None, pad_data: float = 0.0, pad_mask: float = 0.0) -> SourceBlockRef
```

Coerces any input into the (Band, H, W) storage slot.
Accepts pad arguments to match RasterManager signature.

##### `landweaverserver.pipeline.shared_memory.SharedMemoryPool`

```python
SharedMemoryPool(spec: PoolSpec, slots: int, prefix: str)
```

**Functions:**

Name | Description
---- | -----------
[`acquire`](#landweaverserver.pipeline.shared_memory.SharedMemoryPool.acquire) | Modified to support non-blocking calls for eviction logic.
[`release`](#landweaverserver.pipeline.shared_memory.SharedMemoryPool.release) | Returns a slot to the 'True Free' pool.
[`write_at_slot`](#landweaverserver.pipeline.shared_memory.SharedMemoryPool.write_at_slot) | Directly writes to a specific slot without managing acquisition.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`data_buf`](#landweaverserver.pipeline.shared_memory.SharedMemoryPool.data_buf) | <code>[ndarray](#numpy.ndarray)</code> | Process-safe access to the Value buffer.
[`mask_buf`](#landweaverserver.pipeline.shared_memory.SharedMemoryPool.mask_buf) | <code>[ndarray](#numpy.ndarray)</code> | Process-safe access to the Validity buffer.

###### `landweaverserver.pipeline.shared_memory.SharedMemoryPool.data_buf`

```python
data_buf: np.ndarray
```

Process-safe access to the Value buffer.

###### `landweaverserver.pipeline.shared_memory.SharedMemoryPool.mask_buf`

```python
mask_buf: np.ndarray
```

Process-safe access to the Validity buffer.

###### `landweaverserver.pipeline.shared_memory.SharedMemoryPool.acquire`

```python
acquire(timeout = WKR_TIMEOUT, block: bool = True)
```

Modified to support non-blocking calls for eviction logic.

###### `landweaverserver.pipeline.shared_memory.SharedMemoryPool.release`

```python
release(i)
```

Returns a slot to the 'True Free' pool.

###### `landweaverserver.pipeline.shared_memory.SharedMemoryPool.write_at_slot`

```python
write_at_slot(slot_id: int, data: np.ndarray, mask: np.ndarray)
```

Directly writes to a specific slot without managing acquisition.

##### `landweaverserver.pipeline.shared_memory.SlotRegistry`

```python
SlotRegistry(pool_map: Dict[SourceKey, SharedMemoryPool], context_id: str, static_count: int)
```

**Functions:**

Name | Description
---- | -----------
[`start_session`](#landweaverserver.pipeline.shared_memory.SlotRegistry.start_session) | Reset peak trackers for the new job.

###### `landweaverserver.pipeline.shared_memory.SlotRegistry.start_session`

```python
start_session()
```

Reset peak trackers for the new job.

#### `landweaverserver.pipeline.system_config`

**Classes:**

Name | Description
---- | -----------
[`SystemConfig`](#landweaverserver.pipeline.system_config.SystemConfig) | 

**Functions:**

Name | Description
---- | -----------
[`to_enum_sys`](#landweaverserver.pipeline.system_config.to_enum_sys) | Converts YAML strings to their corresponding Enum values with helpful hints.

##### `landweaverserver.pipeline.system_config.SystemConfig`

```python
SystemConfig(defs: Dict[str, Any], source_specs: Dict[SourceKey, SourceRndrSpec]) -> None
```

**Functions:**

Name | Description
---- | -----------
[`get`](#landweaverserver.pipeline.system_config.SystemConfig.get) | Access nested engine settings using dot notation.
[`load_engine_specs`](#landweaverserver.pipeline.system_config.SystemConfig.load_engine_specs) | ROUTINE 0: Cold Boot Loader.

###### `landweaverserver.pipeline.system_config.SystemConfig.get`

```python
get(path: str, default: Any = None) -> Any
```

Access nested engine settings using dot notation.
Example: cfg.get_setting("system.socket_path")

###### `landweaverserver.pipeline.system_config.SystemConfig.load_engine_specs`

```python
load_engine_specs(engine_config_path: Path) -> 'SystemConfig'
```

ROUTINE 0: Cold Boot Loader.
Parses settings yml to define the capacity of the machine.
This is used to initialize EngineResources and SHM pools.

##### `landweaverserver.pipeline.system_config.to_enum_sys`

```python
to_enum_sys(key_cls, value)
```

Converts YAML strings to their corresponding Enum values with helpful hints.

#### `landweaverserver.pipeline.tile_dispatcher`

**Classes:**

Name | Description
---- | -----------
[`DispatchResult`](#landweaverserver.pipeline.tile_dispatcher.DispatchResult) | Result of attempting to dispatch a single tile.
[`TileDispatcher`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher) | Dispatch tiles into the read/render pipeline.

##### `landweaverserver.pipeline.tile_dispatcher.DispatchResult`

```python
DispatchResult(tile_id: Optional[int], read_packets: List[Envelope], render_packet: Optional[RenderPacket]) -> None
```

Result of attempting to dispatch a single tile.

This is the dispatcher's handoff object back to the orchestrator. A tile
may require one or more source-block reads before it can be rendered.

There are two main cases:

1. Cache miss path
   - ``read_packets`` contains one or more ``LOAD_BLOCK`` envelopes
   - ``render_packet`` is ``None`` until all required source blocks arrive

2. Cache hit / immediate render path
   - ``read_packets`` is empty
   - ``render_packet`` is ready immediately because every source block was
     already present in the shared-memory cache

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`tile_id` | <code>[Optional](#typing.Optional)[[int](#int)]</code> | Tile identifier assigned by enumerating the current window list. ``None`` means no more tiles are available. | *required*
`read_packets` | <code>[List](#typing.List)[[Envelope](#landweaverserver.common.ipc_packets.Envelope)]</code> | Reader work packets required before the tile can render. | *required*
`render_packet` | <code>[Optional](#typing.Optional)[[RenderPacket](#landweaverserver.common.ipc_packets.RenderPacket)]</code> | Fully assembled render packet when the tile is ready immediately, otherwise ``None``. | *required*

##### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher`

```python
TileDispatcher(*, runtime: PipelineRuntime, max_in_flight: int = 10) -> None
```

Dispatch tiles into the read/render pipeline.

A render tile depends on blocks from every configured source. The dispatcher
is responsible for:

- walking the tile/window list for the active job
- deciding whether each required source block is already cached
- emitting reader requests for cache misses
- tracking per-tile pending source-block counts
- creating a ``RenderPacket`` once a tile has all required inputs
- releasing source-block slot references after a tile is written

This is the orchestrator's tile-level state machine for
"what inputs are still needed before tile X can render?"

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`runtime`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.runtime) |  | Pipeline runtime containing worker queues and the shared-memory slot registry.
[`max_tiles_in_flight`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.max_tiles_in_flight) |  | Maximum number of tiles to prime into the pipeline before the steady-state event loop takes over.
[`unk_block_read`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.unk_block_read) |  | Count of late/unknown block completions whose tile is no longer tracked. This is mainly diagnostic.
[`active_tiles`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.active_tiles) | <code>[Dict](#typing.Dict)[[int](#int), [dict](#dict)]</code> | Per-tile tracking table keyed by tile_id. Each entry keeps the tile window, block map, and number of source blocks still pending.
[`current_tile_iterator`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.current_tile_iterator) | <code>[Optional](#typing.Optional)[[Iterable](#typing.Iterable)[[Tuple](#typing.Tuple)[[int](#int), [Window](#rasterio.windows.Window)]]]</code> | Enumerator over the active job's window list.
[`current_job_manifest`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.current_job_manifest) | <code>[Optional](#typing.Optional)[[JobManifest](#landweaverserver.pipeline.job_control.JobManifest)]</code> | Manifest for the active job, or ``None`` when idle.

**Functions:**

Name | Description
---- | -----------
[`abort_job`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.abort_job) | Release all active tile resources and clear dispatcher job state.
[`dispatch_next_tile`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.dispatch_next_tile) | Dispatch the next tile from the active iterator.
[`flush_queues`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.flush_queues) | Best-effort drain of worker-input queues before a new job starts.
[`get_cached_tile_render_packet`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.get_cached_tile_render_packet) | Return a render packet if a tracked tile has no pending reads.
[`get_priming_list`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.get_priming_list) | Prime the pipeline with up to ``max_tiles_in_flight`` tiles.
[`initialize_job`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.initialize_job) | Reset dispatcher state for a newly started job.
[`on_source_block_loaded`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.on_source_block_loaded) | Record completion of one source-block load for a tile.
[`on_tile_written`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.on_tile_written) | Release all source-block slot references for a completed tile.
[`rect_from_window`](#landweaverserver.pipeline.tile_dispatcher.TileDispatcher.rect_from_window) | Convert a Rasterio window into an integer ``WindowRect``.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`runtime` | <code>[PipelineRuntime](#landweaverserver.pipeline.pipeline_runtime.PipelineRuntime)</code> | Active pipeline runtime used for queues and cache/slot management. | *required*
`max_in_flight` | <code>[int](#int)</code> | Number of tiles to pre-dispatch when a new job starts. | <code>10</code>

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.abort_job`

```python
abort_job() -> None
```

Release all active tile resources and clear dispatcher job state.

This is used when a job is canceled or aborted after tiles have already
been dispatched. Every tracked source-block slot reference is released,
and all current-job dispatcher state is cleared.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.dispatch_next_tile`

```python
dispatch_next_tile(job_id: str) -> DispatchResult
```

Dispatch the next tile from the active iterator.

For each source required by the active job, this method asks the slot
registry for a slot. If the block is already cached, no reader request is
emitted for that source. Otherwise, a ``LOAD_BLOCK`` request is generated.

The tile is then entered into ``active_tiles`` with a pending block count.
If every source block was already cached, the tile can be rendered
immediately and a ``RenderPacket`` is returned.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Active job identifier. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[DispatchResult](#landweaverserver.pipeline.tile_dispatcher.DispatchResult)</code> | A ``DispatchResult`` describing the next work to issue. If no more
<code>[DispatchResult](#landweaverserver.pipeline.tile_dispatcher.DispatchResult)</code> | tiles are available, returns a result with ``tile_id=None``.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.flush_queues`

```python
flush_queues() -> None
```

Best-effort drain of worker-input queues before a new job starts.

This is defensive cleanup to reduce the chance of stale read/render work
from a previous job remaining in worker input queues.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.get_cached_tile_render_packet`

```python
get_cached_tile_render_packet(job_id: str, tile_id: int) -> Optional[RenderPacket]
```

Return a render packet if a tracked tile has no pending reads.

This supports the fast path where all source blocks were already cached
when the tile was dispatched.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Active job identifier. | *required*
`tile_id` | <code>[int](#int)</code> | Tile to inspect. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Optional](#typing.Optional)[[RenderPacket](#landweaverserver.common.ipc_packets.RenderPacket)]</code> | A ``RenderPacket`` if the tile is fully ready, else ``None``.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.get_priming_list`

```python
get_priming_list(job_id: str) -> List[DispatchResult]
```

Prime the pipeline with up to ``max_tiles_in_flight`` tiles.

This is used immediately after job startup to create the initial burst of
reader and renderer work. After priming, the orchestrator's main loop
continues the pipeline incrementally as blocks load and tiles complete.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Active job identifier. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[List](#typing.List)[[DispatchResult](#landweaverserver.pipeline.tile_dispatcher.DispatchResult)]</code> | Dispatch results for the initial batch of tiles. Each result may
<code>[List](#typing.List)[[DispatchResult](#landweaverserver.pipeline.tile_dispatcher.DispatchResult)]</code> | contain reader packets, an immediate render packet, or both/neither
<code>[List](#typing.List)[[DispatchResult](#landweaverserver.pipeline.tile_dispatcher.DispatchResult)]</code> | depending on cache state.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.initialize_job`

```python
initialize_job(job_manifest: JobManifest, win_list: List[rasterio.windows.Window]) -> None
```

Reset dispatcher state for a newly started job.

This clears any prior active-tile bookkeeping, installs the new manifest,
resets the tile iterator, and best-effort drains stale worker-input
queues before the next job begins.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_manifest` | <code>[JobManifest](#landweaverserver.pipeline.job_control.JobManifest)</code> | Manifest describing the active render job. | *required*
`win_list` | <code>[List](#typing.List)[[Window](#rasterio.windows.Window)]</code> | Ordered list of output windows/tiles to process. | *required*

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.on_source_block_loaded`

```python
on_source_block_loaded(job_id: str, tile_id: int, read_duration: float = 0.0) -> Optional[RenderPacket]
```

Record completion of one source-block load for a tile.

Each source block required by a tile decrements the tile's pending count
when it arrives. Once that count reaches zero, the tile is ready to be
rendered and a ``RenderPacket`` is returned.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`job_id` | <code>[str](#str)</code> | Active job identifier. | *required*
`tile_id` | <code>[int](#int)</code> | Tile whose source block has finished loading. | *required*
`read_duration` | <code>[float](#float)</code> | Time spent loading this source block. Currently accepted for future accounting, though not accumulated here. | <code>0.0</code>

**Returns:**

Type | Description
---- | -----------
<code>[Optional](#typing.Optional)[[RenderPacket](#landweaverserver.common.ipc_packets.RenderPacket)]</code> | A ``RenderPacket`` if this completion makes the tile render-ready,
<code>[Optional](#typing.Optional)[[RenderPacket](#landweaverserver.common.ipc_packets.RenderPacket)]</code> | otherwise ``None``.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the pending block count underflows, indicating an internal accounting error or duplicate completion event.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.on_tile_written`

```python
on_tile_written(tile_id: int) -> bool
```

Release all source-block slot references for a completed tile.

Once the writer has fully committed a tile to output, the dispatcher
releases all source-block slot references associated with that tile so
the shared-memory registry can reuse them.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`tile_id` | <code>[int](#int)</code> | Tile that has been fully written. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[bool](#bool)</code> | ``True`` if the tile existed and resources were released, else
<code>[bool](#bool)</code> | ``False``.

###### `landweaverserver.pipeline.tile_dispatcher.TileDispatcher.rect_from_window`

```python
rect_from_window(w: Window) -> WindowRect
```

Convert a Rasterio window into an integer ``WindowRect``.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`w` | <code>[Window](#rasterio.windows.Window)</code> | Rasterio window. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[WindowRect](#landweaverserver.common.ipc_packets.WindowRect)</code> | Tuple of ``(col_off, row_off, width, height)`` as integers.

#### `landweaverserver.pipeline.worker_context_base`

**Classes:**

Name | Description
---- | -----------
[`HasJobId`](#landweaverserver.pipeline.worker_context_base.HasJobId) | Protocol for payloads that carry a job_id.
[`WorkerContextBase`](#landweaverserver.pipeline.worker_context_base.WorkerContextBase) | Base class for process-local worker job context.

**Functions:**

Name | Description
---- | -----------
[`close_worker_ctx`](#landweaverserver.pipeline.worker_context_base.close_worker_ctx) | Best-effort cleanup for a worker context.
[`get_payload_job_id`](#landweaverserver.pipeline.worker_context_base.get_payload_job_id) | Return the job_id from a packet payload.
[`sync_ctx_for_packet`](#landweaverserver.pipeline.worker_context_base.sync_ctx_for_packet) | Synchronize local worker context against the authoritative SHM job header.

##### `landweaverserver.pipeline.worker_context_base.HasJobId`

Bases: <code>[Protocol](#typing.Protocol)</code>

Protocol for payloads that carry a job_id.

##### `landweaverserver.pipeline.worker_context_base.WorkerContextBase`

```python
WorkerContextBase(job_id: str) -> None
```

Base class for process-local worker job context.

**Functions:**

Name | Description
---- | -----------
[`close_local_resources`](#landweaverserver.pipeline.worker_context_base.WorkerContextBase.close_local_resources) | Close process-local resources for this job.
[`matches_job_id`](#landweaverserver.pipeline.worker_context_base.WorkerContextBase.matches_job_id) | Return whether this context belongs to the requested job.
[`open_local_resources`](#landweaverserver.pipeline.worker_context_base.WorkerContextBase.open_local_resources) | Open process-local resources for this job.

###### `landweaverserver.pipeline.worker_context_base.WorkerContextBase.close_local_resources`

```python
close_local_resources() -> None
```

Close process-local resources for this job.

###### `landweaverserver.pipeline.worker_context_base.WorkerContextBase.matches_job_id`

```python
matches_job_id(job_id: str) -> bool
```

Return whether this context belongs to the requested job.

###### `landweaverserver.pipeline.worker_context_base.WorkerContextBase.open_local_resources`

```python
open_local_resources() -> None
```

Open process-local resources for this job.

##### `landweaverserver.pipeline.worker_context_base.close_worker_ctx`

```python
close_worker_ctx(ctx: Optional[WorkerContextBase]) -> None
```

Best-effort cleanup for a worker context.

##### `landweaverserver.pipeline.worker_context_base.get_payload_job_id`

```python
get_payload_job_id(payload: Any) -> str
```

Return the job_id from a packet payload.

##### `landweaverserver.pipeline.worker_context_base.sync_ctx_for_packet`

```python
sync_ctx_for_packet(*, ctx: Optional[CTX], packet_job_id: str, shm_store: JobContextStore, load_ctx: Callable[[str, JobContextStore], CTX], err_prefix: str) -> Optional[CTX]
```

Synchronize local worker context against the authoritative SHM job header.

#### `landweaverserver.pipeline.worker_contexts`

**Classes:**

Name | Description
---- | -----------
[`ReaderContext`](#landweaverserver.pipeline.worker_contexts.ReaderContext) | Job settings for reader execution.
[`WorkerContext`](#landweaverserver.pipeline.worker_contexts.WorkerContext) | Job settings for worker execution.
[`WriterContext`](#landweaverserver.pipeline.worker_contexts.WriterContext) | Job settings for writer execution.

##### `landweaverserver.pipeline.worker_contexts.ReaderContext`

```python
ReaderContext(job_id: str, render_cfg: RenderConfig, anchor_key: SourceKey, source_paths: dict[SourceKey, Path]) -> None
```

Bases: <code>[WorkerContextBase](#landweaverserver.pipeline.worker_context_base.WorkerContextBase)</code>

Job settings for reader execution.

**Functions:**

Name | Description
---- | -----------
[`close_local_resources`](#landweaverserver.pipeline.worker_contexts.ReaderContext.close_local_resources) | close file handles.
[`open_local_resources`](#landweaverserver.pipeline.worker_contexts.ReaderContext.open_local_resources) | create the IOManager and open the file handles.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`io`](#landweaverserver.pipeline.worker_contexts.ReaderContext.io) | <code>[IOManager](#landweaverserver.pipeline.io_manager.IOManager)</code> | DIFFERENCE: This property now triggers its own initialization

###### `landweaverserver.pipeline.worker_contexts.ReaderContext.io`

```python
io: IOManager
```

DIFFERENCE: This property now triggers its own initialization
if it finds that the process-local IOManager is missing.

###### `landweaverserver.pipeline.worker_contexts.ReaderContext.close_local_resources`

```python
close_local_resources() -> None
```

close file handles.

###### `landweaverserver.pipeline.worker_contexts.ReaderContext.open_local_resources`

```python
open_local_resources() -> None
```

create the IOManager and open the file handles.

##### `landweaverserver.pipeline.worker_contexts.WorkerContext`

```python
WorkerContext(job_id: str, render_cfg: RenderConfig, themes: Any, compositor: Any, pipeline: Any, anchor_key: SourceKey, surface_inputs: Set[Any], resources: Any, noise_registry: Any, trace_pixel: tuple[int, int] | None = None, pixel_trace_path: Path | None = None) -> None
```

Job settings for worker execution.

##### `landweaverserver.pipeline.worker_contexts.WriterContext`

```python
WriterContext(job_id: str, output_path: Path, output_profile: dict[str, Any], write_offset_row: int = 0, write_offset_col: int = 0) -> None
```

Bases: <code>[WorkerContextBase](#landweaverserver.pipeline.worker_context_base.WorkerContextBase)</code>

Job settings for writer execution.

**Functions:**

Name | Description
---- | -----------
[`close_local_resources`](#landweaverserver.pipeline.worker_contexts.WriterContext.close_local_resources) | Gracefully close the Rasterio handle.
[`open_local_resources`](#landweaverserver.pipeline.worker_contexts.WriterContext.open_local_resources) | open the .tmp file for writing.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`dst`](#landweaverserver.pipeline.worker_contexts.WriterContext.dst) |  | Self-healing property: Opens the file handle if missing in this process.

###### `landweaverserver.pipeline.worker_contexts.WriterContext.dst`

```python
dst
```

Self-healing property: Opens the file handle if missing in this process.

###### `landweaverserver.pipeline.worker_contexts.WriterContext.close_local_resources`

```python
close_local_resources() -> None
```

Gracefully close the Rasterio handle.

###### `landweaverserver.pipeline.worker_contexts.WriterContext.open_local_resources`

```python
open_local_resources() -> None
```

open the .tmp file for writing.

### `landweaverserver.render`

**Modules:**

Name | Description
---- | -----------
[`color_ramp`](#landweaverserver.render.color_ramp) | 
[`color_ramp_hsv`](#landweaverserver.render.color_ramp_hsv) | 
[`compositing_engine`](#landweaverserver.render.compositing_engine) | 
[`compositing_library`](#landweaverserver.render.compositing_library) | Create and combine map layers into a finished cartographic image.
[`config_document`](#landweaverserver.render.config_document) | Generic, validated YAML configuration document for server-side reading.
[`factor_engine`](#landweaverserver.render.factor_engine) | 
[`factor_library`](#landweaverserver.render.factor_library) | Raster factor operations for rendering.
[`file_resolver`](#landweaverserver.render.file_resolver) | Resolve logical supporting-file names in render configurations.
[`input_manifest`](#landweaverserver.render.input_manifest) | Read LiteBuild profile manifests for LandWeaver raster input resolution.
[`job_resolver`](#landweaverserver.render.job_resolver) | 
[`noise_engine`](#landweaverserver.render.noise_engine) | Generate and manage shared-memory caches for production noise.
[`noise_library`](#landweaverserver.render.noise_library) | Generate and sample configurable seamless noise for raster rendering.
[`pixel_trace`](#landweaverserver.render.pixel_trace) | Collect actual RGB neighborhoods for one render tile.
[`preview_extent`](#landweaverserver.render.preview_extent) | Shared raster preview geometry for Render and Build workflows.
[`qml_palette`](#landweaverserver.render.qml_palette) | 
[`render_config`](#landweaverserver.render.render_config) | Render-specific configuration document.
[`render_report`](#landweaverserver.render.render_report) | 
[`render_structure_analyzer`](#landweaverserver.render.render_structure_analyzer) | Describe the active LandWeaver rendering structure without raster processing.
[`render_system`](#landweaverserver.render.render_system) | 
[`render_task`](#landweaverserver.render.render_task) | 
[`resource_resolver`](#landweaverserver.render.resource_resolver) | Resolve the runtime resources required by a render job.
[`source_resolver`](#landweaverserver.render.source_resolver) | Resolve raster sources declared by standalone or LiteBuild configurations.
[`spatial_math`](#landweaverserver.render.spatial_math) | 
[`specs`](#landweaverserver.render.specs) | 
[`surface_engine`](#landweaverserver.render.surface_engine) | 
[`surface_library`](#landweaverserver.render.surface_library) | Create the RGB color surfaces used in the final map.
[`task_routines`](#landweaverserver.render.task_routines) | 
[`theme_engine`](#landweaverserver.render.theme_engine) | 
[`utils`](#landweaverserver.render.utils) | 

#### `landweaverserver.render.color_ramp`

**Classes:**

Name | Description
---- | -----------
[`ColorRamp`](#landweaverserver.render.color_ramp.ColorRamp) | Functionality for managing GDALDEM color text files,

**Functions:**

Name | Description
---- | -----------
[`clip`](#landweaverserver.render.color_ramp.clip) | Clamp a value between min_value and max_value.
[`extrap`](#landweaverserver.render.color_ramp.extrap) | Perform integer linear extrapolation using a and b. Clip to min and max.
[`interp`](#landweaverserver.render.color_ramp.interp) | Perform integer linear interpolation between a and b.

##### `landweaverserver.render.color_ramp.ColorRamp`

```python
ColorRamp(verbose = 3)
```

Functionality for managing GDALDEM color text files,
which are used to define color reliefs for elevation data. These files
consist of rows specifying color mappings for elevation levels. This class adds
support for GDALDEM color files: load, save, update elevation-color.

Color File Format:
- Each line in the file can be one of the following:
    1. A metadata line, beginning with "#" (comment) or "nv" (no-data value).
    2. A color mapping line, with the format:
       "<elevation> <red> <green> <blue> [<alpha>]"
       - `<elevation>`: Integer or float representing the elevation level.
       - `<red>`, `<green>`, `<blue>`: Integers (0-255) representing the RGB color.
       - `<alpha>` (optional): Integer (0-255) representing the opacity.

Attributes:
- misc_lines: A list to store metadata lines such as comments or 'nv' lines.
- _data: The base color data. A list of tuples, where each tuple represents an elevation
level and its
associated color values.

Methods:
- load(path): Loads and parses the GDAL color text file, storing color mappings in
`_data` and metadata in `misc_lines`.
- save(): Saves the current state  to the GDAL color text file, including both color
mappings and metadata.
- update(): Marks the file as having unsaved changes.
- interpolate(idx): Return an interpolated color row for insertion above row_idx.
- delete(idx): Removes the color mapping row at the specified index in `_data`.

**Functions:**

Name | Description
---- | -----------
[`format_gdal_line`](#landweaverserver.render.color_ramp.ColorRamp.format_gdal_line) | Format the elevation and colors into a tuple
[`interpolate`](#landweaverserver.render.color_ramp.ColorRamp.interpolate) | Return a color row interpolated between idx row and the previous row unless:
[`update_line`](#landweaverserver.render.color_ramp.ColorRamp.update_line) | Update a line in _data with a new elevation and/or new colors. This

###### `landweaverserver.render.color_ramp.ColorRamp.format_gdal_line`

```python
format_gdal_line(elevation: int | float, r: int, g: int, b: int, a: int | None = None) -> tuple[int | float, int, int, int, int | None]
```

Format the elevation and colors into a tuple

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`elevation` | <code>[int](#int) or [float](#float)</code> | Elevation value | *required*
`r` | <code>[int](#int)</code> | Red color value | *required*
`g` | <code>[int](#int)</code> | Green color value | *required*
`b` | <code>[int](#int)</code> | Blue color value | *required*
`a` | <code>[int](#int)</code> | Alpha (opacity) value | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[int](#int) \| [float](#float), [int](#int), [int](#int), [int](#int), [int](#int) \| None]</code> | Elevation, red, green, blue, and optional alpha values.

###### `landweaverserver.render.color_ramp.ColorRamp.interpolate`

```python
interpolate(row_idx: int) -> list[int | float | None]
```

Return a color row interpolated between idx row and the previous row unless:
1) If there is only one row, return a duplicate of that row.
2) If idx is the first row, extrapolate using the first and next row.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`row_idx` | <code>[int](#int)</code> | Interpolate/extrapolate a new row above row_idx. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[list](#list)[[int](#int) \| [float](#float) \| None]</code> | A new interpolated/extrapolated row containing elevation and color values.

###### `landweaverserver.render.color_ramp.ColorRamp.update_line`

```python
update_line(idx, elevation = None, colors = None)
```

Update a line in _data with a new elevation and/or new colors. This
can update the colors or the elevation or both.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`idx` | <code>[int](#int)</code> | Index of the line to update. | *required*
`elevation` | <code>[int](#int)</code> | New elevation value. | <code>None</code>
`colors` | <code>[list](#list)</code> | List of new RGB(A) color values. | <code>None</code>

##### `landweaverserver.render.color_ramp.clip`

```python
clip(value, min_value, max_value)
```

Clamp a value between min_value and max_value.

##### `landweaverserver.render.color_ramp.extrap`

```python
extrap(a, b, minv = None, maxv = None)
```

Perform integer linear extrapolation using a and b. Clip to min and max.

##### `landweaverserver.render.color_ramp.interp`

```python
interp(a, b)
```

Perform integer linear interpolation between a and b.

#### `landweaverserver.render.color_ramp_hsv`

**Functions:**

Name | Description
---- | -----------
[`adjust_elevation`](#landweaverserver.render.color_ramp_hsv.adjust_elevation) | Scales the elevation value for each data row in a color table.
[`adjust_hsv`](#landweaverserver.render.color_ramp_hsv.adjust_hsv) | Adjusts Hue, Saturation, and Value (HSV) for a single color with advanced controls.
[`create_rgb_ramp`](#landweaverserver.render.color_ramp_hsv.create_rgb_ramp) | Create a constant-color GDAL color-relief ramp file from an RGB hex string.
[`get_ramp_from_yml`](#landweaverserver.render.color_ramp_hsv.get_ramp_from_yml) | Read the YAML settings for the named ramp. Four modes are supported:
[`hsv_shift_colors`](#landweaverserver.render.color_ramp_hsv.hsv_shift_colors) | Applies HSV transformations to a structured list of color data.
[`new_color_ramp`](#landweaverserver.render.color_ramp_hsv.new_color_ramp) | Reads the color definitions from a color ramp file and updates
[`parse_gdal_line`](#landweaverserver.render.color_ramp_hsv.parse_gdal_line) | Parses a single line from a GDAL color ramp file.
[`parse_rgb`](#landweaverserver.render.color_ramp_hsv.parse_rgb) | Parse an RGB hex color string into an (R, G, B) tuple.
[`read_color_ramp`](#landweaverserver.render.color_ramp_hsv.read_color_ramp) | Reads and parses a GDAL color ramp file into a structured list.
[`read_yml_settings`](#landweaverserver.render.color_ramp_hsv.read_yml_settings) | Read a ramp entry from a ramps YAML file and normalize it.
[`write_color_file`](#landweaverserver.render.color_ramp_hsv.write_color_file) | Writes a structured color table to a GDAL color ramp file.

##### `landweaverserver.render.color_ramp_hsv.adjust_elevation`

```python
adjust_elevation(color_table: list, elev_adjust: float) -> list
```

Scales the elevation value for each data row in a color table.

This function iterates through the structured color table. For lines that
contain color data, it multiplies the elevation value by the provided
'elev_adjust'. Non-data lines (like comments) are passed through unchanged.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`color_table` | <code>[list](#list)</code> | A list of tuples, where each tuple represents a line from a GDAL color file, e.g., (True, (elev, r, g, b, a)) for a data line, or (False, "# a comment") for a non-data line. | *required*
`elev_adjust` | <code>[float](#float)</code> | A multiplier to apply to each elevation value. - 1.0 results in no change. - > 1.0 increases the elevation values. - < 1.0 decreases the elevation values. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[list](#list)</code> | A new list with the adjusted elevation data, preserving non-data lines.

##### `landweaverserver.render.color_ramp_hsv.adjust_hsv`

```python
adjust_hsv(h: float, s: float, v: float, saturation_multiplier: float, shadow_adjust: float, mid_adjust: float, highlight_adjust: float, min_hue: float, max_hue: float, target_hue: float) -> tuple[float, float, float]
```

Adjusts Hue, Saturation, and Value (HSV) for a single color with advanced controls.

This function goes beyond a simple linear adjustment. It uses a weighted
approach to modify brightness and is carefully designed to prevent the
unintended colorization of neutral tones (greys, whites, blacks) when
shifting hues.

The key adjustment steps are:

1.  **Brightness (Value):** The brightness adjustment is not uniform. It is
    applied as a weighted blend based on the color's original brightness,
    allowing for separate, targeted control over shadows, mid-tones, and
    highlights.
2.  **Hue:**
    The hue shift is moderated by two factors:
    A **"fade factor"** based on the color's original saturation and
    brightness, which protects neutral tones (greys, whites, blacks).
    A **"range weight"** that creates a smooth falloff, applying the
    strongest hue shift to colors at the center of the `min/max-hue`
    range and a weaker shift to colors near the edges.
    This handles wrapping around the 360-degree color wheel (e.g., a range from 330 to 30) and
    will shift in the shorter direction.
3.  **Saturation:** The saturation is adjusted with a direct multiplier.

All final HSV values are clamped to the valid [0.0, 1.0] range.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`h` | <code>[float](#float)</code> | The original Hue (0.0 to 1.0). | *required*
`s` | <code>[float](#float)</code> | The original Saturation (0.0 to 1.0). | *required*
`v` | <code>[float](#float)</code> | The original Value/Brightness (0.0 to 1.0). | *required*
`saturation_multiplier` | <code>[float](#float)</code> | Multiplies the saturation. `> 1.0` increases vividness, `< 1.0` desaturates. | *required*
`shadow_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of dark colors. | *required*
`mid_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of mid-range colors. | *required*
`highlight_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of light colors. | *required*
`min_hue` | <code>[float](#float)</code> | The lower bound of the hue range to adjust (0-360). | *required*
`max_hue` | <code>[float](#float)</code> | The upper bound of the hue range to adjust (0-360). | *required*
`target_hue` | <code>[float](#float)</code> | The target hue that colors in the range will be shifted towards (0-360). | *required*

**Returns:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[float](#float), [float](#float), [float](#float)]</code> | A tuple containing the new (h, s, v) values, each clamped between 0.0 and 1.0.

##### `landweaverserver.render.color_ramp_hsv.create_rgb_ramp`

```python
create_rgb_ramp(filename: str | Path, hex_color: str) -> List
```

Create a constant-color GDAL color-relief ramp file from an RGB hex string.

The output ramp contains two stops with identical RGBA values:

    -10000 R G B 255
     10000 R G B 255

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`filename` | <code>[str](#str) \| [Path](#pathlib.Path)</code> | Output ramp file path to write. | *required*
`hex_color` | <code>[str](#str)</code> | RGB hex string like "EDEFF0" or "#EDEFF0". | *required*

**Returns:**

Type | Description
---- | -----------
<code>[List](#typing.List)</code> | The written ramp file contents as a list.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If `hex_color` is invalid.
<code>[OSError](#OSError)</code> | If the file cannot be written.

##### `landweaverserver.render.color_ramp_hsv.get_ramp_from_yml`

```python
get_ramp_from_yml(ramp_name: str, ramps_yml_settings: str, base_ramp: str, output_path: str | None) -> tuple[str | None, str | None]
```

Read the YAML settings for the named ramp. Four modes are supported:
1. file - reads the filename configured
2. color - creates a ramp with the configured color
3. hsv - Generates a new color ramp by applying configured HSV shift factors
4. dynamic - Defers ramp creation to the caller.

Sample YAML:
RAMPS:
    humid_color_ramp:
      mode: hsv
      saturation: 1.0
      shadow-adjust: 0
      mid-adjust: 0
      highlight-adjust: 0
      min-hue: 0
      max-hue: 0
      target-hue: 0
      elev-adjust: 1.0
    snow_color_ramp:
       mode: color
       color: EF3E15
    arid_color_ramp:
      mode: file
      file: arid_color.txt

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`ramp_name` | <code>[str](#str)</code> | The key in the YAML file to use (e.g. 'humid_color_ramp'). | *required*
`ramps_yml_settings` | <code>[str](#str)</code> | Path to the YAML file containing ramp  definitions. | *required*
`base_ramp` | <code>[str](#str)</code> | Path to the master color text file to be adjusted. | *required*
`output_path` | <code>[str](#str) \| None</code> | Output file path for generated ramps. HSV mode permits None to skip writing; color mode requires a path. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[str](#str) \| None</code> | The ramp mode and color-table filename or output path. The path is
<code>[str](#str) \| None</code> | None for dynamic mode or HSV mode without an output path. The fallback
<code>[tuple](#tuple)[[str](#str) \| None, [str](#str) \| None]</code> | return is (None, None).

**Raises:**

Type | Description
---- | -----------
<code>[FileNotFoundError](#FileNotFoundError)</code> | If the YAML file or Base Input file does not exist.
<code>[ValueError](#ValueError)</code> | If the ramp_name is not found in the YAML.

##### `landweaverserver.render.color_ramp_hsv.hsv_shift_colors`

```python
hsv_shift_colors(color_table: list, saturation_multiplier: float = 1.0, shadow_adjust: float = 0.0, mid_adjust: float = 0.0, highlight_adjust: float = 0.0, min_hue: float = 0.0, max_hue: float = 0.0, target_hue: float = 0.0) -> list
```

Applies HSV transformations to a structured list of color data.

This function iterates through a table of parsed color ramp lines. For each line
containing color data, it converts the RGB values to HSV, applies all specified
adjustments, converts the result back to RGB, and stores it. Non-color lines
(like comments) are preserved in their original form.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`color_table` | <code>[list](#list)</code> | A list of tuples, where each tuple represents a line from a GDAL color file, e.g., (True, (elev, r, g, b, a)) for a data line, or (False, "# a comment") for a non-data line. | *required*
`saturation_multiplier` | <code>[float](#float)</code> | Multiplies the saturation of each color. - 1.0 = no change. - > 1.0 = increases saturation. - < 1.0 = decreases saturation. | <code>1.0</code>
`shadow_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of dark colors. | <code>0.0</code>
`mid_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of mid-range colors. | <code>0.0</code>
`highlight_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of light colors. | <code>0.0</code>
`min_hue` | <code>[float](#float)</code> | The lower bound (degrees, 0-360) of the hue range to adjust. | <code>0.0</code>
`max_hue` | <code>[float](#float)</code> | The upper bound (degrees, 0-360) of the hue range to adjust. | <code>0.0</code>
`target_hue` | <code>[float](#float)</code> | The target hue (degrees, 0-360) to shift towards. | <code>0.0</code>

**Returns:**

Type | Description
---- | -----------
<code>[list](#list)</code> | A new list with the adjusted color data, preserving non-data lines.

##### `landweaverserver.render.color_ramp_hsv.new_color_ramp`

```python
new_color_ramp(color_ramp_file: str, output_path: str, saturation_multiplier: float, shadow_adjust: float, mid_adjust: float, highlight_adjust: float, min_hue: float, max_hue: float, target_hue: float, elev_adjust: float) -> List
```

Reads the color definitions from a color ramp file and updates
saturation,  hues, or  brightness and writes file (optional). This allows you to have one master
color-relief file and create variants that align with the overall elevation and coloration of
the original.
1) Reads a color ramp file (gdaldem color-relief format)
2) Adjusts its colors in HSV space using provided parameters
3) Scales its elev values
4) Writes a new file (Optional)
5) Returns the new color ramp table

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`color_ramp_file` | <code>[str](#str)</code> | Path to the source GDAL color configuration file. | *required*
`output_path` | <code>[str](#str)</code> | Path where the adjusted configuration file will be saved. | *required*
`saturation_multiplier` | <code>[float](#float)</code> | Multiplies the saturation of each color. - 1.0 = no change. - > 1.0 = increases saturation (more vivid colors). - < 1.0 = decreases saturation (more muted colors). | *required*
`shadow_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of dark colors (v < 0.5). | *required*
`mid_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of mid-range colors (v ~ 0.5). | *required*
`highlight_adjust` | <code>[float](#float)</code> | Additively adjusts the brightness of light colors (v > 0.5). | *required*
`min_hue` | <code>[float](#float)</code> | The lower bound (in degrees, 0-360) of the hue range to be adjusted. | *required*
`max_hue` | <code>[float](#float)</code> | The upper bound (in degrees, 0-360) of the hue range to be adjusted. | *required*
`target_hue` | <code>[float](#float)</code> | The target hue (in degrees, 0-360) that colors within the specified range will be shifted towards. | *required*
`elev_adjust` | <code>[float](#float)</code> | adjusts all the elev values by the scale provided.  1.0 is no change. | *required*

##### `landweaverserver.render.color_ramp_hsv.parse_gdal_line`

```python
parse_gdal_line(line: str) -> tuple[bool, tuple[int | float, int, int, int, int | None] | str]
```

Parses a single line from a GDAL color ramp file.

It distinguishes between data lines (containing elevation and color values)
and non-data lines (like comments or the 'nv' keyword for no-data).

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`line` | <code>[str](#str)</code> | A single, stripped line from the GDAL color text file. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[bool](#bool)</code> | A pair of a data flag and a value. For a color data line, the flag is
<code>[tuple](#tuple)[[int](#int) \| [float](#float), [int](#int), [int](#int), [int](#int), [int](#int) \| None] \| [str](#str)</code> | True and the value is (elevation, red, green, blue, alpha), with
<code>[tuple](#tuple)[[bool](#bool), [tuple](#tuple)[[int](#int) \| [float](#float), [int](#int), [int](#int), [int](#int), [int](#int) \| None] \| [str](#str)]</code> | optional alpha. For a comment or nodata line, the flag is False
<code>[tuple](#tuple)[[bool](#bool), [tuple](#tuple)[[int](#int) \| [float](#float), [int](#int), [int](#int), [int](#int), [int](#int) \| None] \| [str](#str)]</code> | and the value is the stripped line.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If a data line has an invalid format or its color values are outside the valid 0-255 range.

##### `landweaverserver.render.color_ramp_hsv.parse_rgb`

```python
parse_rgb(hex_color: str) -> tuple[int, int, int]
```

Parse an RGB hex color string into an (R, G, B) tuple.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`hex_color` | <code>[str](#str)</code> | RGB hex string like "EDEFF0" or "#EDEFF0". | *required*

**Returns:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[int](#int), [int](#int), [int](#int)]</code> | Three integers (R, G, B), each in [0, 255].

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If `hex_color` is not a valid 6-digit RGB hex string.

##### `landweaverserver.render.color_ramp_hsv.read_color_ramp`

```python
read_color_ramp(input_path: str) -> List[Tuple[bool, Any]]
```

Reads and parses a GDAL color ramp file into a structured list.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`input_path` | <code>[str](#str)</code> | The path to the source GDAL color configuration file. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[List](#typing.List)[[Tuple](#typing.Tuple)[[bool](#bool), [Any](#typing.Any)]]</code> | A list of tuples, where each tuple represents a parsed line from the file.
<code>[List](#typing.List)[[Tuple](#typing.Tuple)[[bool](#bool), [Any](#typing.Any)]]</code> | For data lines: (True, (elevation, r, g, b, alpha))
<code>[List](#typing.List)[[Tuple](#typing.Tuple)[[bool](#bool), [Any](#typing.Any)]]</code> | For non-data lines: (False, "original line content")

**Raises:**

Type | Description
---- | -----------
<code>[FileNotFoundError](#FileNotFoundError)</code> | If the input file does not exist.

##### `landweaverserver.render.color_ramp_hsv.read_yml_settings`

```python
read_yml_settings(ramps_config: str | Path, ramp_name: str) -> tuple[str, dict[str, Any]]
```

Read a ramp entry from a ramps YAML file and normalize it.

The YAML file is expected to contain a top-level mapping key ``RAMPS`` whose values
are per-ramp configuration mappings. Each ramp entry supports **one of these**
mutually exclusive modes:

1) **Solid-color definition** 
   - Provide a non-empty ``color`` key (a 6-digit RGB hex string, optionally prefixed
     with ``#``).
   - In this mode, the configuration is returned **as-is** and no HSV defaults are
     injected.

2) **HSV-shift definition** (used to derive a ramp from a base ramp)
   - Omit ``color``
   - In this mode, missing HSV-related fields are filled with defaults so downstream
     code can rely on a complete set of keys.

3) **File Name** - Reads the specified Color Text File

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`ramps_config` | <code>[str](#str) \| [Path](#pathlib.Path)</code> | Path to the ramps YAML configuration file. | *required*
`ramp_name` | <code>[str](#str)</code> | Ramp key/name to read under the ``RAMPS`` root mapping. | *required*

Returns a tuple ``(mode, config)``:
  - ``mode`` - hsv, color, file
  - yml config dict

**Raises:**

Type | Description
---- | -----------
<code>[FileNotFoundError](#FileNotFoundError)</code> | If ``ramps_hsv_settings`` does not exist.
<code>[ValueError](#ValueError)</code> | If the YAML cannot be parsed, if ``RAMPS`` is missing or not a mapping, if ``ramp_name`` is not present, or if the ramp entry is not a mapping.

##### `landweaverserver.render.color_ramp_hsv.write_color_file`

```python
write_color_file(output_path: str, color_table: List[Tuple[bool, Any]]) -> List
```

Writes a structured color table to a GDAL color ramp file.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`output_path` | <code>[str](#str)</code> | The path where the configuration file will be saved. | *required*
`color_table` | <code>[List](#typing.List)[[Tuple](#typing.Tuple)[[bool](#bool), [Any](#typing.Any)]]</code> | A structured list representing the color ramp data, as produced by `read_color_file`. | *required*

**Raises:**

Type | Description
---- | -----------
<code>[IOError](#IOError)</code> | If the file cannot be written.

#### `landweaverserver.render.compositing_engine`

**Classes:**

Name | Description
---- | -----------
[`CompositingEngine`](#landweaverserver.render.compositing_engine.CompositingEngine) | Orchestrates the sequential blending of surfaces and factors.

##### `landweaverserver.render.compositing_engine.CompositingEngine`

```python
CompositingEngine()
```

Orchestrates the sequential blending of surfaces and factors.

This engine executes the 'Blend pipeline' — a list of specified operations
(Ops) that combine RGB color surfaces with alpha factors.

**Functions:**

Name | Description
---- | -----------
[`run_pipeline`](#landweaverserver.render.compositing_engine.CompositingEngine.run_pipeline) | Executes the compositing pipeline for a single tile.

###### `landweaverserver.render.compositing_engine.CompositingEngine.run_pipeline`

```python
run_pipeline(surfaces: Dict[SurfaceKey, np.ndarray], factors: Dict[str, np.ndarray], pipeline: List[BlendSpec], *, trace: PixelTrace | None = None) -> np.ndarray
```

Executes the compositing pipeline for a single tile.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`surfaces` | <code>[Dict](#typing.Dict)[[SurfaceKey](#landweaverserver.common.keys.SurfaceKey), [ndarray](#numpy.ndarray)]</code> | Dictionary of synthesized RGB arrays (H, W, 3). | *required*
`factors` | <code>[Dict](#typing.Dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Dictionary of alpha masks (H, W, 1). | *required*
`pipeline` | <code>[List](#typing.List)[[BlendSpec](#landweaverserver.common.keys.BlendSpec)]</code> | List of BlendSpecs defining the logic chain. | *required*
`trace` | <code>[PixelTrace](#landweaverserver.render.pixel_trace.PixelTrace) \| None</code> | Optional collector belonging to the target tile. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | A (3, H, W) uint8 array ready for the GeoTIFF writer.

#### `landweaverserver.render.compositing_library`

Create and combine map layers into a finished cartographic image.

Use compositing operations to overlay snow and vegetation, apply terrain
shading, blend alternate color treatments, and tune the final map's tones.
Spatial factors act as per-pixel controls, allowing each effect to follow
geographic features instead of changing the entire image uniformly.
Operations run in pipeline order, so later adjustments build on earlier ones.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Registered operations manipulate RGB surfaces and working buffers
one raster tile at a time. Spatial factors control their strength.

</details>

**Classes:**

Name | Description
---- | -----------
[`CompositingLibrary`](#landweaverserver.render.compositing_library.CompositingLibrary) | Combine rendered surfaces and effects into the final map.

**Functions:**

Name | Description
---- | -----------
[`export_parameter_schemas`](#landweaverserver.render.compositing_library.export_parameter_schemas) | Publish registered compositing contracts under their catalog keys.
[`register_op`](#landweaverserver.render.compositing_library.register_op) | Register a compositing operation, preserving its failure context.

##### `landweaverserver.render.compositing_library.CompositingLibrary`

Combine rendered surfaces and effects into the final map.

Start with a color surface, then blend additional surfaces or use factors
to vary shading, color, and opacity across the map. Typical uses include
combining dry and humid terrain palettes, introducing snow or vegetation,
and applying hillshade without losing the underlying colors.

Operations execute in order. Use a working buffer for successive changes,
and finish with ``output_buffer`` to select the rendered image.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Surfaces and buffers are normally ``(H, W, 3)`` RGB arrays, and
per-pixel factors are normally ``(H, W, 1)``. Operations update the
supplied collections instead of returning new images directly.

</details>

**Functions:**

Name | Description
---- | -----------
[`adjust_tone`](#landweaverserver.render.compositing_library.CompositingLibrary.adjust_tone) | Fine-tune the finished map's overall brightness and contrast.
[`alpha_over`](#landweaverserver.render.compositing_library.CompositingLibrary.alpha_over) | Overlay a color surface with a per-pixel blend factor.
[`blend_buffers`](#landweaverserver.render.compositing_library.CompositingLibrary.blend_buffers) | Combine two working map images using a spatial factor.
[`blend_overlay`](#landweaverserver.render.compositing_library.CompositingLibrary.blend_overlay) | Overlay a color surface onto the current map using a factor.
[`blend_surfaces`](#landweaverserver.render.compositing_library.CompositingLibrary.blend_surfaces) | Create a new surface by blending two existing color surfaces.
[`create_buffer`](#landweaverserver.render.compositing_library.CompositingLibrary.create_buffer) | Start a buffer from a rendered surface or a solid color.
[`gradient_fill`](#landweaverserver.render.compositing_library.CompositingLibrary.gradient_fill) | Replace part of the map with a two-color spatial gradient.
[`multiply`](#landweaverserver.render.compositing_library.CompositingLibrary.multiply) | Multiply RGB colors by a spatial factor, optionally tinting attenuation.
[`output_buffer`](#landweaverserver.render.compositing_library.CompositingLibrary.output_buffer) | Select which working image becomes the final rendered map.
[`protected_multiply`](#landweaverserver.render.compositing_library.CompositingLibrary.protected_multiply) | Apply terrain illumination while protecting dark surface colors.
[`specular_highlights`](#landweaverserver.render.compositing_library.CompositingLibrary.specular_highlights) | Add localized colored highlights to the map image.

###### `landweaverserver.render.compositing_library.CompositingLibrary.adjust_tone`

```python
adjust_tone(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Fine-tune the finished map's overall brightness and contrast.

Use this near the end of the pipeline to improve tonal balance after
shading and overlays have been combined. Brightness shifts the image
lighter or darker; contrast increases or reduces the separation between
light and dark colors. Large changes can flatten or clip detail.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

brightness:
    Offset added to all RGB channels in 0–255 units. Zero is neutral;
    positive values lighten the image and negative values darken it.
    Use small changes to avoid clipping.

contrast:
    Contrast multiplier around middle gray. One is neutral; values
    below 1 soften differences and values above 1 strengthen them.
    Zero produces uniform middle gray. Must be nonnegative.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Brightness is applied before contrast, which is centered on
127.5. The result is clipped to 0–255. Both parameters are required
and must be finite.
Replaces the buffer with the tone-adjusted image.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Selected spatial factor, if any. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification identifying buffer and parameters. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.alpha_over`

```python
alpha_over(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Overlay a color surface with a per-pixel blend factor.

Use ``alpha_over`` when an environmental mask or other factor determines
how much of a new surface appears over the current map. A factor of 0
preserves the map; 1 shows the new surface; intermediate values blend.
It currently produces the same result as ``blend_overlay``.

<details class="technical" open markdown="1">
<summary>Technical</summary>

This is an alias of ``blend_overlay`` implemented as linear RGB
interpolation, not premultiplied-alpha compositing. It uses the
first ``spec.input_surfaces`` entry and updates ``spec.buffer``.
Replaces the selected buffer with the blend.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel overlay contribution. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification identifying buffer and surface. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.blend_buffers`

```python
blend_buffers(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Combine two working map images using a spatial factor.

Use this when different branches of the rendering pipeline have produced
separate images that should be merged. A factor of 0 keeps the first
buffer, 1 selects the second, and intermediate values blend them.
The second buffer remains available for reuse.

<details class="technical" open markdown="1">
<summary>Technical</summary>

``spec.buffer`` is the base image and ``spec.merge_buffer`` is the
second image. The result replaces ``spec.buffer``.
Replaces the base buffer with the merged image.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel blend factor. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification identifying both buffers. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.blend_overlay`

```python
blend_overlay(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Overlay a color surface onto the current map using a factor.

Use this to introduce snow, vegetation, water, or other mapped colors
without replacing the entire image. A factor of 0 leaves the existing
map untouched; 1 fully applies the overlay; intermediate values blend
the two colors smoothly.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Interpolates between ``spec.buffer`` and the first surface in
``spec.input_surfaces``. It is equivalent to ``alpha_over`` in the
current implementation; it is not premultiplied-alpha compositing.
Replaces the selected buffer with the blend.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel overlay contribution. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification identifying buffer and surface. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.blend_surfaces`

```python
blend_surfaces(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Create a new surface by blending two existing color surfaces.

Use this to combine alternate terrain palettes or other map treatments
according to a spatial factor. A factor of 0 shows the first surface; 1
shows the second; intermediate values produce smooth transitions.
Neither original surface is changed.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Reads the first two ``spec.input_surfaces`` and writes the result to
``spec.output_surface`` using per-pixel linear interpolation.
Adds the blended result to the surface collection.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel blend factor. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification with source and output names. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.create_buffer`

```python
create_buffer(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Start a buffer from a rendered surface or a solid color.

Use an existing surface to begin a normal map composition, or fill the
buffer with a single color when building a background or testing an effect.
Later pipeline operations can modify the new buffer independently.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

color:
    Optional RGB fill color as ``[red, green, blue]`` in the 0–255
    range. For example, ``[255, 255, 255]`` creates white. Omit it
    to copy the first input surface instead.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Writes to ``spec.buffer``. If ``color`` is absent, copies the first
``spec.input_surfaces`` entry; a source surface is then required.
The generated solid-color buffer uses ``float32`` values.
Creates or replaces the named working buffer.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Selected spatial factor, if any. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification with buffer and source settings. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.gradient_fill`

```python
gradient_fill(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Replace part of the map with a two-color spatial gradient.

Use a continuous factor to create a smooth color transition inside a
selected region, such as varying color across a water or terrain feature.
The factor chooses the color: 0 uses ``color_0`` and 1 uses ``color_1``.
A separate mask determines which pixels are replaced.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

color_0:
    Required RGB color at factor value 0, written as
    ``[red, green, blue]`` in the 0–255 range. Choose with
    ``color_1`` to define the full transition.

color_1:
    Required RGB color at factor value 1, written as
    ``[red, green, blue]`` in the 0–255 range. Intermediate factor
    values blend between the two colors.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Replaces pixels in ``spec.buffer`` where the separate
``spec.mask_nm`` factor is greater than 0.1; other pixels remain
unchanged. Both color parameters and the interpolation factor are
required.
Replaces pixels selected by the mask.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays, including the region mask. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel color interpolation factor. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification with mask and color settings. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.multiply`

```python
multiply(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Multiply RGB colors by a spatial factor, optionally tinting attenuation.

A factor of one leaves the buffer unchanged. Below one it darkens the
buffer; above one it brightens the buffer, subject to RGB clipping.
Optional ``tint`` changes the *color balance* of attenuation without
introducing a new surface or changing the factor signal.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

tint:
    Optional RGB triplet ``[red, green, blue]`` in the range
    0..255. Neutral grays (including ``[255, 255, 255]``) produce
    ordinary multiplication. A cool blue-gray such as
    ``[184, 196, 212]`` shifts attenuation toward blue while
    approximately preserving its luminance. Omit for the exact
    legacy multiplication calculation. All-black is invalid.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Tint is normalized to unit Rec. 709-weighted brightness; the
relative channel bias is weighted by ``clip(1-factor, 0, 1)``.
Fully illuminated pixels and pixels being brightened are untinted.
Black factors remain black. Neutral settings take the unmodified
legacy code path. Multiplication is clipped to 0..255 as before.
Replaces the buffer with multiplied RGB values.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces (unused). | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays (unused). | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel scalar multiplier. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification containing buffer and optional tint. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.output_buffer`

```python
output_buffer(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Select which working image becomes the final rendered map.

Place this operation after the desired blending, shading, and tone
adjustments. It identifies the completed buffer for output; it does
not change the colors or recalculate pixels.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Assigns the buffer named by ``spec.buffer`` to the reserved
``__final_output__`` entry. The source buffer must already exist.
The assignment shares the existing array rather than copying it.
Registers the final output buffer.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Selected spatial factor, if any. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification identifying the output buffer. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

###### `landweaverserver.render.compositing_library.CompositingLibrary.protected_multiply`

```python
protected_multiply(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Apply terrain illumination while protecting dark surface colors.

Bright surfaces can receive deep shadows while dark surfaces retain
enough brightness for legibility. Protection never brightens the
original surface and does not modify the source factor.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

min_brightness:
    Absolute output brightness threshold in [0, 1]. For example,
    0.16 corresponds to approximately RGB (41, 41, 41) for gray.
    Pixels already below the threshold retain their original color.
    Zero disables protection; one preserves the original surface.
tint:
    Optional RGB shadow tint, with the same interpretation as
    multiply. Protection reduces tint along with shading when
    necessary. All-black tint is invalid.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Uses Rec. 709 weighted gamma-encoded RGB (luma), not physical
luminance. Untinted shading limits the scalar multiplier; tinted
shading blends the clipped multiplication result toward the
original RGB only as needed. The threshold is a hard floor, so
protected pixels may lose tonal differentiation. The input factor
must be finite and normalized to [0, 1]. No color-space conversion
or spatial processing is performed.
Replaces the target buffer with protected RGB values.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces (unused). | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays (unused). | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Normalized HWC singleton illumination factor. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification containing buffer and parameters. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context containing target image dimensions. | *required*

**Raises:**

Type | Description
---- | -----------
<code>[JobError](#landweaverserver.common.errors.JobError)</code> | If a required parameter or factor is invalid.

###### `landweaverserver.render.compositing_library.CompositingLibrary.specular_highlights`

```python
specular_highlights(buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray], factors: dict[str, np.ndarray], factor: np.ndarray | None, spec: BlendSpec, ctx: CompositingEngine) -> None
```

Add localized colored highlights to the map image.

Use a highlight factor to simulate bright reflections or glints in
selected areas, such as water. The factor controls where highlights
appear; the configured color and intensity control their appearance.
Excessive highlights may clip bright image areas.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

color:
    Required RGB highlight color as ``[red, green, blue]`` in the
    0–255 range. Pale colors produce gentler reflections; the factor
    controls where the color is added.

intensity:
    Strength of the added highlight. Defaults to 1; 0 disables the
    effect, values below 1 soften it, and values above 1 brighten it.
    High values may clip highlights.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Reads ``color`` and ``intensity`` from ``spec.system_params`` rather
than ``spec.params``. Adds ``factor * color * intensity`` to the
destination buffer, then clips RGB channels to 0–255.
Updates the buffer with added highlights.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`buffers` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named mutable RGB working buffers. | *required*
`surfaces` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Named RGB surfaces. | *required*
`factors` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Available factor arrays. | *required*
`factor` | <code>[ndarray](#numpy.ndarray) \| None</code> | Per-pixel highlight strength. | *required*
`spec` | <code>[BlendSpec](#landweaverserver.common.keys.BlendSpec)</code> | Operation specification with system parameters. | *required*
`ctx` | <code>[CompositingEngine](#landweaverserver.render.compositing_engine.CompositingEngine)</code> | Rendering context, including target image dimensions. | *required*

##### `landweaverserver.render.compositing_library.export_parameter_schemas`

```python
export_parameter_schemas() -> dict[str, Any]
```

Publish registered compositing contracts under their catalog keys.

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Operation contracts with separate ``params`` and ``system_params``
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | namespaces, including empty schemas for parameterless operations.

##### `landweaverserver.render.compositing_library.register_op`

```python
register_op(name: str, required_attrs: List[str] | None = None, *, param_schema: dict[str, dict[str, Any]] | None = None, system_param_schema: dict[str, dict[str, Any]] | None = None) -> Callable[[Callable[..., None]], Callable[..., None]]
```

Register a compositing operation, preserving its failure context.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`name` | <code>[str](#str)</code> | Registered operation name. | *required*
`required_attrs` | <code>[List](#typing.List)[[str](#str)] \| None</code> | Required attributes on the operation specification. | <code>None</code>
`param_schema` | <code>[dict](#dict)[[str](#str), [dict](#dict)[[str](#str), [Any](#typing.Any)]] \| None</code> | Optional Cerberus field rules for operation parameters, including presentation metadata. Registration stores a separate copy; it does not perform runtime parameter validation. | <code>None</code>
`system_param_schema` | <code>[dict](#dict)[[str](#str), [dict](#dict)[[str](#str), [Any](#typing.Any)]] \| None</code> | Corresponding rules for ``spec.system_params``. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[Callable](#typing.Callable)[[[Callable](#typing.Callable)[..., None]], [Callable](#typing.Callable)[..., None]]</code> | Decorator that registers the operation and wraps its implementation.

**Raises:**

Type | Description
---- | -----------
<code>[TypeError](#TypeError)</code> | If the parameter schema is not a dictionary of field rules.

#### `landweaverserver.render.config_document`

Generic, validated YAML configuration document for server-side reading.

**Classes:**

Name | Description
---- | -----------
[`ConfigDocument`](#landweaverserver.render.config_document.ConfigDocument) | Validated YAML configuration for server-side use.

##### `landweaverserver.render.config_document.ConfigDocument`

```python
ConfigDocument(config_path: Path, data: dict[str, Any], *, schema: dict[str, Any], validator_class: Optional[Type[Validator]] = None) -> None
```

Validated YAML configuration for server-side use.

The document is schema-agnostic. A Cerberus schema is supplied when the
configuration is loaded, allowing the same class to be used for render,
pipeline, and other LandWeaver configuration files.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`config_path` | <code>[Path](#pathlib.Path)</code> | Current or intended configuration file path. | *required*
`data` | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Validated and normalized configuration data. | *required*
`schema` | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Cerberus schema used for this document. | *required*
`validator_class` | <code>[Optional](#typing.Optional)[[Type](#typing.Type)[[Validator](#cerberus.Validator)]]</code> | Optional custom Cerberus validator class. | <code>None</code>

**Functions:**

Name | Description
---- | -----------
[`get_section`](#landweaverserver.render.config_document.ConfigDocument.get_section) | Return a top-level configuration section.
[`load`](#landweaverserver.render.config_document.ConfigDocument.load) | Load, validate, and normalize a YAML configuration.
[`section_item_names`](#landweaverserver.render.config_document.ConfigDocument.section_item_names) | Return direct child names for an item-oriented section.
[`section_metadata`](#landweaverserver.render.config_document.ConfigDocument.section_metadata) | Return editor metadata for a top-level configuration section.
[`validate`](#landweaverserver.render.config_document.ConfigDocument.validate) | Validate the current in-memory configuration.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`config_dir`](#landweaverserver.render.config_document.ConfigDocument.config_dir) | <code>[Path](#pathlib.Path)</code> | Return the directory containing the configuration file.
[`config_path`](#landweaverserver.render.config_document.ConfigDocument.config_path) | <code>[Path](#pathlib.Path)</code> | Return the current or intended configuration path.
[`data`](#landweaverserver.render.config_document.ConfigDocument.data) | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Return the in-memory configuration dictionary.
[`schema`](#landweaverserver.render.config_document.ConfigDocument.schema) | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Return the schema associated with this configuration.

###### `landweaverserver.render.config_document.ConfigDocument.config_dir`

```python
config_dir: Path
```

Return the directory containing the configuration file.

###### `landweaverserver.render.config_document.ConfigDocument.config_path`

```python
config_path: Path
```

Return the current or intended configuration path.

###### `landweaverserver.render.config_document.ConfigDocument.data`

```python
data: dict[str, Any]
```

Return the in-memory configuration dictionary.

Callers must not modify job configuration files.

###### `landweaverserver.render.config_document.ConfigDocument.schema`

```python
schema: dict[str, Any]
```

Return the schema associated with this configuration.

###### `landweaverserver.render.config_document.ConfigDocument.get_section`

```python
get_section(section_name: str, default: Any = None) -> Any
```

Return a top-level configuration section.

###### `landweaverserver.render.config_document.ConfigDocument.load`

```python
load(file_path: Path | str, *, schema: dict[str, Any], validator_class: Optional[Type[Validator]] = None) -> Self
```

Load, validate, and normalize a YAML configuration.

Configuration exceptions raised by ``ConfigLoader`` are allowed to
propagate so callers can decide how to present or recover from them.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`file_path` | <code>[Path](#pathlib.Path) \| [str](#str)</code> | Configuration file to load. | *required*
`schema` | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Cerberus schema used to validate the document. | *required*
`validator_class` | <code>[Optional](#typing.Optional)[[Type](#typing.Type)[[Validator](#cerberus.Validator)]]</code> | Optional custom Cerberus validator class. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[Self](#typing.Self)</code> | Validated configuration document.

###### `landweaverserver.render.config_document.ConfigDocument.section_item_names`

```python
section_item_names(section_name: str, section_data: dict[str, Any] | list[Any]) -> list[str]
```

Return direct child names for an item-oriented section.

Mapping sections use their direct child keys as item names.

List sections may define ``item_name_field`` in section metadata.
Each direct list item must then be a mapping containing a non-empty
text value for that field.

``section_data`` should come from the caller's current parsed YAML so
unsaved editor changes are reflected immediately. Existing YAML order
is preserved.

###### `landweaverserver.render.config_document.ConfigDocument.section_metadata`

```python
section_metadata(section_name: str) -> dict[str, Any]
```

Return editor metadata for a top-level configuration section.

The generic default is whole-section editing. Domain-specific
configuration classes override this for sections whose direct
children should be exposed as navigable items.

###### `landweaverserver.render.config_document.ConfigDocument.validate`

```python
validate(*, normalize: bool = False) -> dict[str, Any]
```

Validate the current in-memory configuration.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`normalize` | <code>[bool](#bool)</code> | Apply schema normalization and return the normalized document when true. | <code>False</code>

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Validated document.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigError](#ConfigError)</code> | If validation fails.

#### `landweaverserver.render.factor_engine`

**Classes:**

Name | Description
---- | -----------
[`FactorEngine`](#landweaverserver.render.factor_engine.FactorEngine) | 
[`FactorRegistry`](#landweaverserver.render.factor_engine.FactorRegistry) | Maps factor  ids to implementations.

##### `landweaverserver.render.factor_engine.FactorEngine`

```python
FactorEngine(render_cfg: RenderConfig, themes: Any, noise_registry: Any, factor_specs: List[Any], render_resources: Any, timer)
```

**Functions:**

Name | Description
---- | -----------
[`update_render_context`](#landweaverserver.render.factor_engine.FactorEngine.update_render_context) | re-binds the engine to the current job's state.

###### `landweaverserver.render.factor_engine.FactorEngine.update_render_context`

```python
update_render_context(render_cfg: RenderConfig, themes: ThemeEngine)
```

re-binds the engine to the current job's state.

##### `landweaverserver.render.factor_engine.FactorRegistry`

```python
FactorRegistry(fns: Mapping[str, FactorFn]) -> None
```

Maps factor  ids to implementations.

#### `landweaverserver.render.factor_library`

Raster factor operations for rendering.

Create masks, gradients, and shading signals from elevation,
slope, theme categories, noise, and other raster inputs. Factors control where
map layers appear and how strongly they impact the output.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Factor operations are registered by ``factor_op`` and return two-dimensional
arrays, expanded by the decorator into the rendering storage shape.

</details>

**Classes:**

Name | Description
---- | -----------
[`FactorLibrary`](#landweaverserver.render.factor_library.FactorLibrary) | Create raster factors that control how geographic features appear on a map.

**Functions:**

Name | Description
---- | -----------
[`factor_op`](#landweaverserver.render.factor_library.factor_op) | Registers a Factor Op and enforces the (H, W, 1) storage contract.

##### `landweaverserver.render.factor_library.FactorLibrary`

Create raster factors that control how geographic features appear on a map.

A factor is a spatial signal derived from elevation, slope, thematic classes,
noise, or other rasters. Factors can determine where a surface appears, how
strongly it blends, or how terrain is shaded. Some factors represent physical
measurements; others are normalized masks ranging from zero to one.

Choose an operation based on the desired effect: map a source to a
continuous mask, select categories, shape hillshade, create natural variation,
or control snow and other geographic transitions.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Operations normally return tile-local two-dimensional arrays. The
``factor_op`` decorator adds a singleton channel dimension for the
rendering engine's ``(H, W, 1)`` storage contract.

</details>

**Functions:**

Name | Description
---- | -----------
[`categorical_mask`](#landweaverserver.render.factor_library.FactorLibrary.categorical_mask) | Select one geographic category as a binary mask.
[`cliff_mask`](#landweaverserver.render.factor_library.FactorLibrary.cliff_mask) | Identify exposed cliff faces from terrain slope.
[`constrained_signal`](#landweaverserver.render.factor_library.FactorLibrary.constrained_signal) | Create a geographic mask that fades or disappears under a second constraint.
[`density`](#landweaverserver.render.factor_library.FactorLibrary.density) | Convert prepared  density into continuous clustered  opacity.
[`edge_fade`](#landweaverserver.render.factor_library.FactorLibrary.edge_fade) | Fade a selected thematic category inward from its boundary.
[`effective_snow_elevation`](#landweaverserver.render.factor_library.FactorLibrary.effective_snow_elevation) | Adjust terrain elevation to suggest where snow is more likely to persist.
[`expression`](#landweaverserver.render.factor_library.FactorLibrary.expression) | Calculate a factor from a mathematical expression over raster values.
[`mapped_signal`](#landweaverserver.render.factor_library.FactorLibrary.mapped_signal) | Convert a source raster into a factor that controls a map effect.
[`noise_overlay`](#landweaverserver.render.factor_library.FactorLibrary.noise_overlay) | Add irregular, natural-looking tonal variation to a rendered map.
[`protected_shaping`](#landweaverserver.render.factor_library.FactorLibrary.protected_shaping) | Apply grayscale terrain shading while preserving detail in very dark and bright areas.
[`proximity_power`](#landweaverserver.render.factor_library.FactorLibrary.proximity_power) | Create a graded mask based on distance from a feature boundary.
[`raw_source`](#landweaverserver.render.factor_library.FactorLibrary.raw_source) | Expose a source raster directly as a named factor without remapping it.
[`snow_mask`](#landweaverserver.render.factor_library.FactorLibrary.snow_mask) | Create natural snow coverage from effective elevation and slope.
[`specular_highlights`](#landweaverserver.render.factor_library.FactorLibrary.specular_highlights) | Create scattered highlight patches using a procedural noise pattern.
[`terrain_shading`](#landweaverserver.render.factor_library.FactorLibrary.terrain_shading) | Combine detail and broad hillshades into a bounded darkening factor.
[`theme_composite`](#landweaverserver.render.factor_library.FactorLibrary.theme_composite) | Refine categorical boundaries while keeping their original category IDs.

###### `landweaverserver.render.factor_library.FactorLibrary.categorical_mask`

```python
categorical_mask(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Select one geographic category as a binary mask.

Use this to confine rendering effects to water, vegetation, rock, or another
named category in a theme raster. Matching pixels have a value of one and all
other pixels zero. This produces hard category boundaries; use a separate
operation when soft transitions are needed.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

label:
    Thematic category to select, such as ``water``. Matching pixels
    become one and all others zero. Defaults to the factor name.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The category name is mapped to a numeric ID using the theme lookup.
The operation compares the first configured source against that ID.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.cliff_mask`

```python
cliff_mask(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Identify exposed cliff faces from terrain slope.

Use a rock surface to color steep terrain independently of coarse
land-cover classifications. Gentle slopes remain unchanged; steep
slopes receive the configured maximum rock coverage.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

slope_median_px:
    Median-filter window in pixels. Defaults to 3. Zero or one
    disables filtering; even sizes round up to odd sizes.
slope_blur_px:
    Gaussian smoothing of slope after median filtering, in pixels.
    Zero disables smoothing (default).
slope_start_deg:
    Slope angle at which cliff coverage begins to increase.
slope_full_deg:
    Slope angle at which maximum coverage is reached. Must exceed
    slope_start_deg. Both angles must be within 0..90 degrees.
slope_max_coverage:
    Maximum rock coverage on steep slopes, from zero to one.
    Defaults to one; zero disables cliff coverage.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Uses the same slope filtering and smoothstep transition as snow.
Invalid source pixels receive zero cliff coverage.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Factor identifier used in diagnostics. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing source names and parameters. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional float32 cliff coverage in [0, 1].

###### `landweaverserver.render.factor_library.FactorLibrary.constrained_signal`

```python
constrained_signal(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Create a geographic mask that fades or disappears under a second constraint.

Use one raster to define where an effect is present and another to restrict
it—for example, allow an environmental overlay only on gentler slopes.
Separate thresholds and fade widths control the main mask and the suppression.
Optional noise makes the first boundary irregular; constraint smoothing
softens the restricted areas.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

noise_id:
    Optional noise profile for irregularizing the primary boundary.
    Only used when ``jitter_amt`` is positive.

jitter_amt:
    Noise displacement applied to the primary source before
    thresholding, in source units. Zero disables it; higher values
    create rougher edges.

start:
    Schema-declared primary threshold, but the runtime currently
    requires ``zero_at`` instead. This naming mismatch must be
    corrected before relying on this field.

fade:
    Width of the primary mask transition in source units. Zero gives
    a hard cutoff; larger values soften the boundary.

invert_signal:
    Invert the primary mask before applying the constraint. Use to
    select lower rather than higher source values.

constraint_start:
    Value in the second raster at which suppression begins. Uses the
    constraint raster’s units, such as slope degrees.

constraint_fade:
    Range over which the second raster reduces the mask to zero.
    Zero makes an abrupt cutoff; larger values soften suppression.

constraint_bleed:
    Gaussian smoothing of the constraint penalty in pixels. Zero
    disables it; small values soften sharp restricted boundaries.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The runtime requires ``zero_at`` for the primary threshold; the
existing docstring/schema references ``start``. The field names
should be reconciled in the schema and implementation. Two raster
sources are required.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.density`

```python
density(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Convert prepared  density into continuous clustered  opacity.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

zero_at: Source value representing no  influence.
full_at: Source value representing full  influence;
    must exceed ``zero_at``.
noise_id: Percentile-calibrated multiscale noise profile. Its
    sigmas and weights control cluster size and spatial complexity.
cluster_sharpness: Opacity ramp slope in the range 0..100. Zero
    preserves continuous factor with no  redistribution.
    One introduces continuous local variation; larger values make
    cluster edges narrower. Try five as a starting point. The
    expected opacity for uniform percentile noise stays equal to
    normalized  density, independently of sharpness.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

This operation
samples one prepared noise field and uses a density-calibrated
continuous opacity ramp without spatial filtering.  Exact
zero/full density and invalid source pixels remain protected.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Factor identifier. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Factor context containing spec, noise providers and window. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional Float32 opacity in [0, 1].

**Raises:**

Type | Description
---- | -----------
<code>[JobError](#landweaverserver.common.errors.JobError)</code> | If configuration or required resources are invalid.
<code>[ValueError](#ValueError)</code> | If input arrays violate the spatial contract.

###### `landweaverserver.render.factor_library.FactorLibrary.edge_fade`

```python
edge_fade(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Fade a selected thematic category inward from its boundary.

Use this to soften the visual edge of features such as lakes, vegetation, or
geologic units while keeping the effect inside the selected category. The
proximity raster sets the distance; ramp width controls how far the fade
extends, and sensitivity changes how quickly opacity rises.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

label:
    Name of the thematic category to fade. Defaults to the factor
    name; must match a category in the active theme.

ramp_width:
    Distance from the boundary at which opacity becomes full. Small
    values make a narrow fade; large values make a broader
    transition.

sensitivity:
    Opacity curve: 1 is linear; above 1 becomes opaque more quickly,
    while below 1 retains a softer fade.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The implementation uses its first configured source as both the
distance field and category-ID raster. The category mask gates the
normalized and shaped distance ramp; verify the supplied raster
matches both assumptions.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.effective_snow_elevation`

```python
effective_snow_elevation(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Adjust terrain elevation to suggest where snow is more likely to persist.

This factor does not draw snow directly. It modifies elevation so sunny slopes
behave as if they are lower, sheltered gullies as if they are higher, and very
steep slopes can receive an additional penalty. Feed the result into a snow
mask to produce more natural snow distribution than an elevation-only cutoff.
The output retains the DEM's elevation units.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

solar_azimuth_deg:
    Aspect direction receiving the strongest sun-exposure penalty,
    in degrees. Default 200 (south-southwest).

solar_penalty_m:
    Maximum effective-elevation reduction on sun-exposed slopes, in
    meters. Larger values reduce modeled snow persistence. Default
    200.

gully_scale_px:
    Neighborhood smoothing scale for identifying gullies, in pixels.
    Smaller values detect local details; larger values respond to
    broader depressions. Default 2.

gully_gain:
    Strength of the elevation bonus assigned to concave terrain.
    Higher values favor snow retention in gullies. Default 1.

gully_bonus_max_m:
    Maximum effective-elevation increase in concave terrain, in
    meters. Default 150.

steep_start_deg:
    Slope angle at which optional exposed-slope penalty begins.
    Default 35 degrees.

steep_full_deg:
    Slope angle at which steep-terrain penalty reaches its maximum.
    Must exceed ``steep_start_deg``. Default 50 degrees.

steep_penalty_m:
    Maximum effective-elevation reduction on steep faces, in meters.
    Zero disables this penalty (default).

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Solar exposure is estimated from DEM gradients; concavity is
estimated by comparing the DEM with a Gaussian-smoothed
neighborhood. Penalties and bonuses are combined in elevation units.
Slope gradients are computed from array spacing rather than a
georeferenced pixel-size argument.

</details>

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional float32 effective elevation in the same units as
<code>[ndarray](#numpy.ndarray)</code> | the DEM.

###### `landweaverserver.render.factor_library.FactorLibrary.expression`

```python
expression(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Calculate a factor from a mathematical expression over raster values.

Use raster calculations to combine existing sources or factors into a derived
surface control—for example, a thresholded or weighted combination of
terrain attributes. The expression is evaluated for each pixel in the tile.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Evaluates an expression compiled earlier and cached by factor name.
Available variables include listed sources, required factors, and
``SAFE_FUNCTIONS``. Source validity masks are combined for the
output.

</details>

###### `landweaverserver.render.factor_library.FactorLibrary.mapped_signal`

```python
mapped_signal(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Convert a source raster into a factor that controls a map effect.

Set the source values that correspond to zero and full influence. For example,
map an elevation interval into a gradual color or opacity transition. A narrow
range creates a sharp boundary; a wider range makes the transition smoother.
Optional refinement can soften, contrast, or irregularize the result.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

zero_at:
    Source value mapped to zero influence. Use the source raster's
    units (such as meters or degrees). Set below ``full_at`` to
    define the start of the transition.

full_at:
    Source value mapped to full influence (one). Together with
    ``zero_at``, sets transition width; a wider interval creates a
    gentler change.

gamma:
    Power-curve shaping of the normalized source signal. Defaults
    to 1 (linear). Values above 1 delay the transition toward full
    influence; values between 0 and 1 accelerate it. Must be a
    finite positive number. Applied before optional refinement and
    NoData masking.

band:
    Band number for a multiband source, starting at 1. Defaults to
    1; ignored for single-band rasters.

blur_px:
    Gaussian smoothing scale in pixels during optional refinement.
    Zero disables smoothing. Higher values soften edges but can
    erase narrow features.

noise_id:
    Noise profile used for optional irregularity. Choose a pattern
    whose scale matches the mapped feature; it has no effect unless
    refinement and noise are enabled.

coverage_reduction:
    Baseline fraction of coverage removed, from zero to one.
    Independent of noise amplitude. Specify explicitly whenever
    noise_strength is configured.

noise_strength:
    Nonnegative multiplier of signed noise. Zero disables variation
    without changing baseline reduction. For normalized noise, one
    gives standard deviation 0.1 at full coverage before shaping.

noise_atten_power:
    Attenuates both coverage reduction and noise variation toward
    weak signals. Zero applies equal relative modulation.

contrast:
    Contrast of the refined mask. One is neutral; higher values
    sharpen differences and lower values soften them.

strength:
    Overall multiplier for the refined signal. One is neutral; lower
    values weaken the effect and values above one may saturate it.

preserve_zero:
    Keep areas with originally zero influence at zero after
    refinement. Use when an effect must not extend beyond its
    original boundary.

default_fill:
    Normalized factor value used for missing source pixels. Defaults
    to zero; choose a value appropriate to the meaning of NoData.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Uses ``normalize_step`` for mapping and applies an optional gamma
power curve, then optionally applies ``refine_signal`` when the
global ``refine_signal`` switch is enabled. Source validity
interpolates the result with ``default_fill``.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.noise_overlay`

```python
noise_overlay(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Add irregular, natural-looking tonal variation to a rendered map.

Use an existing noise profile to break up flat terrain or surface colors with
a spatially varying darkening factor. Choose a mask factor to confine the
texture to particular regions, then adjust its scale and intensity. A value
of one leaves the underlying image unchanged.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

mask_factor:
    Optional factor restricting where the texture appears. Zero
    blocks the overlay; one allows it. If omitted, noise covers the
    map.

scale:
    Overrides the noise sampling scale (default 3). Changes the
    apparent spatial pattern, not its tonal strength.

intensity:
    Strength of the noise-based shading (default 0.2). Zero produces
    no effect; larger values make mottling more pronounced.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The noise profile comes from ``spec.noise_id``. The multiplier is
``1 - intensity + noise * intensity``; it is interpolated with
neutral one through ``mask_factor``. An unknown mask-factor name
currently falls back to an all-ones mask.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.protected_shaping`

```python
protected_shaping(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Apply grayscale terrain shading while preserving detail in very dark and bright areas.

Use this for hillshade that adds relief without burying shadow detail or
flattening pale terrain colors. Gamma adjusts midtones, low/high protection
limits excessive darkening, and strength controls the overall effect. A factor
value of one is neutral; lower values darken the underlying map.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

input_scale:
    Divisor converting grayscale input to 0–1. Use 255 for 8-bit
    hillshade (default). Match the source encoding rather than
    tuning it for artistic strength.

gamma:
    Midtone shaping: 1 is neutral; values above 1 darken
    intermediate shading and below 1 lighten it. Must be positive.

low_start:
    Dark-tone level receiving full shadow protection. A starting
    value of 0 focuses protection on the deepest shadows.

low_end:
    Level where shadow protection ends. Try 0.2 with
    ``low_start=0``; larger values protect more midtones.

high_start:
    Bright-tone level where highlight protection begins. Around 0.8
    confines the effect mostly to highlights.

high_end:
    Level where highlight protection reaches full strength. Around
    1.0 works with ``high_start=0.8``.

protect_lows:
    Lift deep shadows along a tonal ramp, tapering to zero by
    ``low_end``. This is not a guaranteed minimum brightness.

min_brightness:
    Hard minimum shading multiplier in the range 0–1. For example,
    0.5 ensures this factor retains at least 50% of each underlying
    color channel. Defaults to 0 (no floor). Other render factors
    may still darken the final composite.

protect_highs:
    Reduce shading in bright tones to preserve pale terrain colors.
    Zero disables protection; excessive values flatten relief.

strength:
    Overall terrain-darkening strength. Zero disables darkening; one
    applies the shaped signal at full strength.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The source is divided by ``input_scale`` and clipped to 0–1.
``_protected_shaping_normalized`` applies gamma, tonal protection,
and strength; a source validity mask blends invalid areas toward
neutral one, then ``min_brightness`` enforces a hard factor floor.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.proximity_power`

```python
proximity_power(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Create a graded mask based on distance from a feature boundary.

Use proximity for shoreline fades, edge treatments, and other effects that
change with distance. Set the distance at which influence becomes complete,
then adjust sensitivity to concentrate the effect toward the boundary or
farther inside. Optional smoothing reduces abrupt artifacts in distance rasters.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

blur_sigma:
    Gaussian blur applied to source distances, in pixels, before
    shaping. Zero disables smoothing; large values may erase narrow
    features.

max_range_px:
    Distance at which the factor reaches full influence. Smaller
    values create a narrow edge effect; larger values broaden it.
    Uses source distance units.

sensitivity:
    Curve shaping: 1 is linear; above 1 strengthens influence near
    the boundary; below 1 emphasizes farther-interior areas.

mask_factor:
    Optional factor restricting the final proximity effect to
    selected regions. Zero suppresses it; one permits it.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The source distance field is optionally blurred, divided by
``max_range_px``, clipped to 0–1, then raised to ``1 / sensitivity``
when sensitivity differs from one. An optional factor multiplies the
output.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.raw_source`

```python
raw_source(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Expose a source raster directly as a named factor without remapping it.

Use this when later operations need the original measurement values, such as
elevation in meters for a color ramp or slope in degrees for a calculation.
Unlike a normalized mask, the values retain the source raster's units.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Uses the first configured source and squeezes singleton dimensions
before the factor decorator adds the standard storage dimension. The
raw source is not rescaled or modified.

The factor is a stable logical alias for a source raster. It also provides
a dimensional boundary: singleton source dimensions are squeezed before
the standard factor wrapper restores the last channel dimension. Consumers
can reference factor names without knowing how the source pool is stored.

</details>

###### `landweaverserver.render.factor_library.FactorLibrary.snow_mask`

```python
snow_mask(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Create natural snow coverage from effective elevation and slope.

Control where snow begins, how patchy snow becomes continuous snow,
and how much snow remains on steep terrain. Noise controls spatial
structure; elevation and coverage parameters control its influence.

Elevation model (before slope retention)::

    HIGHER ELEVATION
           ^
    FULL SNOW (where the line fade is complete)
    ------------------------------------ baseline + transition_width_m
           |  Patchy snow -> full snow
           |  transition_coverage
           |  transition_variation
           |  transition_width_m
    ------------------------------------ baseline (line_elevation_m)
           |
    Local snowline = baseline +/- signed noise displacement
    Initial appearance: local snowline to local snowline + line_fade_m
    NO SNOW below the local snowline (apart from feathering)
    LOWER ELEVATION

The local snowline may lie above or below the baseline. The transition
envelope always starts at the baseline, not at the local snowline.
The line fade and transition can overlap. Full snow is reached only
when both have completed, before slope retention. Feathering may soften
the immediate boundary in image space.

Tune the line elevation and jitter first, then fade and feather.
Adjust transition width, coverage, and variation next. Finally adjust
slope retention to reveal steep rock faces.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

noise_id:
    Spatial noise pattern for snowline displacement and transition
    variation. Required when either noise effect is active.
noise_scale:
    Spatial noise scale multiplier; defaults to 1. Changes feature
    size rather than the configured strength.
line_elevation_m:
    Baseline snowline in effective elevation meters. Higher values
    move the snowline uphill.
line_jitter_m:
    Signed noise displacement coefficient in meters per unit of
    noise. Zero disables jitter. A noise value of 0.1 displaces the
    line by 10 percent of this setting. Actual displacement depends
    on the current profile statistics; it is not a hard maximum.
line_fade_m:
    Vertical interval above the local snowline over which the base
    mask rises from zero to one. Zero creates a hard threshold.
line_feather_px:
    Gaussian boundary smoothing in output pixels. Zero disables
    feathering. Applied before transition variation.
transition_width_m:
    Vertical extent above the baseline snowline over which coverage
    returns to one. Zero disables transition modulation.
transition_coverage:
    Baseline opacity multiplier at and below the baseline within
    the transition envelope, from zero to one. Defaults to one.
    It multiplies the base snow mask, not the underlying terrain.
transition_variation:
    Signed noise multiplier for transition opacity, from zero to
    one. Zero disables variation independently of coverage. Local
    opacity is clipped to zero through one, so extreme settings
    can shift average coverage.
slope_median_px:
    Median-filter window in pixels for slope cleanup. Defaults to
    3. Zero or one disables it; even sizes round up to odd sizes.
slope_blur_px:
    Gaussian smoothing of slope after median filtering, in pixels.
    Zero disables smoothing.
slope_start_deg:
    Slope angle at which snow retention begins to decrease.
slope_full_deg:
    Slope angle at which minimum retention is reached. Must exceed
    slope_start_deg. Both slope angles must be within 0..90 degrees.
slope_min_retention:
    Fraction of snow retained on the steepest slopes. Zero exposes
    the terrain; one disables slope-based reduction. Defaults to 0.15.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Apply signed noise directly to elevation, construct a smoothstep
line fade, then feather the base mask. Multiply by transition
coverage interpolated toward one using a baseline-anchored smoothstep
envelope. Apply slope retention and source validity last.

Noise production remains unchanged; existing profiles are approximately
centered but may have residual mean bias. No per-tile normalization is
performed. Legacy parameter names select the original calculation;
mixing legacy and redesigned names is rejected.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source arrays indexed by name, ordered effective elevation in meters followed by slope in degrees. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Factor identifier for diagnostics. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing source names, params and services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional snow opacity factor in [0, 1].

###### `landweaverserver.render.factor_library.FactorLibrary.specular_highlights`

```python
specular_highlights(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Create scattered highlight patches using a procedural noise pattern.

Use this to suggest subtle reflective or glistening areas rather than uniform
brightness. The noise profile controls patch arrangement; scale changes the
pattern, while floor and sensitivity control which patches become visible.
An optional mask restricts highlights to selected geographic regions.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

mask_factor:
    Optional factor limiting highlights to selected areas. Zero
    blocks the effect; one permits it; omission permits highlights
    everywhere.

scale:
    Sampling scale of the highlight noise (default 6). Changes the
    size and distribution of bright patches.

floor:
    Noise offset controlling how many patches contribute highlights
    (default 0.4). Higher values reveal more patches; lower values
    restrict them.

sensitivity:
    Controls highlight selectivity (default 2). Higher values retain
    more medium-strength highlights; lower values concentrate on the
    brightest patches.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Uses ``spec.noise_id`` and computes ``clip(noise + floor - 0.5, 0,
1) ** (10 / max(sensitivity, 0.1))``. An unknown mask-factor name
currently falls back to an all-ones mask.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source raster arrays indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks indexed by source name. | *required*
`name` | <code>[str](#str)</code> | Identifier of the factor being evaluated. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Rendering context containing ``spec.sources``, ``spec.params``, and operation-specific services. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional factor array for the current tile.

###### `landweaverserver.render.factor_library.FactorLibrary.terrain_shading`

```python
terrain_shading(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Combine detail and broad hillshades into a bounded darkening factor.

Each source independently contributes shadow attenuation. The selected
blend mode combines the two adjusted illumination fields. Gamma shapes
the combined field, then an optional shadow floor continuously lifts
deep shadows. Use ``protected_multiply`` during compositing to protect
dark surfaces.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

s1_strength:
    Source 1 influence in [0, 1]. Zero disables source 1 shading;
    one uses its full source attenuation.
s2_strength:
    Source 2 influence in [0, 1]. Zero disables source 2 shading;
    one uses its full source attenuation.
gamma:
    Power exponent in [0.1, 6]. One preserves combined illumination;
    lower values lighten midtones and higher values darken them.
    Zero and full illumination remain unchanged by gamma alone.
shadow_floor:
    Continuous tonal remapping in [0, 1], default 0. Zero
    preserves the gamma-shaped signal; one disables shading.
    Higher values lift deep shadows without hard clipping,
    retaining full illumination at one. Combine with higher gamma
    to darken lighter shadows. This is relative illumination, not
    absolute RGB brightness.
blend_mode:
    ``darken`` selects the darker adjusted source per pixel;
    ``multiply`` allows attenuation from both sources to accumulate.
input_scale:
    Encoding divisor for both sources, default 255 for uint8
    hillshades. Not an artistic strength control.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

The input rasters encode neutral illumination as 1 after scaling.
Invalid source pixels contribute neutral illumination, never zero.
Gamma is the sole power exponent. The resulting signal is remapped
as ``shadow_floor + (1 - shadow_floor) * combined ** gamma``.
No hard factor clipping, fixed exponent or histogram normalization
is applied. Absolute output brightness protection is separate.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Raster arrays indexed by configured source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Optional source-validity masks, 0 for invalid, 1 for valid. | *required*
`name` | <code>[str](#str)</code> | Factor identifier used in diagnostics. | *required*
`lib_ctx` | <code>[FactorContext](#landweaverserver.render.factor_engine.FactorContext)</code> | Render context with source names and configuration params. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Two-dimensional float32 shading multiplier in [0, 1].

###### `landweaverserver.render.factor_library.FactorLibrary.theme_composite`

```python
theme_composite(data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], name: str, lib_ctx: FactorContext) -> np.ndarray
```

Refine categorical boundaries while keeping their original category IDs.

Each category can have a different boundary character: crisp glaciers,
irregular rocky areas, or softly changing vegetation regions. Category masks
are refined separately so adjacent classes need not have identical edges.
Where influences overlap, the strongest category influence determines the
final mask strength.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Builds category-specific masks and computes a maximum of their
refined influence fields, gated by the source validity mask. Despite
the operation name, the returned factor is an influence raster, not
a raster of resolved category IDs.

</details>

##### `landweaverserver.render.factor_library.factor_op`

```python
factor_op(factor_op_name: str)
```

Registers a Factor Op and enforces the (H, W, 1) storage contract.

#### `landweaverserver.render.file_resolver`

Resolve logical supporting-file names in render configurations.

**Classes:**

Name | Description
---- | -----------
[`FileResolver`](#landweaverserver.render.file_resolver.FileResolver) | The ``files`` mapping provides logical names for resources such as color ramps.

##### `landweaverserver.render.file_resolver.FileResolver`

```python
FileResolver(data: Mapping[str, Any], config_path: Path) -> None
```

The ``files`` mapping provides logical names for resources such as color ramps.
Relative paths are interpreted from the configuration directory.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data` | <code>[Mapping](#collections.abc.Mapping)[[str](#str), [Any](#typing.Any)]</code> | Configuration mapping containing the ``files`` section. | *required*
`config_path` | <code>[Path](#pathlib.Path)</code> | Path of the configuration document, which establishes the base directory for relative paths and appears in diagnostics. | *required*

**Functions:**

Name | Description
---- | -----------
[`iterate_files`](#landweaverserver.render.file_resolver.FileResolver.iterate_files) | Yield configured file names with their resolved paths in YAML order.
[`resolve_file`](#landweaverserver.render.file_resolver.FileResolver.resolve_file) | Return the canonical path associated with a logical file key.

###### `landweaverserver.render.file_resolver.FileResolver.iterate_files`

```python
iterate_files(*, used_by: str, require_exists: bool = False) -> Iterator[tuple[str, Path]]
```

Yield configured file names with their resolved paths in YAML order.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`used_by` | <code>[str](#str)</code> | Consumer name for error diagnostics. | *required*
`require_exists` | <code>[bool](#bool)</code> | Require every yielded path to refer to an existing file. | <code>False</code>

**Yields:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[str](#str), [Path](#pathlib.Path)]</code> | Pairs of logical file key and resolved path.

###### `landweaverserver.render.file_resolver.FileResolver.resolve_file`

```python
resolve_file(file_key: str, *, used_by: str, require_exists: bool = False) -> Path
```

Return the canonical path associated with a logical file key.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`file_key` | <code>[str](#str)</code> | Name declared under ``files``. | *required*
`used_by` | <code>[str](#str)</code> | Consumer name for error diagnostics. | *required*
`require_exists` | <code>[bool](#bool)</code> | Raise a configuration error if the file is absent. | <code>False</code>

**Returns:**

Type | Description
---- | -----------
<code>[Path](#pathlib.Path)</code> | Resolved absolute filesystem path.

**Raises:**

Type | Description
---- | -----------
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If the section, key, or required file is missing.
<code>[TypeError](#TypeError)</code> | If the configured path is not a string.
<code>[ValueError](#ValueError)</code> | If the configured path is empty.

#### `landweaverserver.render.input_manifest`

Read LiteBuild profile manifests for LandWeaver raster input resolution.

WARNING - The Manifest Subsystem is the most complex part of LandWeaverServer
and the number one source of defects. Always review MANIFEST_DEFECTS.md to ensure
you are not reintroducing another defect.

This module validates LiteBuild manifest input declarations and provides a
resolved source paths. Raster files are never opened.
Paths within manifests resolve against their declared project root.

**Classes:**

Name | Description
---- | -----------
[`InputManifest`](#landweaverserver.render.input_manifest.InputManifest) | Validated INPUTS and direct REQUIRES for one consuming LiteBuild step.

##### `landweaverserver.render.input_manifest.InputManifest`

```python
InputManifest(*, path: Path, project_root: Path, profile: str, step: str, inputs: frozenset[Path], requires: dict[str, Path]) -> None
```

Validated INPUTS and direct REQUIRES for one consuming LiteBuild step.

Call :meth:`load` once during job preparation, then use
:meth:`source_path` and :meth:`verify_config_inputs`. REQUIRES keys
are semantic raster source names. INPUTS is the flat inventory of all
resolved input file paths, including upstream outputs.

**Functions:**

Name | Description
---- | -----------
[`load`](#landweaverserver.render.input_manifest.InputManifest.load) | Load a profile manifest and validate the selected consuming step.
[`source_path`](#landweaverserver.render.input_manifest.InputManifest.source_path) | Return the direct REQUIRES path for a semantic raster source.
[`verify_config_inputs`](#landweaverserver.render.input_manifest.InputManifest.verify_config_inputs) | Verify the config and all resolved `files:` assets are declared INPUTS.

###### `landweaverserver.render.input_manifest.InputManifest.load`

```python
load(path: str | Path, *, expected_profile: str, step: str = 'LandWeaver') -> 'InputManifest'
```

Load a profile manifest and validate the selected consuming step.

Raises ValueError for malformed declarations and OSError for files that
cannot be opened. These are job-preparation errors, not daemon failures.

###### `landweaverserver.render.input_manifest.InputManifest.source_path`

```python
source_path(source_key: str) -> Path
```

Return the direct REQUIRES path for a semantic raster source.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`source_key` | <code>[str](#str)</code> | Semantic dependency name in the consuming step. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Path](#pathlib.Path)</code> | Resolved raster path, without opening the raster.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the semantic dependency is not declared.

###### `landweaverserver.render.input_manifest.InputManifest.verify_config_inputs`

```python
verify_config_inputs(*, config_path: str | Path, files: Mapping[str, str | Path]) -> None
```

Verify the config and all resolved `files:` assets are declared INPUTS.

`files` must be a mapping of logical file key to canonical resolved path,
as supplied by RenderConfig.iterate_files(). This checks *declarations*,
not existence; the existing render checks own missing-file diagnostics.
The manifest is intentionally not required to list itself in INPUTS.

#### `landweaverserver.render.job_resolver`

**Classes:**

Name | Description
---- | -----------
[`JobResolver`](#landweaverserver.render.job_resolver.JobResolver) | 

##### `landweaverserver.render.job_resolver.JobResolver`

```python
JobResolver(config_loader: Callable[[Path], RenderConfig], render_system)
```

**Functions:**

Name | Description
---- | -----------
[`build_output_profile`](#landweaverserver.render.job_resolver.JobResolver.build_output_profile) | Assemble the GeoTIFF profile from anchor geometry and explicit encoding.
[`build_temp_output_path`](#landweaverserver.render.job_resolver.JobResolver.build_temp_output_path) | Build a temporary output path in the same directory as the final output.
[`can_reuse_output`](#landweaverserver.render.job_resolver.JobResolver.can_reuse_output) | Return whether an existing full-render output is current.
[`create_job_manifest`](#landweaverserver.render.job_resolver.JobResolver.create_job_manifest) | Existing orchestrator entry point until Step 3 integrates two-phase setup.
[`init_job_manifest`](#landweaverserver.render.job_resolver.JobResolver.init_job_manifest) | Create a job manifest with request and server identities.
[`resolve_job_manifest`](#landweaverserver.render.job_resolver.JobResolver.resolve_job_manifest) | Resolve a manifest in place; mark it READY only after full success.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`render_system`](#landweaverserver.render.job_resolver.JobResolver.render_system) |  | Parse the client json job request and create a job manifest

###### `landweaverserver.render.job_resolver.JobResolver.render_system`

```python
render_system = render_system
```

Parse the client json job request and create a job manifest

###### `landweaverserver.render.job_resolver.JobResolver.build_output_profile`

```python
build_output_profile(io: IOManager, render_cfg: RenderConfig) -> dict
```

Assemble the GeoTIFF profile from anchor geometry and explicit encoding.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`io` | <code>[IOManager](#landweaverserver.pipeline.io_manager.IOManager)</code> | Open IO manager for the anchor dataset. | *required*
`render_cfg` | <code>[RenderConfig](#landweaverserver.render.render_config.RenderConfig)</code> | Validated render configuration containing output settings. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)</code> | Raster output profile dictionary.

###### `landweaverserver.render.job_resolver.JobResolver.build_temp_output_path`

```python
build_temp_output_path(final_path: Path, job_id: str) -> Path
```

Build a temporary output path in the same directory as the final output.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`final_path` | <code>[Path](#pathlib.Path)</code> | Final published output path. | *required*
`job_id` | <code>[str](#str)</code> | Active job identifier. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Path](#pathlib.Path)</code> | Temporary render output path.

###### `landweaverserver.render.job_resolver.JobResolver.can_reuse_output`

```python
can_reuse_output(*, render_cfg: RenderConfig, config_path: Path, build_dir: Path, region: str, final_out_path: Path, render_fraction: float, build_manifest: InputManifest | None = None, manifest_path: Path | None = None) -> bool
```

Return whether an existing full-render output is current.

Compare the output modification time against the render configuration,
the build manifest (in manifest mode), declared files, and resolved
raster sources. Preview renders are never reused.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`render_cfg` | <code>[RenderConfig](#landweaverserver.render.render_config.RenderConfig)</code> | Validated render configuration. | *required*
`config_path` | <code>[Path](#pathlib.Path)</code> | Path to the render configuration YAML. | *required*
`build_dir` | <code>[Path](#pathlib.Path)</code> | Directory containing the region's build outputs. | *required*
`region` | <code>[str](#str)</code> | Region name used to resolve raster source paths. | *required*
`final_out_path` | <code>[Path](#pathlib.Path)</code> | Final rendered output path. | *required*
`render_fraction` | <code>[float](#float)</code> | Requested fraction of the full image. | *required*
`build_manifest` | <code>[InputManifest](#landweaverserver.render.input_manifest.InputManifest) \| None</code> | Loaded manifest for manifest-based source resolution. | <code>None</code>
`manifest_path` | <code>[Path](#pathlib.Path) \| None</code> | Path to the loaded manifest; required when ``build_manifest`` is provided. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[bool](#bool)</code> | ``True`` if every declared input is no newer than the output;
<code>[bool](#bool)</code> | otherwise ``False``. Unreadable inputs invalidate reuse.

###### `landweaverserver.render.job_resolver.JobResolver.create_job_manifest`

```python
create_job_manifest(json_request: dict) -> JobManifest
```

Existing orchestrator entry point until Step 3 integrates two-phase setup.

###### `landweaverserver.render.job_resolver.JobResolver.init_job_manifest`

```python
init_job_manifest(json_request: dict) -> JobManifest
```

Create a job manifest with request and server identities.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`json_request` | <code>[dict](#dict)</code> | Validated request envelope dequeued by the orchestrator. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[JobManifest](#landweaverserver.pipeline.job_control.JobManifest)</code> | Newly initialized manifest; no render resources are resolved.

###### `landweaverserver.render.job_resolver.JobResolver.resolve_job_manifest`

```python
resolve_job_manifest(manifest: JobManifest, json_request: dict) -> None
```

Resolve a manifest in place; mark it READY only after full success.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`manifest` | <code>[JobManifest](#landweaverserver.pipeline.job_control.JobManifest)</code> | FAILED manifest from ``init_job_manifest``. | *required*
`json_request` | <code>[dict](#dict)</code> | Original validated request envelope. | *required*

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the supplied manifest does not match the request.
<code>[Exception](#Exception)</code> | Existing configuration and resource exceptions are preserved.

#### `landweaverserver.render.noise_engine`

Generate and manage shared-memory caches for production noise.

**Classes:**

Name | Description
---- | -----------
[`NoiseEngine`](#landweaverserver.render.noise_engine.NoiseEngine) | Generate seamless, multi-scale, spatially correlated noise for terrain rendering.

**Functions:**

Name | Description
---- | -----------
[`noise_shm_name`](#landweaverserver.render.noise_engine.noise_shm_name) | Return the stable, compact shared-memory name for a noise profile.

##### `landweaverserver.render.noise_engine.NoiseEngine`

```python
NoiseEngine(cfg: RenderConfig, profiles: Dict[str, Any], create_shm: bool = False)
```

Generate seamless, multi-scale, spatially correlated noise for terrain rendering.

The noise engine creates continuous random raster fields with smooth, irregular
spatial patterns. These patterns resemble organic patches, mottling, and broad
variations used to introduce natural-looking irregularity into rendered maps.

Noise profiles blend multiple spatial scales to pair fine textures with broad
structures. Each scale is generated independently and summed according to its
configured weight. Periodic sampling ensures seamless rendering across tile
boundaries.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`cfg` | <code>[RenderConfig](#landweaverserver.render.render_config.RenderConfig)</code> | Configuration provider exposing ``get_global(name, default)``. | *required*
`profiles` | <code>[Dict](#typing.Dict)[[str](#str), [Any](#typing.Any)]</code> | Mapping of noise profile identifiers to configurations. | *required*
`create_shm` | <code>[bool](#bool)</code> | Whether this process creates and owns shared-memory caches. Workers use existing caches as consumers. | <code>False</code>

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

sigmas:
    Spatial scales of the noise layers, in pixels. Small values
    produce fine texture; large values produce broad patterns.
    Each value corresponds to a weight.

weights:
    Relative strength of each noise layer, in the same order
    as ``sigmas``. Larger values emphasize that scale.
    Nonpositive values disable the corresponding layer.

stretch:
    Vertical and horizontal scale multipliers, specified as
    ``[vertical, horizontal]``. ``[1, 1]`` produces rounded,
    isotropic patterns. Unequal values elongate features
    along the corresponding direction.

normalize:
    Optional fixed-amplitude normalization of the complete production
    field. Defaults to false for legacy profiles.

seed_offset:
    Offset added to the global random seed. Changes the
    pattern while preserving its scale, shape, and balance.
    Use different offsets for independent profiles.

</details>

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If padding is insufficient for seamless tile sampling.

**Functions:**

Name | Description
---- | -----------
[`attach_providers_shm`](#landweaverserver.render.noise_engine.NoiseEngine.attach_providers_shm) | Attach every provider handle during a worker's process switch.
[`cache_signature`](#landweaverserver.render.noise_engine.NoiseEngine.cache_signature) | Identify noise generation inputs independently of factor tuning.
[`cleanup`](#landweaverserver.render.noise_engine.NoiseEngine.cleanup) | Release all noise-provider shared-memory resources.
[`density_cache_name`](#landweaverserver.render.noise_engine.NoiseEngine.density_cache_name) | Return a distinct, compact name for a percentile cache.
[`detach_providers_shm`](#landweaverserver.render.noise_engine.NoiseEngine.detach_providers_shm) | Close every provider handle during worker job finalization.
[`get`](#landweaverserver.render.noise_engine.NoiseEngine.get) | Return the provider registered for a noise profile, if present.
[`required_density_ids`](#landweaverserver.render.noise_engine.NoiseEngine.required_density_ids) | Find configured profiles that require percentile sampling.
[`showtime`](#landweaverserver.render.noise_engine.NoiseEngine.showtime) | Print a timestamp and elapsed time for an informal diagnostic step.

###### `landweaverserver.render.noise_engine.NoiseEngine.attach_providers_shm`

```python
attach_providers_shm() -> None
```

Attach every provider handle during a worker's process switch.

Must be called inside worker subprocesses before attempting to slice
or read noise arrays.

###### `landweaverserver.render.noise_engine.NoiseEngine.cache_signature`

```python
cache_signature(cfg) -> tuple
```

Identify noise generation inputs independently of factor tuning.

###### `landweaverserver.render.noise_engine.NoiseEngine.cleanup`

```python
cleanup(unlink: bool = False) -> None
```

Release all noise-provider shared-memory resources.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`unlink` | <code>[bool](#bool)</code> | If ``True``, mark the OS-level shared-memory segments for immediate destruction. This must only be invoked by the root orchestrator during system shutdown. Workers must pass ``False`` to close their local handles without destroying the underlying buffer for sibling processes. | <code>False</code>

###### `landweaverserver.render.noise_engine.NoiseEngine.density_cache_name`

```python
density_cache_name(noise_id: str) -> str
```

Return a distinct, compact name for a percentile cache.

###### `landweaverserver.render.noise_engine.NoiseEngine.detach_providers_shm`

```python
detach_providers_shm() -> None
```

Close every provider handle during worker job finalization.

###### `landweaverserver.render.noise_engine.NoiseEngine.get`

```python
get(noise_id: str) -> Optional[NoiseProvider]
```

Return the provider registered for a noise profile, if present.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`noise_id` | <code>[str](#str)</code> | Configured profile identifier. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Optional](#typing.Optional)[[NoiseProvider](#landweaverserver.render.noise_library.NoiseProvider)]</code> | The matching :class:`NoiseProvider`, or ``None`` if unrecognized.

###### `landweaverserver.render.noise_engine.NoiseEngine.required_density_ids`

```python
required_density_ids(cfg) -> frozenset[str]
```

Find configured profiles that require percentile sampling.

###### `landweaverserver.render.noise_engine.NoiseEngine.showtime`

```python
showtime(msg: str) -> None
```

Print a timestamp and elapsed time for an informal diagnostic step.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`msg` | <code>[str](#str)</code> | Description of the event being timed. | *required*

##### `landweaverserver.render.noise_engine.noise_shm_name`

```python
noise_shm_name(noise_id: str) -> str
```

Return the stable, compact shared-memory name for a noise profile.

The readable prefix helps with diagnostics, while the hash distinguishes
identifiers that share the same leading characters.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`noise_id` | <code>[str](#str)</code> | Unique configured identifier for the noise profile. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | A deterministic shared-memory segment name.

#### `landweaverserver.render.noise_library`

Generate and sample configurable seamless noise for raster rendering.

Natural landscapes contain variation at many spatial scales: broad regional
changes are overlaid with progressively smaller terrain, vegetation, and
surface patterns. Single-scale noise generally looks either excessively smooth
or unnaturally granular. This engine produces Fractional Brownian Motion (fBm) style noise by combining
independent random fields that have been Gaussian-filtered at different scales.
The result can provide broad variation and fine texture within one reproducible
field.

This noise generator produces:

- Natural-looking rather than  synthetic texture
- Variation at several spatial scales
- Deterministic output
- Seamless periodic boundaries
- Optional directional structure
- Efficient reuse across render workers

Each layer, often called an octave, represents a different size of variation:

Large-scale layers create broad regions, swells, or ridges.
Medium-scale layers create terrain-like structure.
Small-scale layers add grain and surface texture.

Each layer is tuneable providing a wide range of effects

Gaussian filtering is performed in the frequency domain with two-dimensional
Fast Fourier Transforms (FFTs). This  provides several benefits:

* Broad filters remain practical because FFT cost is determined primarily by
  array dimensions rather than Gaussian radius.
* FFT filtering uses periodic boundary conditions. The generated field can
  therefore repeat without a hard discontinuity, while the padded cache exposes
  wrapped pixels to render windows that cross the core boundary.
* Gaussian filtering has no preferred direction when ``stretch=(1, 1)``,
  reducing grid-aligned artifacts. Unequal stretch values intentionally create
  elongated or directional patterns.

Noise profiles configure the Gaussian scales (``sigmas``), the contribution of
each scale (``weights``), directional stretching, and deterministic seed
offsets. These controls allow the same engine to produce fine surface grain,
broad regional modulation, or directional features such as dunes and glacial
flow patterns.

Typical cartographic uses include adding variation to flat land-cover colors,
modulating masks to create more organic visual transitions, introducing subtle
micro-relief before visual hillshading, and breaking up repeated surface
patterns.

Generating several 2048-by-2048 multi-scale FFT fields is computationally
expensive. This can  pre-generate configured profiles using multiple worker
threads and store each completed field in a shared-memory
cache that are padded. Multiple renderer processes can use these caches rather than
regenerating the noise or copying the complete arrays into private memory.

**Classes:**

Name | Description
---- | -----------
[`NoiseParams`](#landweaverserver.render.noise_library.NoiseParams) | Fully resolved inputs for one deterministic production noise field.
[`NoiseProvider`](#landweaverserver.render.noise_library.NoiseProvider) | Procedural noise provider

**Functions:**

Name | Description
---- | -----------
[`calibrate_density_noise`](#landweaverserver.render.noise_library.calibrate_density_noise) | Transform a production noise core into empirical percentile noise.
[`generate_fbm_noise_tile`](#landweaverserver.render.noise_library.generate_fbm_noise_tile) | Generate a seamless, multi-scale two-dimensional noise tile via spectral filtering.
[`generate_noise_profile`](#landweaverserver.render.noise_library.generate_noise_profile) | Generate the production noise field without shared memory.
[`noise_statistics`](#landweaverserver.render.noise_library.noise_statistics) | Measure the complete production core before periodic padding.
[`normalize_noise`](#landweaverserver.render.noise_library.normalize_noise) | Standardize a complete unpadded noise field without clipping.

##### `landweaverserver.render.noise_library.NoiseParams`

```python
NoiseParams(sigmas: tuple[float, ...], weights: tuple[float, ...], stretch: tuple[float, float] = (1.0, 1.0), seed: int = DEFAULT_NOISE_SEED, shape: tuple[int, int] = (CORE_NOISE_SIZE, CORE_NOISE_SIZE), normalize: bool = False) -> None
```

Fully resolved inputs for one deterministic production noise field.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`sigmas` | <code>[tuple](#tuple)[[float](#float), ...]</code> | Gaussian scales in pixels. | *required*
`weights` | <code>[tuple](#tuple)[[float](#float), ...]</code> | Contribution of each corresponding scale. | *required*
`stretch` | <code>[tuple](#tuple)[[float](#float), [float](#float)]</code> | Vertical and horizontal scale multipliers. | <code>(1.0, 1.0)</code>
`seed` | <code>[int](#int)</code> | Effective seed, including any profile-specific offset. | <code>[DEFAULT_NOISE_SEED](#landweaverserver.render.noise_library.DEFAULT_NOISE_SEED)</code>
`shape` | <code>[tuple](#tuple)[[int](#int), [int](#int)]</code> | Core output dimensions as ``(height, width)``. | <code>([CORE_NOISE_SIZE](#landweaverserver.render.noise_library.CORE_NOISE_SIZE), [CORE_NOISE_SIZE](#landweaverserver.render.noise_library.CORE_NOISE_SIZE))</code>
`normalize` | <code>[bool](#bool)</code> | Standardize the complete field to zero mean and fixed standard deviation after production mixing. | <code>False</code>

**Functions:**

Name | Description
---- | -----------
[`from_profile`](#landweaverserver.render.noise_library.NoiseParams.from_profile) | Resolve a configured profile into immutable generation parameters.

###### `landweaverserver.render.noise_library.NoiseParams.from_profile`

```python
from_profile(profile: Any, *, base_seed: int = DEFAULT_NOISE_SEED, shape: tuple[int, int] = (CORE_NOISE_SIZE, CORE_NOISE_SIZE)) -> NoiseParams
```

Resolve a configured profile into immutable generation parameters.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`profile` | <code>[Any](#typing.Any)</code> | Mapping or typed object describing a noise profile. | *required*
`base_seed` | <code>[int](#int)</code> | Global noise seed before the profile-specific offset. | <code>[DEFAULT_NOISE_SEED](#landweaverserver.render.noise_library.DEFAULT_NOISE_SEED)</code>
`shape` | <code>[tuple](#tuple)[[int](#int), [int](#int)]</code> | Core output dimensions. | <code>([CORE_NOISE_SIZE](#landweaverserver.render.noise_library.CORE_NOISE_SIZE), [CORE_NOISE_SIZE](#landweaverserver.render.noise_library.CORE_NOISE_SIZE))</code>

**Returns:**

Type | Description
---- | -----------
<code>[NoiseParams](#landweaverserver.render.noise_library.NoiseParams)</code> | Immutable parameters suitable for generation and value comparison.

##### `landweaverserver.render.noise_library.NoiseProvider`

```python
NoiseProvider(shm_name: str, shape: Tuple[int, int], dtype: np.dtype, density_shm_name: Optional[str] = None) -> None
```

Procedural noise provider
The 'tile' is stored once for all processes in Shared Memory to avoid large I/O

**Functions:**

Name | Description
---- | -----------
[`attach_shm`](#landweaverserver.render.noise_library.NoiseProvider.attach_shm) | WORKER SIDE: Map the shared memory into local process space.
[`close`](#landweaverserver.render.noise_library.NoiseProvider.close) | Close local shared-memory handles without removing the caches.
[`density_noise`](#landweaverserver.render.noise_library.NoiseProvider.density_noise) | Sample noise remapped to an approximately uniform distribution.
[`get_noise_signal`](#landweaverserver.render.noise_library.NoiseProvider.get_noise_signal) | fast slice for modifiers and LUTs.
[`unlink`](#landweaverserver.render.noise_library.NoiseProvider.unlink) | Remove the ordinary and percentile caches owned by the server.

###### `landweaverserver.render.noise_library.NoiseProvider.attach_shm`

```python
attach_shm() -> None
```

WORKER SIDE: Map the shared memory into local process space.

###### `landweaverserver.render.noise_library.NoiseProvider.close`

```python
close() -> None
```

Close local shared-memory handles without removing the caches.

###### `landweaverserver.render.noise_library.NoiseProvider.density_noise`

```python
density_noise(window: Window) -> np.ndarray
```

Sample noise remapped to an approximately uniform distribution.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`window` | <code>[Window](#rasterio.windows.Window)</code> | Spatial window in anchor raster pixel coordinates. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Float32 shared-memory view calibrated against the unpadded core.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the percentile cache has not been attached.

###### `landweaverserver.render.noise_library.NoiseProvider.get_noise_signal`

```python
get_noise_signal(r_base: int, c_base: int, h: int, w: int) -> np.ndarray
```

fast slice for modifiers and LUTs.
Returns a strictly (H, W, 1) float32 view.

###### `landweaverserver.render.noise_library.NoiseProvider.unlink`

```python
unlink() -> None
```

Remove the ordinary and percentile caches owned by the server.

##### `landweaverserver.render.noise_library.calibrate_density_noise`

```python
calibrate_density_noise(core: np.ndarray) -> np.ndarray
```

Transform a production noise core into empirical percentile noise.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`core` | <code>[ndarray](#numpy.ndarray)</code> | Finite, nonconstant, unpadded two-dimensional noise field. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Float32 percentile field with the original spatial structure.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the field is empty, nonfinite or constant.

##### `landweaverserver.render.noise_library.generate_fbm_noise_tile`

```python
generate_fbm_noise_tile(shape: tuple[int, int], *, sigmas: tuple[float, ...] = (1.5, 4.0, 10.0), weights: tuple[float, ...] = (0.4, 0.3, 0.3), stretch: tuple[float, float] = (1.0, 1.0), seed: int = 42) -> np.ndarray
```

Generate a seamless, multi-scale two-dimensional noise tile via spectral filtering.

Why Spectral Filtering Instead of Perlin or Spatial Blurring?
-------------------------------------------------------------
1. Perfect Boundary Periodicity:
   Convolving in the 2D frequency domain via the Fast Fourier Transform (FFT)
   inherently operates over a torus. The resulting tile seamlessly tiles
   infinitely in all directions without the boundary seams, edge fading, or
   mirroring required by spatial kernel convolutions or lattice gradient noise.

2. O(N log N) Large-Scale Structure:
   A spatial Gaussian blur with a standard deviation of ``sigma=50`` or ``100``
   requires massive kernel sizes (hundreds of pixels wide), making multi-scale
   spatial blurring prohibitively slow on 2048x2048 matrices. In frequency
   space, a Gaussian transfer function is an elementwise multiplication that
   costs the exact same regardless of whether ``sigma`` is 0.5 or 500.0.

3. Continuous Anisotropic Stretching:
   Unlike lattice noise (Perlin/Simplex), which is prone to grid alignment and
   axial artifacts when non-uniformly scaled, frequency-domain scaling reshapes
   the elliptical Gaussian envelope continuously, yielding realistic directional
   strata (e.g., wind erosion, sedimentary banding, or foliage drift).

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`shape` | <code>[tuple](#tuple)[[int](#int), [int](#int)]</code> | Output ``(height, width)`` dimensions in pixels. | *required*
`sigmas` | <code>[tuple](#tuple)[[float](#float), ...]</code> | Standard deviations of the Gaussian filter for each octave, expressed in pixel units. Smaller values isolate high-frequency grain; larger values produce broad, rolling macro-structures. | <code>(1.5, 4.0, 10.0)</code>
`weights` | <code>[tuple](#tuple)[[float](#float), ...]</code> | Amplitude contribution for each octave. Nonpositive weights silently bypass octave computation. | <code>(0.4, 0.3, 0.3)</code>
`stretch` | <code>[tuple](#tuple)[[float](#float), [float](#float)]</code> | ``(vertical_mult, horizontal_mult)`` applied to all sigmas. Values other than ``(1.0, 1.0)`` elongate features directionally. | <code>(1.0, 1.0)</code>
`seed` | <code>[int](#int)</code> | Deterministic random seed ensuring identical results across runs. | <code>42</code>

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | A 2D array of type ``float32`` normalized to the range ``[0.0, 1.0]``.

##### `landweaverserver.render.noise_library.generate_noise_profile`

```python
generate_noise_profile(params: NoiseParams) -> np.ndarray
```

Generate the production noise field without shared memory.

The returned core includes the same roll/mix and center offset used by
shared-memory rendering, so these parameters also describe its exact
content for client-side freshness comparisons.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`params` | <code>[NoiseParams](#landweaverserver.render.noise_library.NoiseParams)</code> | Fully resolved, immutable noise-generation parameters. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Float32 core field after production roll/mix, centered near zero.
<code>[ndarray](#numpy.ndarray)</code> | When normalization is enabled, its mean is zero and its standard
<code>[ndarray](#numpy.ndarray)</code> | deviation is ``NORMALIZED_NOISE_STD`` to floating-point precision.

##### `landweaverserver.render.noise_library.noise_statistics`

```python
noise_statistics(noise: np.ndarray) -> tuple[float, ...]
```

Measure the complete production core before periodic padding.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`noise` | <code>[ndarray](#numpy.ndarray)</code> | Two-dimensional production noise field. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[float](#float), ...]</code> | Minimum, maximum, mean, standard deviation, P05 and P95.

##### `landweaverserver.render.noise_library.normalize_noise`

```python
normalize_noise(noise: np.ndarray) -> np.ndarray
```

Standardize a complete unpadded noise field without clipping.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`noise` | <code>[ndarray](#numpy.ndarray)</code> | Full production core, after roll/mix and centering. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | Float32 field with zero mean and fixed population standard deviation.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the field is nonfinite or has negligible variance.

#### `landweaverserver.render.pixel_trace`

Collect actual RGB neighborhoods for one render tile.

**Classes:**

Name | Description
---- | -----------
[`PixelTrace`](#landweaverserver.render.pixel_trace.PixelTrace) | Capture nine samples at most per RGB array, without retaining array views.

**Functions:**

Name | Description
---- | -----------
[`contains_pixel`](#landweaverserver.render.pixel_trace.contains_pixel) | Check half-open window bounds so each pixel has exactly one owner.
[`resolve_trace_pixel`](#landweaverserver.render.pixel_trace.resolve_trace_pixel) | Resolve a validated geographic target to a global anchor pixel.

##### `landweaverserver.render.pixel_trace.PixelTrace`

```python
PixelTrace(pixel: tuple[int, int], window: Window, path: Path) -> None
```

Capture nine samples at most per RGB array, without retaining array views.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`pixel` | <code>[tuple](#tuple)[[int](#int), [int](#int)]</code> | Global column and row of the target. | *required*
`window` | <code>[Window](#rasterio.windows.Window)</code> | Owning tile's interior window in the same grid. | *required*
`path` | <code>[Path](#pathlib.Path)</code> | Diagnostic output path resolved during job preparation. | *required*

**Functions:**

Name | Description
---- | -----------
[`capture_inputs`](#landweaverserver.render.pixel_trace.PixelTrace.capture_inputs) | Capture existing referenced surfaces on first use.
[`capture_step`](#landweaverserver.render.pixel_trace.PixelTrace.capture_step) | Record the destination and effective factor of an executed step.
[`factor_details`](#landweaverserver.render.pixel_trace.PixelTrace.factor_details) | Return the conditioned center factor and diagnostic activity.
[`finish`](#landweaverserver.render.pixel_trace.PixelTrace.finish) | Capture converted CHW output and write the diagnostic once.
[`sample`](#landweaverserver.render.pixel_trace.PixelTrace.sample) | Extract a 3×3 HWC RGB neighborhood, retaining processing precision.

###### `landweaverserver.render.pixel_trace.PixelTrace.capture_inputs`

```python
capture_inputs(step, surfaces: dict) -> None
```

Capture existing referenced surfaces on first use.

###### `landweaverserver.render.pixel_trace.PixelTrace.capture_step`

```python
capture_step(step, surfaces: dict, buffers: dict, factor: np.ndarray | None = None) -> None
```

Record the destination and effective factor of an executed step.

###### `landweaverserver.render.pixel_trace.PixelTrace.factor_details`

```python
factor_details(op: str, factor: np.ndarray | None) -> tuple[float | None, bool]
```

Return the conditioned center factor and diagnostic activity.

Only known neutral operations may be suppressed. Non-finite factors
never establish inactivity. Edge samples use the owning tile only.

###### `landweaverserver.render.pixel_trace.PixelTrace.finish`

```python
finish(step, output: np.ndarray) -> None
```

Capture converted CHW output and write the diagnostic once.

###### `landweaverserver.render.pixel_trace.PixelTrace.sample`

```python
sample(rgb: np.ndarray) -> list
```

Extract a 3×3 HWC RGB neighborhood, retaining processing precision.

Unavailable or non-finite samples are represented by None. Sampling is
restricted to the tile interior even if the array has extra padding.

##### `landweaverserver.render.pixel_trace.contains_pixel`

```python
contains_pixel(window: Window, pixel: tuple[int, int]) -> bool
```

Check half-open window bounds so each pixel has exactly one owner.

##### `landweaverserver.render.pixel_trace.resolve_trace_pixel`

```python
resolve_trace_pixel(target: dict, anchor: DatasetReader, envelope: Window | None) -> tuple[int, int]
```

Resolve a validated geographic target to a global anchor pixel.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`target` | <code>[dict](#dict)</code> | WGS84 latitude and longitude from the validated request. | *required*
`anchor` | <code>[DatasetReader](#rasterio.io.DatasetReader)</code> | Authoritative anchor raster dataset. | *required*
`envelope` | <code>[Window](#rasterio.windows.Window) \| None</code> | Requested preview window, or None for the full raster. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[int](#int), [int](#int)]</code> | Zero-based column and row in the full anchor grid.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the target cannot be projected or is outside the render.

#### `landweaverserver.render.preview_extent`

Shared raster preview geometry for Render and Build workflows.

Bookmarks are normalized row/column positions. These functions calculate a
window around that position and, when needed, convert it to the source CRS's
geographic bounds for GDAL's ``-te xmin ymin xmax ymax`` argument.

**Classes:**

Name | Description
---- | -----------
[`RasterGeometry`](#landweaverserver.render.preview_extent.RasterGeometry) | Minimal raster metadata required for preview geometry.

**Functions:**

Name | Description
---- | -----------
[`calculate_preview_extent`](#landweaverserver.render.preview_extent.calculate_preview_extent) | Calculate a preview extent suitable for GDAL ``-te``.
[`calculate_preview_window`](#landweaverserver.render.preview_extent.calculate_preview_window) | Calculate the existing Render preview window from a normalized focus.

##### `landweaverserver.render.preview_extent.RasterGeometry`

Bases: <code>[Protocol](#typing.Protocol)</code>

Minimal raster metadata required for preview geometry.

##### `landweaverserver.render.preview_extent.calculate_preview_extent`

```python
calculate_preview_extent(src: RasterGeometry, render_fraction: float, rel_x: float, rel_y: float) -> tuple[float, float, float, float]
```

Calculate a preview extent suitable for GDAL ``-te``.

The returned coordinates use ``src.transform`` and the source raster's
CRS. No reprojection or spatial padding is performed. Build callers must
supply a source whose CRS matches the target ``Dem-Canonical.te`` CRS.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`src` | <code>[RasterGeometry](#landweaverserver.render.preview_extent.RasterGeometry)</code> | Raster with width, height, and affine transform. | *required*
`render_fraction` | <code>[float](#float)</code> | Fraction of capped source dimensions to preview. | *required*
`rel_x` | <code>[float](#float)</code> | Normalized horizontal focus position. | *required*
`rel_y` | <code>[float](#float)</code> | Normalized vertical focus position. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[float](#float), [float](#float), [float](#float), [float](#float)]</code> | Tuple of ``(xmin, ymin, xmax, ymax)`` in the source CRS.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the raster lacks a usable affine transform.

##### `landweaverserver.render.preview_extent.calculate_preview_window`

```python
calculate_preview_window(src: RasterGeometry, render_fraction: float, rel_x: float, rel_y: float) -> Window
```

Calculate the existing Render preview window from a normalized focus.

Preserves the original capped dimension calculation, 256-pixel offset
alignment, and final edge clamping. It does not add any halo or padding.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`src` | <code>[RasterGeometry](#landweaverserver.render.preview_extent.RasterGeometry)</code> | Raster with width and height (a Rasterio dataset is suitable). | *required*
`render_fraction` | <code>[float](#float)</code> | Fraction of capped source dimensions to preview. | *required*
`rel_x` | <code>[float](#float)</code> | Normalized horizontal (column) focus position. | *required*
`rel_y` | <code>[float](#float)</code> | Normalized vertical (row) focus position. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Window](#rasterio.windows.Window)</code> | A window in source pixel coordinates.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If dimensions, fraction, or focus values are invalid.

#### `landweaverserver.render.qml_palette`

**Classes:**

Name | Description
---- | -----------
[`QmlPalette`](#landweaverserver.render.qml_palette.QmlPalette) | QGIS paletted raster style: value -> (label,color,alpha) and label -> value.

**Functions:**

Name | Description
---- | -----------
[`load_qml_palette`](#landweaverserver.render.qml_palette.load_qml_palette) | Parse a QGIS QML raster palette (paletted renderer) into a lookup object.

##### `landweaverserver.render.qml_palette.QmlPalette`

```python
QmlPalette(entries_by_value: Mapping[int, QmlPaletteEntry], value_by_label: Mapping[str, int]) -> None
```

QGIS paletted raster style: value -> (label,color,alpha) and label -> value.

**Functions:**

Name | Description
---- | -----------
[`build_lut_rgb`](#landweaverserver.render.qml_palette.QmlPalette.build_lut_rgb) | Build  RGB LUT for uint8 index rasters.
[`build_lut_rgba`](#landweaverserver.render.qml_palette.QmlPalette.build_lut_rgba) | Build dense RGBA LUT for uint8 index rasters (QGIS-consistent alpha).
[`load`](#landweaverserver.render.qml_palette.QmlPalette.load) | Load a QGIS QML paletted raster style.
[`value_for_label`](#landweaverserver.render.qml_palette.QmlPalette.value_for_label) | Return palette value for a label (case/whitespace-insensitive).
[`values_for_labels`](#landweaverserver.render.qml_palette.QmlPalette.values_for_labels) | Return palette values for a set of labels.

###### `landweaverserver.render.qml_palette.QmlPalette.build_lut_rgb`

```python
build_lut_rgb(*, size: int = DEFAULT_LUT_SIZE, fill_rgb: RGB = (0, 0, 0)) -> np.ndarray
```

Build  RGB LUT for uint8 index rasters.

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | (size, 3) uint8 LUT.

###### `landweaverserver.render.qml_palette.QmlPalette.build_lut_rgba`

```python
build_lut_rgba(*, size: int = DEFAULT_LUT_SIZE, fill_rgba: RGBA = (0, 0, 0, 255)) -> np.ndarray
```

Build dense RGBA LUT for uint8 index rasters (QGIS-consistent alpha).

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | (size, 4) uint8 LUT.

###### `landweaverserver.render.qml_palette.QmlPalette.load`

```python
load(path: Path) -> 'QmlPalette'
```

Load a QGIS QML paletted raster style.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`path` | <code>[Path](#pathlib.Path)</code> | Path to a .qml file exported from QGIS for a paletted raster. | *required*

**Returns:**

Type | Description
---- | -----------
<code>'QmlPalette'</code> | Parsed `QmlPalette`.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the QML does not contain a paletted raster palette.

###### `landweaverserver.render.qml_palette.QmlPalette.value_for_label`

```python
value_for_label(label: str) -> int
```

Return palette value for a label (case/whitespace-insensitive).

###### `landweaverserver.render.qml_palette.QmlPalette.values_for_labels`

```python
values_for_labels(labels: set[str]) -> set[int]
```

Return palette values for a set of labels.

##### `landweaverserver.render.qml_palette.load_qml_palette`

```python
load_qml_palette(path: Path) -> QmlPalette
```

Parse a QGIS QML raster palette (paletted renderer) into a lookup object.

#### `landweaverserver.render.render_config`

Render-specific configuration document.

**Classes:**

Name | Description
---- | -----------
[`RenderConfig`](#landweaverserver.render.render_config.RenderConfig) | Represent a validated LandWeaver render configuration and runtime state.

##### `landweaverserver.render.render_config.RenderConfig`

```python
RenderConfig(config_path: Path, data: dict[str, Any]) -> None
```

Bases: <code>[ConfigDocument](#landweaverserver.render.config_document.ConfigDocument)</code>

Represent a validated LandWeaver render configuration and runtime state.

**Functions:**

Name | Description
---- | -----------
[`from_data`](#landweaverserver.render.render_config.RenderConfig.from_data) | Validate and construct a render configuration without file I/O.
[`get_global`](#landweaverserver.render.render_config.RenderConfig.get_global) | Return one top-level configuration value.
[`get_hashes`](#landweaverserver.render.render_config.RenderConfig.get_hashes) | Return deterministic topology, logic, and style hashes.
[`get_logic`](#landweaverserver.render.render_config.RenderConfig.get_logic) | Return one renderer logic configuration block.
[`get_max_halo`](#landweaverserver.render.render_config.RenderConfig.get_max_halo) | Return the maximum halo required by configured sources.
[`get_smoothing_specs`](#landweaverserver.render.render_config.RenderConfig.get_smoothing_specs) | Return thematic smoothing configuration.
[`get_spec`](#landweaverserver.render.render_config.RenderConfig.get_spec) | Return the runtime source specification for a source key.
[`get_surface_spec`](#landweaverserver.render.render_config.RenderConfig.get_surface_spec) | Return one normalized surface specification.
[`iterate_files`](#landweaverserver.render.render_config.RenderConfig.iterate_files) | Yield configured supporting files through :class:`FileResolver`.
[`iterate_sources`](#landweaverserver.render.render_config.RenderConfig.iterate_sources) | Yield configured raster sources through :class:`RasterSourceResolver`.
[`load`](#landweaverserver.render.render_config.RenderConfig.load) | Load, validate, and normalize a render configuration.
[`resolve_file`](#landweaverserver.render.render_config.RenderConfig.resolve_file) | Resolve a supporting-file key through :class:`FileResolver`.
[`resolve_source`](#landweaverserver.render.render_config.RenderConfig.resolve_source) | Resolve a raster source through :class:`RasterSourceResolver`.
[`source_suffix`](#landweaverserver.render.render_config.RenderConfig.source_suffix) | Return a standalone source suffix through :class:`RasterSourceResolver`.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`manifest_sources`](#landweaverserver.render.render_config.RenderConfig.manifest_sources) | <code>[list](#list)[[str](#str)]</code> | Return the declared semantic raster source names.
[`manifest_step`](#landweaverserver.render.render_config.RenderConfig.manifest_step) | <code>[str](#str)</code> | Return the configured consuming LiteBuild step.
[`output`](#landweaverserver.render.render_config.RenderConfig.output) | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Return a copy of the validated GeoTIFF encoding settings.
[`uses_manifest`](#landweaverserver.render.render_config.RenderConfig.uses_manifest) | <code>[bool](#bool)</code> | Whether the configuration uses LiteBuild manifest sources.

###### `landweaverserver.render.render_config.RenderConfig.manifest_sources`

```python
manifest_sources: list[str]
```

Return the declared semantic raster source names.

###### `landweaverserver.render.render_config.RenderConfig.manifest_step`

```python
manifest_step: str
```

Return the configured consuming LiteBuild step.

###### `landweaverserver.render.render_config.RenderConfig.output`

```python
output: dict[str, Any]
```

Return a copy of the validated GeoTIFF encoding settings.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

compress: Lossless compression: none, deflate, lzw, or zstd.
    ZSTD requires support in the installed GDAL build.
predictor: 1 disables prediction; 2 enables horizontal differencing.
    Uncompressed output requires 1.
bigtiff: BigTIFF creation policy: YES, NO, IF_NEEDED, or IF_SAFER.

</details>

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Explicit output encoding settings, independent of raster geometry.

###### `landweaverserver.render.render_config.RenderConfig.uses_manifest`

```python
uses_manifest: bool
```

Whether the configuration uses LiteBuild manifest sources.

###### `landweaverserver.render.render_config.RenderConfig.from_data`

```python
from_data(data: dict[str, Any], *, config_path: Path | str) -> Self
```

Validate and construct a render configuration without file I/O.

The input must be a complete parsed YAML mapping. Validation uses the
same Cerberus schema, normalization, source-mode constraints, and runtime
construction as :meth:`load`. The caller's mapping (including nested
containers) is never modified, even when validation fails.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data` | <code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Complete, unsaved configuration property tree. | *required*
`config_path` | <code>[Path](#pathlib.Path) \| [str](#str)</code> | Intended configuration filename, used for diagnostics and resolution of paths relative to the configuration directory. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Self](#typing.Self)</code> | Fully validated render configuration with its runtime model.

**Raises:**

Type | Description
---- | -----------
<code>[TypeError](#TypeError)</code> | If ``data`` is not a mapping.
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If schema or rendering constraints fail.

###### `landweaverserver.render.render_config.RenderConfig.get_global`

```python
get_global(key: str, default: Any = None) -> Any
```

Return one top-level configuration value.

###### `landweaverserver.render.render_config.RenderConfig.get_hashes`

```python
get_hashes() -> dict[str, str]
```

Return deterministic topology, logic, and style hashes.

###### `landweaverserver.render.render_config.RenderConfig.get_logic`

```python
get_logic(key: str) -> dict[str, Any]
```

Return one renderer logic configuration block.

###### `landweaverserver.render.render_config.RenderConfig.get_max_halo`

```python
get_max_halo() -> int
```

Return the maximum halo required by configured sources.

###### `landweaverserver.render.render_config.RenderConfig.get_smoothing_specs`

```python
get_smoothing_specs() -> dict[str, Any]
```

Return thematic smoothing configuration.

###### `landweaverserver.render.render_config.RenderConfig.get_spec`

```python
get_spec(key: SourceKey, default: Any = None) -> SourceRndrSpec | Any
```

Return the runtime source specification for a source key.

###### `landweaverserver.render.render_config.RenderConfig.get_surface_spec`

```python
get_surface_spec(key: str) -> SurfaceSpec | None
```

Return one normalized surface specification.

###### `landweaverserver.render.render_config.RenderConfig.iterate_files`

```python
iterate_files(*, used_by: str, require_exists: bool = False)
```

Yield configured supporting files through :class:`FileResolver`.

###### `landweaverserver.render.render_config.RenderConfig.iterate_sources`

```python
iterate_sources(*, build_dir: Path, region: str, used_by: str, require_exists: bool = False, build_manifest: 'InputManifest | None' = None)
```

Yield configured raster sources through :class:`RasterSourceResolver`.

###### `landweaverserver.render.render_config.RenderConfig.load`

```python
load(file_path: Path | str) -> Self
```

Load, validate, and normalize a render configuration.

###### `landweaverserver.render.render_config.RenderConfig.resolve_file`

```python
resolve_file(file_key: str, *, used_by: str, require_exists: bool = False) -> Path
```

Resolve a supporting-file key through :class:`FileResolver`.

###### `landweaverserver.render.render_config.RenderConfig.resolve_source`

```python
resolve_source(source_key: str, *, build_dir: Path, region: str, used_by: str, require_exists: bool = False, build_manifest: 'InputManifest | None' = None) -> Path
```

Resolve a raster source through :class:`RasterSourceResolver`.

###### `landweaverserver.render.render_config.RenderConfig.source_suffix`

```python
source_suffix(source_key: str, *, used_by: str) -> str
```

Return a standalone source suffix through :class:`RasterSourceResolver`.

#### `landweaverserver.render.render_report`

**Classes:**

Name | Description
---- | -----------
[`RenderConfigError`](#landweaverserver.render.render_report.RenderConfigError) | Raised when the render configuration is logically invalid or missing files.

**Functions:**

Name | Description
---- | -----------
[`generate_render_report`](#landweaverserver.render.render_report.generate_render_report) | Generate a navigable,  Markdown rendering report.
[`validate_configuration`](#landweaverserver.render.render_report.validate_configuration) | Performs a logical audit of the compositing sequence using a raw dictionary.

##### `landweaverserver.render.render_report.RenderConfigError`

Bases: <code>[ValueError](#ValueError)</code>

Raised when the render configuration is logically invalid or missing files.

##### `landweaverserver.render.render_report.generate_render_report`

```python
generate_render_report(config_dict: Dict[str, Any], errors: List[str]) -> str
```

Generate a navigable,  Markdown rendering report.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`config_dict` | <code>[Dict](#typing.Dict)[[str](#str), [Any](#typing.Any)]</code> | Raw rendering configuration. | *required*
`errors` | <code>[List](#typing.List)[[str](#str)]</code> | Configuration validation messages. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | Markdown with a linked table of contents and active pipeline steps.

##### `landweaverserver.render.render_report.validate_configuration`

```python
validate_configuration(config_dict: Dict[str, Any]) -> List[str]
```

Performs a logical audit of the compositing sequence using a raw dictionary.
This can be used by the Editor on in-memory data, or the Server on loaded YAML.
Ignores any item with `hidden: True`.

#### `landweaverserver.render.render_structure_analyzer`

Describe the active LandWeaver rendering structure without raster processing.

The report is an informational projection of a validated ``RenderConfig``.
It never audits the configuration, opens imagery, creates engines, or resolves
files. Unavailable definitions receive ``"missing"`` as their description.

**Classes:**

Name | Description
---- | -----------
[`RenderStructureAnalyzer`](#landweaverserver.render.render_structure_analyzer.RenderStructureAnalyzer) | Create a presentation-ready, metadata-only structural summary.

**Functions:**

Name | Description
---- | -----------
[`generate_render_structure`](#landweaverserver.render.render_structure_analyzer.generate_render_structure) | Build a JSON-compatible render structural summary.

##### `landweaverserver.render.render_structure_analyzer.RenderStructureAnalyzer`

```python
RenderStructureAnalyzer(render_config: Any) -> None
```

Create a presentation-ready, metadata-only structural summary.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`render_config` | <code>[Any](#typing.Any)</code> | Already constructed and validated ``RenderConfig``. | *required*

The renderer's normal configuration validation is the sole authority on
correctness. This class does not produce errors, warnings or diagnostics.

**Functions:**

Name | Description
---- | -----------
[`generate`](#landweaverserver.render.render_structure_analyzer.RenderStructureAnalyzer.generate) | Return the complete structural model using only configuration metadata.

###### `landweaverserver.render.render_structure_analyzer.RenderStructureAnalyzer.generate`

```python
generate() -> dict[str, Any]
```

Return the complete structural model using only configuration metadata.

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Versioned dictionary compatible with Render Structural Report.

##### `landweaverserver.render.render_structure_analyzer.generate_render_structure`

```python
generate_render_structure(render_config: Any) -> dict[str, Any]
```

Build a JSON-compatible render structural summary.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`render_config` | <code>[Any](#typing.Any)</code> | Validated and normalized server ``RenderConfig``. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[dict](#dict)[[str](#str), [Any](#typing.Any)]</code> | Structural report dictionary, requiring no raster job resources.

#### `landweaverserver.render.render_system`

**Classes:**

Name | Description
---- | -----------
[`RenderSystem`](#landweaverserver.render.render_system.RenderSystem) | Orchestrator-side container for rendering logic.

##### `landweaverserver.render.render_system.RenderSystem`

```python
RenderSystem()
```

Orchestrator-side container for rendering logic.
Handles persistent engines and packages them into worker contexts.

**Functions:**

Name | Description
---- | -----------
[`get_region_hash`](#landweaverserver.render.render_system.RenderSystem.get_region_hash) | Create a stable hash based on file paths and modification timestamps.
[`init_render_engines`](#landweaverserver.render.render_system.RenderSystem.init_render_engines) | Setup render engines for job.
[`prepare_job_contexts`](#landweaverserver.render.render_system.RenderSystem.prepare_job_contexts) | Synchronizes engines with the manifest and builds the
[`resolve_job_hashes`](#landweaverserver.render.render_system.RenderSystem.resolve_job_hashes) | Consolidates YAML state and File-System state into buckets.

###### `landweaverserver.render.render_system.RenderSystem.get_region_hash`

```python
get_region_hash(resources: RequiredResources) -> str
```

Create a stable hash based on file paths and modification timestamps.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`resources` | <code>[RequiredResources](#landweaverserver.common.keys.RequiredResources)</code> | Resolved render resources. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | Stable hash representing the current source-data region context.

###### `landweaverserver.render.render_system.RenderSystem.init_render_engines`

```python
init_render_engines(render_cfg, resources, eng_resources)
```

Setup render engines for job.

###### `landweaverserver.render.render_system.RenderSystem.prepare_job_contexts`

```python
prepare_job_contexts(manifest: JobManifest) -> Tuple[ReaderContext, WorkerContext, WriterContext]
```

Synchronizes engines with the manifest and builds the
serialization-ready contexts for the workers.

###### `landweaverserver.render.render_system.RenderSystem.resolve_job_hashes`

```python
resolve_job_hashes(render_cfg: RenderConfig, resources: RequiredResources)
```

Consolidates YAML state and File-System state into buckets.

#### `landweaverserver.render.render_task`

**Functions:**

Name | Description
---- | -----------
[`render_task`](#landweaverserver.render.render_task.render_task) | Render one tile and diagnose failures without changing error policy.

##### `landweaverserver.render.render_task.render_task`

```python
render_task(*, packet, ctx, workspace, out_pool, pool_map)
```

Render one tile and diagnose failures without changing error policy.

Every failure is logged with the job, tile, spatial window, and last
entered processing stage. Original exceptions and tracebacks propagate to
the worker loop unchanged; in particular, ``JobError`` remains recoverable
according to the worker's existing policy.

#### `landweaverserver.render.resource_resolver`

Resolve the runtime resources required by a render job.

**Functions:**

Name | Description
---- | -----------
[`derive_pipeline_requirements`](#landweaverserver.render.resource_resolver.derive_pipeline_requirements) | Determine the factors and input surfaces required by the active pipeline.
[`derive_resources`](#landweaverserver.render.resource_resolver.derive_resources) | Determine and resolve every resource required by one render job.

##### `landweaverserver.render.resource_resolver.derive_pipeline_requirements`

```python
derive_pipeline_requirements(*, pipeline: Iterable[Any], surface_specs: Iterable[SurfaceSpec], factor_specs: Iterable[FactorSpec]) -> PipelineRequirements
```

Determine the factors and input surfaces required by the active pipeline.

##### `landweaverserver.render.resource_resolver.derive_resources`

```python
derive_resources(*, render_cfg: 'RenderConfig', build_dir: Path, region: str, build_manifest: 'InputManifest | None' = None) -> RequiredResources
```

Determine and resolve every resource required by one render job.

#### `landweaverserver.render.source_resolver`

Resolve raster sources declared by standalone or LiteBuild configurations.

**Classes:**

Name | Description
---- | -----------
[`SourceResolver`](#landweaverserver.render.source_resolver.SourceResolver) | Resolve named raster inputs from one of two exclusive source modes.

##### `landweaverserver.render.source_resolver.SourceResolver`

```python
SourceResolver(data: Mapping[str, Any], config_path: Path) -> None
```

Resolve named raster inputs from one of two exclusive source modes.

The ``sources`` section declares suffixes for standalone raster files.
An input path is constructed from the build directory, region name, and
configured suffix. The alternative ``manifest`` section names LiteBuild
semantic dependency names. In manifest mode, raster paths are obtained from a
validated build manifest; standalone suffixes are never used as fallback.

Exactly one of ``sources`` and ``manifest`` must be configured. Resource
existence is checked on request, not during ordinary configuration editing.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

step:
    Consuming LiteBuild workflow step whose REQUIRES mapping supplies
    the semantic raster dependencies. Set manifest.step to the exact
    step name, for example Render-LandWeaver. The current default is
    LandWeaver. The loaded manifest must match both this step and the
    requested render region/profile.

sources:
    In manifest mode, manifest.sources is the list of logical raster
    names available to the renderer. Each name must correspond to a
    dependency in the selected step's REQUIRES mapping. Use these
    names in factor and surface references, not raster filenames.
    Standalone mode instead declares a top-level sources mapping of
    logical names to filename suffixes; the modes are mutually exclusive.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`data` | <code>[Mapping](#collections.abc.Mapping)[[str](#str), [Any](#typing.Any)]</code> | Validated render configuration mapping. | *required*
`config_path` | <code>[Path](#pathlib.Path)</code> | Configuration file path used in validation diagnostics. | *required*

**Functions:**

Name | Description
---- | -----------
[`iterate_sources`](#landweaverserver.render.source_resolver.SourceResolver.iterate_sources) | Yield configured logical raster names and their resolved paths.
[`resolve_source`](#landweaverserver.render.source_resolver.SourceResolver.resolve_source) | Resolve one raster source using the configuration-declared mechanism.
[`source_suffix`](#landweaverserver.render.source_resolver.SourceResolver.source_suffix) | Look up the filename suffix for a standalone raster source.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`manifest_sources`](#landweaverserver.render.source_resolver.SourceResolver.manifest_sources) | <code>[list](#list)[[str](#str)]</code> | Semantic raster names declared in the render configuration.
[`manifest_step`](#landweaverserver.render.source_resolver.SourceResolver.manifest_step) | <code>[str](#str)</code> | LiteBuild consuming step; defaults to LandWeaver.
[`uses_manifest`](#landweaverserver.render.source_resolver.SourceResolver.uses_manifest) | <code>[bool](#bool)</code> | Whether this render configuration declares manifest-based sources.

###### `landweaverserver.render.source_resolver.SourceResolver.manifest_sources`

```python
manifest_sources: list[str]
```

Semantic raster names declared in the render configuration.

###### `landweaverserver.render.source_resolver.SourceResolver.manifest_step`

```python
manifest_step: str
```

LiteBuild consuming step; defaults to LandWeaver.

###### `landweaverserver.render.source_resolver.SourceResolver.uses_manifest`

```python
uses_manifest: bool
```

Whether this render configuration declares manifest-based sources.

###### `landweaverserver.render.source_resolver.SourceResolver.iterate_sources`

```python
iterate_sources(*, build_dir: Path, region: str, used_by: str, require_exists: bool = False, build_manifest: 'InputManifest | None' = None) -> Iterator[tuple[str, Path]]
```

Yield configured logical raster names and their resolved paths.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`build_dir` | <code>[Path](#pathlib.Path)</code> | Directory for standalone raster files. | *required*
`region` | <code>[str](#str)</code> | Region/profile name for the requested rasters. | *required*
`used_by` | <code>[str](#str)</code> | Name of the requesting consumer for diagnostics. | *required*
`require_exists` | <code>[bool](#bool)</code> | Whether each path must refer to an existing file. | <code>False</code>
`build_manifest` | <code>'InputManifest \| None'</code> | Required manifest for manifest-based resolution. | <code>None</code>

**Yields:**

Type | Description
---- | -----------
<code>[tuple](#tuple)[[str](#str), [Path](#pathlib.Path)]</code> | Pairs of logical source key and raster path, in configured order.

###### `landweaverserver.render.source_resolver.SourceResolver.resolve_source`

```python
resolve_source(source_key: str, *, build_dir: Path, region: str, used_by: str, require_exists: bool = False, build_manifest: 'InputManifest | None' = None) -> Path
```

Resolve one raster source using the configuration-declared mechanism.

A manifest-enabled configuration requires an already validated LiteBuild
manifest, supplied during job preparation. Standalone configurations retain
the original region + suffix filename convention. No fallback is permitted.
This method only resolves paths; it never opens raster datasets.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`source_key` | <code>[str](#str)</code> | Logical raster source identifier. | *required*
`build_dir` | <code>[Path](#pathlib.Path)</code> | Directory for standalone raster files. | *required*
`region` | <code>[str](#str)</code> | Region/profile name for the requested raster. | *required*
`used_by` | <code>[str](#str)</code> | Name of the requesting consumer for diagnostics. | *required*
`require_exists` | <code>[bool](#bool)</code> | Whether the resolved file must already exist. | <code>False</code>
`build_manifest` | <code>'InputManifest \| None'</code> | Validated LiteBuild manifest in manifest mode; must be omitted in standalone mode. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[Path](#pathlib.Path)</code> | Resolved raster path.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the manifest is missing, incompatible, or supplied in standalone mode.
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If a required source cannot be resolved.
<code>[TypeError](#TypeError)</code> | If a standalone source suffix is not text.

###### `landweaverserver.render.source_resolver.SourceResolver.source_suffix`

```python
source_suffix(source_key: str, *, used_by: str) -> str
```

Look up the filename suffix for a standalone raster source.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`source_key` | <code>[str](#str)</code> | Logical name defined under ``sources``. | *required*
`used_by` | <code>[str](#str)</code> | Name of the requesting consumer for diagnostics. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[str](#str)</code> | Suffix appended after the region name when forming the filename.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If manifest mode is active or the value is blank.
<code>[ConfigValidationError](#landweaverserver.common.yml_reader.ConfigValidationError)</code> | If the section or source key is missing.
<code>[TypeError](#TypeError)</code> | If the suffix is not a string.

#### `landweaverserver.render.spatial_math`

**Functions:**

Name | Description
---- | -----------
[`ZZnormalize_step`](#landweaverserver.render.spatial_math.ZZnormalize_step) | Strict 2D Normalizer. Returns a plane (H, W).
[`apply_contrast`](#landweaverserver.render.spatial_math.apply_contrast) | Apply contrast around the 0.5 midpoint and clamp to 0..1.
[`lerp`](#landweaverserver.render.spatial_math.lerp) | Safe lerp that prevents (H,W) + (H,W,1) -> (H,W,H) broadcasting.
[`normalize_step`](#landweaverserver.render.spatial_math.normalize_step) | Normalize values into the 0..1 range between min_v and max_v.

##### `landweaverserver.render.spatial_math.ZZnormalize_step`

```python
ZZnormalize_step(val: np.ndarray, min_v: float, max_v: float) -> np.ndarray
```

Strict 2D Normalizer. Returns a plane (H, W).

##### `landweaverserver.render.spatial_math.apply_contrast`

```python
apply_contrast(signal: np.ndarray, contrast: float) -> np.ndarray
```

Apply contrast around the 0.5 midpoint and clamp to 0..1.

##### `landweaverserver.render.spatial_math.lerp`

```python
lerp(a, b, t)
```

Safe lerp that prevents (H,W) + (H,W,1) -> (H,W,H) broadcasting.

##### `landweaverserver.render.spatial_math.normalize_step`

```python
normalize_step(val: np.ndarray, min_v: float, max_v: float) -> np.ndarray
```

Normalize values into the 0..1 range between min_v and max_v.

#### `landweaverserver.render.specs`

**Classes:**

Name | Description
---- | -----------
[`LogicSpec`](#landweaverserver.render.specs.LogicSpec) | 

##### `landweaverserver.render.specs.LogicSpec`

```python
LogicSpec(start: float = 0.0, full: float = 100.0, noise_amp: float = 0.0, noise_atten_power: float = 1.0, contrast: float = 1.0, max_opacity: float = 1.0, sensitivity: float = 1.0, blur_px: float = 0.0, glint_scale: Optional[float] = None, glint_floor: Optional[float] = None, ripple_scale: Optional[float] = None, strength: Optional[float] = None) -> None
```

**Functions:**

Name | Description
---- | -----------
[`from_dict`](#landweaverserver.render.specs.LogicSpec.from_dict) | Creates a spec from YAML data, ignoring extra keys.
[`to_dict`](#landweaverserver.render.specs.LogicSpec.to_dict) | Returns a clean dict for YAML export, removing None values.

###### `landweaverserver.render.specs.LogicSpec.from_dict`

```python
from_dict(data: Dict[str, Any])
```

Creates a spec from YAML data, ignoring extra keys.

###### `landweaverserver.render.specs.LogicSpec.to_dict`

```python
to_dict()
```

Returns a clean dict for YAML export, removing None values.

#### `landweaverserver.render.surface_engine`

**Classes:**

Name | Description
---- | -----------
[`SurfaceEngine`](#landweaverserver.render.surface_engine.SurfaceEngine) | 

**Functions:**

Name | Description
---- | -----------
[`strip_alpha_or_fail`](#landweaverserver.render.surface_engine.strip_alpha_or_fail) | Normalize a ramp color table to RGB.

##### `landweaverserver.render.surface_engine.SurfaceEngine`

```python
SurfaceEngine(cfg: RenderConfig)
```

**Functions:**

Name | Description
---- | -----------
[`configure_surface`](#landweaverserver.render.surface_engine.SurfaceEngine.configure_surface) | Pre-calculates the execution plan for all surfaces and modifiers.
[`generate_surfaces`](#landweaverserver.render.surface_engine.SurfaceEngine.generate_surfaces) | Synthesizes the required RGB surfaces for the current tile.
[`get_color_relief_paths`](#landweaverserver.render.surface_engine.SurfaceEngine.get_color_relief_paths) | Resolve required ramp surfaces through their explicit file references.
[`get_ramp_hash`](#landweaverserver.render.surface_engine.SurfaceEngine.get_ramp_hash) | HASH: Generates a fingerprint of the  assets used by the ramps.
[`load_surface_ramps`](#landweaverserver.render.surface_engine.SurfaceEngine.load_surface_ramps) | Load configured surface ramp files and build their lookup tables.

###### `landweaverserver.render.surface_engine.SurfaceEngine.configure_surface`

```python
configure_surface(resources: RequiredResources, output_dir: Optional[str] = None)
```

Pre-calculates the execution plan for all surfaces and modifiers.

###### `landweaverserver.render.surface_engine.SurfaceEngine.generate_surfaces`

```python
generate_surfaces(data_2d: dict, masks_2d: dict, factors_2d: dict, style_engine: Any, surface_inputs: Iterable[SurfaceKey], noises: NoiseEngine, window: Window, anchor_key: SourceKey) -> Dict[SurfaceKey, np.ndarray]
```

Synthesizes the required RGB surfaces for the current tile.
The comp engine will use blend ops and factors to combine these into the final result

###### `landweaverserver.render.surface_engine.SurfaceEngine.get_color_relief_paths`

```python
get_color_relief_paths(cfg: RenderConfig, resources: RequiredResources) -> Dict[str, Path]
```

Resolve required ramp surfaces through their explicit file references.

There is no surface-name lookup and no primary-surface fallback.
File existence is verified before the job starts rendering tiles.

###### `landweaverserver.render.surface_engine.SurfaceEngine.get_ramp_hash`

```python
get_ramp_hash(cfg: RenderConfig, resources: RequiredResources) -> str
```

HASH: Generates a fingerprint of the  assets used by the ramps.
Used by JobResolver to detect if a color palette file was edited.

###### `landweaverserver.render.surface_engine.SurfaceEngine.load_surface_ramps`

```python
load_surface_ramps(resources: RequiredResources) -> None
```

Load configured surface ramp files and build their lookup tables.

##### `landweaverserver.render.surface_engine.strip_alpha_or_fail`

```python
strip_alpha_or_fail(colors: np.ndarray, *, context: str) -> np.ndarray
```

Normalize a ramp color table to RGB.

#### `landweaverserver.render.surface_library`

Create the RGB color surfaces used in the final map.

Choose a surface operation based on the kind of geographic data you want
colorized:

- **Theme** (``theme``): Color discrete categories, such as vegetation,
  geology, or land cover, using their assigned theme colors.
- **Ramp** (``ramp``): Color continuous values, such as elevation or
  precipitation, using a configured color ramp.

After a surface is created, the **Color Mottle** (``color_mottle``)
modifier can add subtle, noise-driven color variation to large uniform
areas without changing their geographic classifications.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Surface providers are registered by operation name and produce RGB
tiles. The modifier operates on a supplied image in place. The engine
obtains color ramps, noise signals, and style resources upstream.

</details>

**Classes:**

Name | Description
---- | -----------
[`SurfaceContext`](#landweaverserver.render.surface_library.SurfaceContext) | Provide the resources shared by surface operations for one render tile.

**Functions:**

Name | Description
---- | -----------
[`color_mottle`](#landweaverserver.render.surface_library.color_mottle) | Apply spatially varying additive RGB shifts to a surface.
[`ramp`](#landweaverserver.render.surface_library.ramp) | Color continuous geographic values with a color ramp.
[`register_modifier`](#landweaverserver.render.surface_library.register_modifier) | Register a named color modifier for use by rendering operations.
[`surface_op`](#landweaverserver.render.surface_library.surface_op) | Register a renderer for a named surface operation.
[`theme`](#landweaverserver.render.surface_library.theme) | Color classified raster categories with theme colors.

##### `landweaverserver.render.surface_library.SurfaceContext`

```python
SurfaceContext(cfg: Any, noises: Any, window: Window, surfaces: Dict[Any, interp1d], target_shape: Tuple[int, int]) -> None
```

Provide the resources shared by surface operations for one render tile.

<details class="technical" open markdown="1">
<summary>Technical</summary>

The context carries configuration, shared-memory noise providers,
source-window coordinates, prepared color-ramp interpolators, and the
tile's output shape.

</details>

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`cfg`](#landweaverserver.render.surface_library.SurfaceContext.cfg) | <code>[Any](#typing.Any)</code> | Current render configuration.
[`noises`](#landweaverserver.render.surface_library.SurfaceContext.noises) | <code>[Any](#typing.Any)</code> | Noise providers attached to shared memory.
[`window`](#landweaverserver.render.surface_library.SurfaceContext.window) | <code>[Window](#rasterio.windows.Window)</code> | Source-window coordinates for the tile.
[`surfaces`](#landweaverserver.render.surface_library.SurfaceContext.surfaces) | <code>[Dict](#typing.Dict)[[Any](#typing.Any), [interp1d](#scipy.interpolate.interp1d)]</code> | Precomputed color-ramp interpolators indexed by surface key.
[`target_shape`](#landweaverserver.render.surface_library.SurfaceContext.target_shape) | <code>[Tuple](#typing.Tuple)[[int](#int), [int](#int)]</code> | Tile height and width, in pixels.

##### `landweaverserver.render.surface_library.color_mottle`

```python
color_mottle(img_block: np.ndarray, noise_signal: np.ndarray, profile: SurfaceModifierSpec, baked_vector: np.ndarray) -> np.ndarray
```

Apply spatially varying additive RGB shifts to a surface.

Use balanced shifts to add lighter and darker texture around a palette
color, or directional shifts to vary color in a single configured direction.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

shift_noise_id:
    Noise profile controlling the spatial pattern and patch size.

shift_mode:
    ``directional`` maps signed production noise to a multiplier in
    [0, 1]. ``balanced`` maps it to [-1, 1]. Omit to retain the
    historical direct signed-noise multiplier. Neither mode uses
    tile statistics or modifies the shared noise field.

rgb_shift_vector:
    Three relative RGB channel multipliers in [-1, 1]. Zero leaves
    a channel unchanged. In balanced mode the sign controls the
    direction of the channel change for positive noise.

max_rgb_shift:
    Maximum absolute channel shift in RGB units for the explicit
    modes, before applying the channel vector. Balanced mode permits
    twice the peak-to-peak variation of directional mode at equal strength.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Production noise is signed and centered near zero. Directional mode
clips ``noise + 0.5`` to [0, 1]; balanced mode clips ``2 * noise``
to [-1, 1]. The historical path uses the original noise unchanged.
The caller supplies a pre-scaled RGB vector. Preserve the existing
in-place float RGB arithmetic and downstream clipping contract.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`img_block` | <code>[ndarray](#numpy.ndarray)</code> | RGB array with shape ``(H, W, 3)``; modified in place. | *required*
`noise_signal` | <code>[ndarray](#numpy.ndarray)</code> | Signed noise array with shape ``(H, W, 1)``. | *required*
`profile` | <code>[SurfaceModifierSpec](#landweaverserver.common.keys.SurfaceModifierSpec)</code> | Modifier configuration, including the optional shift mode. | *required*
`baked_vector` | <code>[ndarray](#numpy.ndarray)</code> | Three precomputed RGB channel shifts. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | The same RGB image array, modified in place.

**Raises:**

Type | Description
---- | -----------
<code>[JobError](#landweaverserver.common.errors.JobError)</code> | If the shift mode is unsupported.

##### `landweaverserver.render.surface_library.ramp`

```python
ramp(ctx: SurfaceContext, spec: SurfaceSpec, data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], factors_2d: dict[str, np.ndarray], style_engine: ThemeEngine) -> np.ndarray
```

Color continuous geographic values with a color ramp.

A ``ramp`` surface maps values from an ``input_factor`` onto a selected
``color_ramp``. Each pixel's factor value determines its color, creating
a gradual transition instead of separate category colors.

**Best for:** Elevation, rainfall, terrain indices, and other smoothly
varying data.

**Set up:** Choose the factor to color and the ramp to apply. The ramp
should suit the factor's value range.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

input_factor:
    Continuous factor to color, such as elevation or rainfall.
    Its value range should be appropriate for the chosen ramp.

color_ramp:
    Key of a color ramp declared under ``files``. The ramp maps
    input-factor values to the desired color progression.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Uses the surface's precomputed color-ramp interpolator. Missing
factors or interpolators raise ``JobError``.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`ctx` | <code>[SurfaceContext](#landweaverserver.render.surface_library.SurfaceContext)</code> | Shared context holding precomputed color-ramp interpolators. | *required*
`spec` | <code>[SurfaceSpec](#landweaverserver.common.keys.SurfaceSpec)</code> | Surface specification containing ``input_factor`` and ``key``. | *required*
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source rasters (not read directly here). | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source masks (not read directly here). | *required*
`factors_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Computed factor arrays indexed by factor name. | *required*
`style_engine` | <code>[ThemeEngine](#landweaverserver.render.theme_engine.ThemeEngine)</code> | Theme-style engine (not read directly here). | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | NumPy array containing interpolated colors for the input factor.

##### `landweaverserver.render.surface_library.register_modifier`

```python
register_modifier(mod_id: str) -> Callable[[Callable[..., np.ndarray]], Callable[..., np.ndarray]]
```

Register a named color modifier for use by rendering operations.

<details class="technical" open markdown="1">
<summary>Technical</summary>

Stores the decorated function in the modifier registry.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`mod_id` | <code>[str](#str)</code> | Name used to locate the modifier in the registry. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Callable](#typing.Callable)[[[Callable](#typing.Callable)[..., [ndarray](#numpy.ndarray)]], [Callable](#typing.Callable)[..., [ndarray](#numpy.ndarray)]]</code> | A decorator that registers the supplied modifier function.

##### `landweaverserver.render.surface_library.surface_op`

```python
surface_op(surface_op_name: str) -> Callable[[Callable[..., np.ndarray]], Callable[..., np.ndarray]]
```

Register a renderer for a named surface operation.

<details class="technical" open markdown="1">
<summary>Technical</summary>

The decorated provider receives six arguments. Missing results raise
JobError; two-dimensional results are expanded to three channels.
Outputs are converted to ``float32``.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`surface_op_name` | <code>[str](#str)</code> | Operation name used by the surface registry and YAML ``surfaces.<name>.op`` field. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Callable](#typing.Callable)[[[Callable](#typing.Callable)[..., [ndarray](#numpy.ndarray)]], [Callable](#typing.Callable)[..., [ndarray](#numpy.ndarray)]]</code> | A decorator that registers the provider and normalizes its output.

##### `landweaverserver.render.surface_library.theme`

```python
theme(ctx: SurfaceContext, spec: SurfaceSpec, data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray], factors_2d: dict[str, np.ndarray], style_engine: ThemeEngine) -> np.ndarray
```

Color classified raster categories with theme colors.

A ``theme`` surface converts category IDs in a source raster into the
colors assigned by the theme palette. Each category receives a distinct
color rather than a position along a gradient.

**Best for:** Vegetation, geology, land cover, and other classified data.

**Set up:** Choose a ``source`` raster whose category IDs match the
configured theme. The theme palette determines the resulting colors.

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

source:
    Raster of category IDs to color. Its IDs must match the configured
    theme categories; otherwise the expected colors cannot be assigned.

</details>

<details class="technical" open markdown="1">
<summary>Technical</summary>

Category colors are resolved by the style engine using a tile context.
The operation raises ``JobError`` when the specified source is missing.

</details>

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`ctx` | <code>[SurfaceContext](#landweaverserver.render.surface_library.SurfaceContext)</code> | Shared surface context for the current tile. | *required*
`spec` | <code>[SurfaceSpec](#landweaverserver.common.keys.SurfaceSpec)</code> | Surface specification containing ``source`` and ``key``. | *required*
`data_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source rasters indexed by source name. | *required*
`masks_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Source validity masks (not read directly here). | *required*
`factors_2d` | <code>[dict](#dict)[[str](#str), [ndarray](#numpy.ndarray)]</code> | Computed factors (not read directly here). | *required*
`style_engine` | <code>[ThemeEngine](#landweaverserver.render.theme_engine.ThemeEngine)</code> | Theme-style engine that resolves category colors. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | NumPy array containing the rendered color surface for this tile.

#### `landweaverserver.render.task_routines`

**Classes:**

Name | Description
---- | -----------
[`RenderWorkspace`](#landweaverserver.render.task_routines.RenderWorkspace) | 

**Functions:**

Name | Description
---- | -----------
[`print_statistics`](#landweaverserver.render.task_routines.print_statistics) | Prints the Engine Tuning Report.
[`read_task`](#landweaverserver.render.task_routines.read_task) | Reads data into provided buffers.
[`write_task`](#landweaverserver.render.task_routines.write_task) | Write a rendered tile to disk and release transient output resources.

##### `landweaverserver.render.task_routines.RenderWorkspace`

```python
RenderWorkspace()
```

**Functions:**

Name | Description
---- | -----------
[`setup_style_state`](#landweaverserver.render.task_routines.RenderWorkspace.setup_style_state) | Synchronizes the persistent engines with the current job's context.

###### `landweaverserver.render.task_routines.RenderWorkspace.setup_style_state`

```python
setup_style_state(wkr_ctx: WorkerContext)
```

Synchronizes the persistent engines with the current job's context.

##### `landweaverserver.render.task_routines.print_statistics`

```python
print_statistics(stats: dict, proc_start: float, launch_elapsed: float, registry_meta: dict)
```

Prints the Engine Tuning Report.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`stats` | <code>[dict](#dict)</code> | {read, render, write, idle, count} | *required*
`proc_start` | <code>[float](#float)</code> | Time when writer process began loop | *required*
`launch_elapsed` | <code>[float](#float)</code> | Time from CLI start to engine start (Launch Tax) | *required*
`registry_meta` | <code>[dict](#dict)</code> | {hits, misses, static_used, static_total, is_cold} | *required*

##### `landweaverserver.render.task_routines.read_task`

```python
read_task(packet: BlockReadPacket, io_manager, data_buffer, mask_buffer)
```

Reads data into provided buffers.

##### `landweaverserver.render.task_routines.write_task`

```python
write_task(*, packet: WriterPacket, ctx: WriterContext, out_pool) -> None
```

Write a rendered tile to disk and release transient output resources.

#### `landweaverserver.render.theme_engine`

**Classes:**

Name | Description
---- | -----------
[`ThemeEngine`](#landweaverserver.render.theme_engine.ThemeEngine) | Manage categorical theme metadata and per-category rendering controls.
[`ThemeRuntimeSpec`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec) | Resolved rendering settings for a single QML theme category.
[`ThemeTileContext`](#landweaverserver.render.theme_engine.ThemeTileContext) | Per-tile shared theme analysis.

**Functions:**

Name | Description
---- | -----------
[`refine_signal`](#landweaverserver.render.theme_engine.refine_signal) | Refine a two-dimensional category or factor mask with blur and noise.

##### `landweaverserver.render.theme_engine.ThemeEngine`

```python
ThemeEngine(cfg: Any)
```

Manage categorical theme metadata and per-category rendering controls.

Theme IDs and base colors come from the QML palette. The ``theme_factors``
mapping supplies per-category controls for edge refinement and color shifts.
Entries are matched to QML category labels before building runtime specs.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`cfg` | <code>[Any](#typing.Any)</code> | Render configuration supplying theme metadata and category settings. | *required*

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

sources:
    In theme_composite.sources, list the logical name of the categorical
    theme raster used to calculate the composite influence mask (for
    example, [theme]). The operation reads the first listed source;
    supply one raster whose category IDs correspond to the QML palette.
    Per-category masks are refined using theme_factors, combined by
    maximum influence, and gated by the source validity mask. The
    resulting factor contains influence values, not category IDs.

enabled:
    Determines whether a configured category participates in theme
    processing. Defaults to true. When false, the category is omitted
    from active runtime specifications even if its ID is present in the
    QML palette. This is useful for disabling a category's processing
    without deleting its settings. It does not change the category's
    numeric ID or remove the corresponding pixels from source rasters.

blur_px:
    Gaussian blur radius, in pixels, applied to a category's influence
    mask by ``refine_signal`` before noise and contrast adjustments.
    Zero is the default and leaves boundaries unblurred. Small positive
    values soften hard classification edges; larger values produce
    broader transitions and can cause neighboring categories to overlap.
    In theme compositing, overlapping influence masks compete, so this
    controls edge softness rather than directly altering QML colors.

coverage_reduction:
    Baseline fraction of mask coverage removed, from zero to one.
    Zero retains the original coverage. Independent of noise strength.

noise_strength:
    Nonnegative multiplier of signed noise. For normalized noise with
    standard deviation 0.1, one gives a standard deviation of 10
    percentage points at full coverage, before shaping and clipping.
    Zero disables variation without changing baseline reduction.

noise_id:
    Profile used for influence-mask variation. ``none`` disables noise
    variation, but does not disable baseline coverage reduction.
    RGB variation is controlled separately by ``shift_noise_id``.

contrast:
    Sets the gain of the category influence mask around the midpoint
    0.5 during ``refine_signal``. A value of 1 is neutral and the
    default. Values above 1 sharpen the transition between weak and
    strong influence; values between 0 and 1 compress differences
    toward the midpoint. The adjusted mask is clipped to 0–1. Use
    moderate changes because high contrast can harden otherwise softly
    blurred or noise-perturbed boundaries.

strength:
    Multiplies the category influence signal after blur, noise, and
    contrast have been applied in ``refine_signal``. The default is 1,
    which leaves the refined result unchanged. Smaller nonnegative
    values reduce the category's influence; zero removes it from
    competing coverage without changing its source ID. Theme strength
    is constrained to 0–1. Unlike ``contrast``, this is an overall
    amplitude control.

smoothing_radius:
    Configured smoothing value stored in each ``ThemeRuntimeSpec``.
    Zero is the default. The supplied ``theme_engine`` implementation
    records this value but does not directly use it when generating
    lookup tables or refining masks. Do not assume it currently changes
    rendered output without verifying a downstream consumer. It is
    distinct from ``blur_px``, which is directly applied as Gaussian
    smoothing by ``refine_signal``.

shift_noise_id:
    Selects the noise profile used to vary a category's RGB color
    values in the final theme surface. Without a profile, the category
    keeps its QML base color. When set, the engine constructs a
    per-profile color-shift lookup table and samples that noise during
    rendering. The effect also requires ``max_rgb_shift`` above zero
    and a nonzero ``rgb_shift_vector``. This controls color texture,
    independently of the ``noise_id`` used for mask modulation.

max_rgb_shift:
    Scales the per-channel ``rgb_shift_vector`` to determine the
    magnitude of noise-driven color variation. Zero is the default and
    disables RGB shifts. Larger values permit stronger changes in
    rendered color, with the final RGB result clipped to 0–255. The
    effective channel shift is the product of this setting, the
    corresponding vector component, and the noise signal. Start small
    to preserve the category's original QML palette color.

rgb_shift_vector:
    Three numeric components specifying the direction and relative
    strength of noise-driven red, green, and blue channel changes.
    The default ``(0, 0, 0)`` produces no shift. Positive components
    raise a channel where the noise signal is positive; negative
    components lower it. The vector is multiplied by ``max_rgb_shift``
    before being stored in the color lookup table. Use restrained
    values to introduce subtle color variation without changing the
    category's overall identity.

</details>

**Functions:**

Name | Description
---- | -----------
[`build_tile_context`](#landweaverserver.render.theme_engine.ThemeEngine.build_tile_context) | Build tile-local theme state, omitting unconfigured or disabled categories.
[`load_metadata`](#landweaverserver.render.theme_engine.ThemeEngine.load_metadata) | Theme/Category rasters use a QML file to define theme IDs and colors.
[`load_theme_style`](#landweaverserver.render.theme_engine.ThemeEngine.load_theme_style) | Build high-performance LUTs for both Color and Mottle-Shift.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`name_to_id`](#landweaverserver.render.theme_engine.ThemeEngine.name_to_id) | <code>[Dict](#typing.Dict)[[str](#str), [int](#int)]</code> | Return mapping from label -> theme ID.
[`runtime_specs_by_id`](#landweaverserver.render.theme_engine.ThemeEngine.runtime_specs_by_id) | <code>[Dict](#typing.Dict)[[int](#int), [ThemeRuntimeSpec](#landweaverserver.render.theme_engine.ThemeRuntimeSpec)]</code> | Return runtime specs keyed by theme ID.
[`runtime_specs_by_label`](#landweaverserver.render.theme_engine.ThemeEngine.runtime_specs_by_label) | <code>[Dict](#typing.Dict)[[str](#str), [ThemeRuntimeSpec](#landweaverserver.render.theme_engine.ThemeRuntimeSpec)]</code> | Return active/inactive runtime specs keyed by label.

###### `landweaverserver.render.theme_engine.ThemeEngine.name_to_id`

```python
name_to_id: Dict[str, int]
```

Return mapping from label -> theme ID.

###### `landweaverserver.render.theme_engine.ThemeEngine.runtime_specs_by_id`

```python
runtime_specs_by_id: Dict[int, ThemeRuntimeSpec]
```

Return runtime specs keyed by theme ID.

###### `landweaverserver.render.theme_engine.ThemeEngine.runtime_specs_by_label`

```python
runtime_specs_by_label: Dict[str, ThemeRuntimeSpec]
```

Return active/inactive runtime specs keyed by label.

###### `landweaverserver.render.theme_engine.ThemeEngine.build_tile_context`

```python
build_tile_context(theme_ids: np.ndarray, *, window: Any = None) -> ThemeTileContext
```

Build tile-local theme state, omitting unconfigured or disabled categories.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`theme_ids` | <code>[ndarray](#numpy.ndarray)</code> | Category values present in the tile. | *required*
`window` | <code>[Any](#typing.Any)</code> | Optional raster window for pinpointing diagnostics. | <code>None</code>

**Returns:**

Type | Description
---- | -----------
<code>[ThemeTileContext](#landweaverserver.render.theme_engine.ThemeTileContext)</code> | Active category specifications and masks for this tile.

###### `landweaverserver.render.theme_engine.ThemeEngine.load_metadata`

```python
load_metadata(render_cfg: RenderConfig) -> None
```

Theme/Category rasters use a QML file to define theme IDs and colors.
The processing parameters come from theme_factors in the render config.

###### `landweaverserver.render.theme_engine.ThemeEngine.load_theme_style`

```python
load_theme_style() -> None
```

Build high-performance LUTs for both Color and Mottle-Shift.

##### `landweaverserver.render.theme_engine.ThemeRuntimeSpec`

```python
ThemeRuntimeSpec(label: str, theme_id: int, rgb: tuple[int, int, int], strength: float = 1.0, blur_px: float = 0.0, coverage_reduction: float = 0.0, noise_strength: float = 0.0, noise_id: str = 'none', contrast: float = 1.0, smoothing_radius: float = 0.0, shift_noise_id: Optional[str] = None, max_rgb_shift: float = 0.0, rgb_shift_vector: tuple[float, float, float] = (0.0, 0.0, 0.0), enabled: bool = True) -> None
```

Resolved rendering settings for a single QML theme category.

**Attributes:**

Name | Type | Description
---- | ---- | -----------
[`label`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.label) | <code>[str](#str)</code> | QML category label.
[`theme_id`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.theme_id) | <code>[int](#int)</code> | Numeric category identifier.
[`rgb`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.rgb) | <code>[tuple](#tuple)[[int](#int), [int](#int), [int](#int)]</code> | QML base color as red, green, and blue components.
[`strength`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.strength) | <code>[float](#float)</code> | Final mask signal multiplier.
[`blur_px`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.blur_px) | <code>[float](#float)</code> | Gaussian blur radius for the mask.
[`coverage_reduction`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.coverage_reduction) | <code>[float](#float)</code> | Baseline reduction of mask coverage.
[`noise_strength`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.noise_strength) | <code>[float](#float)</code> | Signed noise amplitude multiplier.
[`noise_id`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.noise_id) | <code>[str](#str)</code> | Noise profile for influence-mask shaping.
[`contrast`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.contrast) | <code>[float](#float)</code> | Gain around the mask midpoint.
[`smoothing_radius`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.smoothing_radius) | <code>[float](#float)</code> | Stored smoothing setting; not used directly here.
[`shift_noise_id`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.shift_noise_id) | <code>[Optional](#typing.Optional)[[str](#str)]</code> | Noise profile for RGB color variation.
[`max_rgb_shift`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.max_rgb_shift) | <code>[float](#float)</code> | Magnitude multiplier for RGB shifts.
[`rgb_shift_vector`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.rgb_shift_vector) | <code>[tuple](#tuple)[[float](#float), [float](#float), [float](#float)]</code> | Signed per-channel shift weights.
[`enabled`](#landweaverserver.render.theme_engine.ThemeRuntimeSpec.enabled) | <code>[bool](#bool)</code> | Whether the category participates in processing.

##### `landweaverserver.render.theme_engine.ThemeTileContext`

```python
ThemeTileContext(theme_ids: np.ndarray, present_ids: set[int], active_specs: list[ThemeRuntimeSpec], masks_by_id: Dict[int, np.ndarray]) -> None
```

Per-tile shared theme analysis.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`theme_ids` | <code>[ndarray](#numpy.ndarray)</code> | Raw or smoothed theme ID raster for the tile. | *required*
`present_ids` | <code>[set](#set)[[int](#int)]</code> | Set of theme IDs present in this tile. | *required*
`active_specs` | <code>[list](#list)[[ThemeRuntimeSpec](#landweaverserver.render.theme_engine.ThemeRuntimeSpec)]</code> | Active runtime specs that are both configured and present. | *required*
`masks_by_id` | <code>[Dict](#typing.Dict)[[int](#int), [ndarray](#numpy.ndarray)]</code> | Binary float masks keyed by theme ID. | *required*

##### `landweaverserver.render.theme_engine.refine_signal`

```python
refine_signal(mask: np.ndarray, params: Any, ctx: Any, diag_name: str = None) -> np.ndarray
```

Refine a two-dimensional category or factor mask with blur and noise.

The input is clipped to 0–1, optionally blurred and noise-modulated, then
shaped by contrast and strength. Configuration is read from either a
mapping or a parameter object; missing fields use the defaults below.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`mask` | <code>[ndarray](#numpy.ndarray)</code> | Two-dimensional source influence mask. | *required*
`params` | <code>[Any](#typing.Any)</code> | Mapping or object carrying refinement configuration. | *required*
`ctx` | <code>[Any](#typing.Any)</code> | Rendering context providing noise profiles and window geometry. | *required*
`diag_name` | <code>[str](#str)</code> | Optional name included in shape-validation diagnostics. | <code>None</code>

<details class="configuration" open markdown="1">
<summary>Configuration</summary>

blur_px:
    Gaussian blur radius in pixels. Zero is neutral; positive values
    soften the edges before noise modulation.

coverage_reduction:
    Baseline fraction of coverage removed, from zero to one. Defaults
    to zero. Must be explicit when noise_strength is configured.

noise_strength:
    Nonnegative multiplier of signed noise. Zero disables variation
    without changing baseline coverage. With normalized noise, one
    gives 0.1 standard deviation at full coverage before shaping.

noise_atten_power:
    Attenuates both baseline reduction and noise variation by the
    blurred signal raised to this power. Zero applies equal relative
    modulation throughout the mask; higher values protect faint edges.

noise_id:
    Profile sampled for variation. ``none`` disables variation only.

contrast:
    Gain around the mask midpoint of 0.5. One is neutral; larger
    values sharpen differences and smaller values compress them.

strength:
    Multiplies the result before final clipping to 0–1. One is neutral;
    zero suppresses the signal entirely.

preserve_zero:
    When true, multiplies the refined result by the original mask,
    ensuring pixels with zero source signal remain zero after blurring.
    False is the default and permits softened transitions beyond edges.

</details>

**Returns:**

Type | Description
---- | -----------
<code>[ndarray](#numpy.ndarray)</code> | A two-dimensional float32-compatible influence array clipped to 0–1.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the input mask is not two-dimensional.
<code>[JobError](#landweaverserver.common.errors.JobError)</code> | If a required noise provider is missing or returns an incompatible shape.

#### `landweaverserver.render.utils`

**Classes:**

Name | Description
---- | -----------
[`GenMarkdown`](#landweaverserver.render.utils.GenMarkdown) | 

**Functions:**

Name | Description
---- | -----------
[`clamp`](#landweaverserver.render.utils.clamp) | Clamp values to a range.
[`compile_expression`](#landweaverserver.render.utils.compile_expression) | Audit and compile an expression string.
[`dot_get`](#landweaverserver.render.utils.dot_get) | Retrieves a nested value from a dictionary  using a dot-separated path.
[`lerp`](#landweaverserver.render.utils.lerp) | Linearly interpolate between arrays.
[`optimized_blur`](#landweaverserver.render.utils.optimized_blur) | Gaussian blur with manual support for BORDER_WRAP.
[`print_once`](#landweaverserver.render.utils.print_once) | Prints a message only the first time a specific msg_id is encountered.
[`reset_print_once`](#landweaverserver.render.utils.reset_print_once) | Call this at the start of process_rasters if you want a fresh log per run.
[`smoothstep`](#landweaverserver.render.utils.smoothstep) | Hermite smoothstep.

##### `landweaverserver.render.utils.GenMarkdown`

```python
GenMarkdown()
```

**Functions:**

Name | Description
---- | -----------
[`format_dict`](#landweaverserver.render.utils.GenMarkdown.format_dict) | Converts a dictionary to a compact string for table cells.

###### `landweaverserver.render.utils.GenMarkdown.format_dict`

```python
format_dict(d: dict) -> str
```

Converts a dictionary to a compact string for table cells.

##### `landweaverserver.render.utils.clamp`

```python
clamp(x: np.ndarray, lo: float, hi: float) -> np.ndarray
```

Clamp values to a range.

##### `landweaverserver.render.utils.compile_expression`

```python
compile_expression(expr_str: str) -> Any
```

Audit and compile an expression string.

**Parameters:**

Name | Type | Description | Default
---- | ---- | ----------- | -------
`expr_str` | <code>[str](#str)</code> | User expression in restricted math syntax. | *required*

**Returns:**

Type | Description
---- | -----------
<code>[Any](#typing.Any)</code> | Compiled code object.

**Raises:**

Type | Description
---- | -----------
<code>[ValueError](#ValueError)</code> | If the expression contains disallowed syntax or names.

##### `landweaverserver.render.utils.dot_get`

```python
dot_get(obj: Any, path: str, default: Any = None) -> Any
```

Retrieves a nested value from a dictionary  using a dot-separated path.
Example: dot_get(cfg, "sources.water.max_opacity")

##### `landweaverserver.render.utils.lerp`

```python
lerp(a: np.ndarray, b: np.ndarray, t: np.ndarray) -> np.ndarray
```

Linearly interpolate between arrays.

##### `landweaverserver.render.utils.optimized_blur`

```python
optimized_blur(data: np.ndarray, sigma: float, mode: str = 'wrap')
```

Gaussian blur with manual support for BORDER_WRAP.

##### `landweaverserver.render.utils.print_once`

```python
print_once(msg_id: str, *args, **kwargs)
```

Prints a message only the first time a specific msg_id is encountered.

##### `landweaverserver.render.utils.reset_print_once`

```python
reset_print_once()
```

Call this at the start of process_rasters if you want a fresh log per run.

##### `landweaverserver.render.utils.smoothstep`

```python
smoothstep(e0: float, e1: float, x: np.ndarray) -> np.ndarray
```

Hermite smoothstep.

### `landweaverserver.tests`

**Modules:**

Name | Description
---- | -----------
[`test_density`](#landweaverserver.tests.test_density) | Tests for continuous canopy opacity and noise calibration.
[`test_pixel_trace`](#landweaverserver.tests.test_pixel_trace) | Pixel Trace geometry, capture and real compositing regression tests.

#### `landweaverserver.tests.test_density`

Tests for continuous canopy opacity and noise calibration.

#### `landweaverserver.tests.test_pixel_trace`

Pixel Trace geometry, capture and real compositing regression tests.

**Classes:**

Name | Description
---- | -----------
[`PixelTraceTests`](#landweaverserver.tests.test_pixel_trace.PixelTraceTests) | 

##### `landweaverserver.tests.test_pixel_trace.PixelTraceTests`

Bases: <code>[TestCase](#unittest.TestCase)</code>

**Functions:**

Name | Description
---- | -----------
[`test_global_pixel_resolution`](#landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_global_pixel_resolution) | Resolve against the anchor, not the cropped preview origin.
[`test_half_open_ownership`](#landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_half_open_ownership) | Boundary pixels belong to one tile, including partial edge tiles.
[`test_neighborhood_clipping_and_nonfinite`](#landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_neighborhood_clipping_and_nonfinite) | Preserve positions, float values, and bounds without reading halo.
[`test_real_pipeline_and_final_conversion`](#landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_real_pipeline_and_final_conversion) | Tracing preserves output and records only executed RGB operations.

###### `landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_global_pixel_resolution`

```python
test_global_pixel_resolution()
```

Resolve against the anchor, not the cropped preview origin.

###### `landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_half_open_ownership`

```python
test_half_open_ownership()
```

Boundary pixels belong to one tile, including partial edge tiles.

###### `landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_neighborhood_clipping_and_nonfinite`

```python
test_neighborhood_clipping_and_nonfinite()
```

Preserve positions, float values, and bounds without reading halo.

###### `landweaverserver.tests.test_pixel_trace.PixelTraceTests.test_real_pipeline_and_final_conversion`

```python
test_real_pipeline_and_final_conversion()
```

Tracing preserves output and records only executed RGB operations.

