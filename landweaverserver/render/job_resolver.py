from pathlib import Path
import re
from typing import Callable, Optional

from landweaverserver.common.yml_reader import ConfigError
from landweaverserver.pipeline.io_manager import IOManager
from landweaverserver.pipeline.job_control import JobManifest, ManifestStatus
from landweaverserver.render.render_config import RenderConfig
from landweaverserver.render.input_manifest import InputManifest
from landweaverserver.render.resource_resolver import derive_resources
from rasterio.windows import Window
from landweaverserver.render.preview_extent import calculate_preview_window
from landweaverserver.render.pixel_trace import resolve_trace_pixel, TRACE_FILENAME

class JobResolver:
    def __init__(self, config_loader: Callable[[Path], RenderConfig], render_system):
        self.config_loader = config_loader
        self.job_id = 0
        self.render_system = render_system

        """
        Parse the client json job request and create a job manifest
        """

    def init_job_manifest(self, json_request: dict) -> JobManifest:
        """Create a job manifest with request and server identities.

        Args:
            json_request: Validated request envelope dequeued by the orchestrator.

        Returns:
            Newly initialized manifest; no render resources are resolved.
        """
        request_id = json_request["request_id"]
        if not isinstance(request_id, str) or not re.fullmatch(r"\d{1,11}", request_id):
            raise ValueError("Render request requires a valid 'request_id'.")
        job_id = str(self.job_id)
        self.job_id += 1
        return JobManifest(job_id=job_id, request_id=request_id)

    def create_job_manifest(self, json_request: dict) -> JobManifest:
        """Existing orchestrator entry point until Step 3 integrates two-phase setup."""
        manifest = self.init_job_manifest(json_request)
        self.resolve_job_manifest(manifest, json_request)
        return manifest

    def resolve_job_manifest(self, manifest: JobManifest, json_request: dict) -> None:
        """Resolve a manifest in place; mark it READY only after full success.

        Args:
            manifest: FAILED manifest from ``init_job_manifest``.
            json_request: Original validated request envelope.

        Raises:
            ValueError: If the supplied manifest does not match the request.
            Exception: Existing configuration and resource exceptions are preserved.
        """
        if manifest.request_id != json_request.get("request_id"):
            raise ValueError("Manifest/request RequestID mismatch.")
        job_id = manifest.job_id

        # 1. Extract request parameters and establish job paths.
        params = json_request.get("params", {})

        # Client config_dir is a consistency assertion only. it is not used to
        # locate files on the server; the server's own working directory wins.
        server_config_dir = Path("config").resolve()
        client_config_dir = params.get("config_dir")
        if not isinstance(client_config_dir, str) or not client_config_dir.strip():
            raise ValueError("Render request requires an absolute 'config_dir'.")
        client_dir = Path(client_config_dir).expanduser()
        if not client_dir.is_absolute():
            raise ValueError(f"Render request 'config_dir' must be absolute: {client_config_dir!r}.")
        client_dir = client_dir.resolve(strict=False)
        if client_dir != server_config_dir:
            raise ValueError(
                "Client/server render configuration directory mismatch. "
                f"Client: {client_dir}; server: {server_config_dir}. "
                "Use the same project configuration directory for the GUI and daemon."
            )

        config_name = params.get("config_file")
        if not isinstance(config_name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", config_name) \
                or config_name in (".", ".."):
            raise ValueError("Render 'config_file' must be a filename only.")
        config_path = server_config_dir / config_name
        if not config_path.is_file():
            raise FileNotFoundError(f"Config file not found at: {config_path}")

        region = params.get("region")
        if not isinstance(region, str) or not re.fullmatch(r"[A-Za-z0-9_]+", region):
            raise ValueError(f"Invalid render region: {region!r}.")
        build_dir = Path("build", region).resolve()
        output_suffix = params.get("output_suffix", "relief")
        output_filename = f"{region}{output_suffix}.tif"
        final_out_path = build_dir / output_filename

        print("=" * 60)
        print(f"\n\n[PIPELINE] NEW JOB REQUEST - resolve_job_manifest for Job '{job_id}'")
        print(f"   - Config: {config_path}")

        # Setup render parameters before resolving resources so full renders can
        # be checked for reuse without depending on the pipeline dependency tree.
        render_fraction = float(params.get("render_fraction", 1.0))
        row_focal = float(params.get("preview_center_vertical", 0.0))
        col_focal = float(params.get("preview_center_horizontal", 0.0))

        # 2. Load the validated render configuration.
        #
        # ConfigError subclasses already carry structured diagnostics such as
        # the config path, line/column, validation messages, suggestions, and
        # technical details. Preserve them unchanged so the orchestrator can
        # format, log, and return that information to the client.
        #
        # Programming errors must also propagate unchanged rather than being
        # disguised as bad configuration.
        render_cfg = self.config_loader(config_path)

        # 3. The configuration selects the resolution mode; the request merely
        # identifies the manifest file when that mode is declared.
        manifest_name = params.get("manifest_file")
        build_manifest = None
        manifest_path: Path | None = None
        if render_cfg.uses_manifest:
            if not isinstance(manifest_name, str) or not re.fullmatch(
                    r"[A-Za-z0-9_.-]+", manifest_name) or manifest_name in (".", ".."):
                raise ValueError(
                    "render.yml declares 'manifest:'; the request must supply "
                    "a filename-only 'manifest_file'."
                )
            manifest_path = build_dir / manifest_name
            build_manifest = InputManifest.load(
                manifest_path, expected_profile=region, step=render_cfg.manifest_step,
            )
            build_manifest.verify_config_inputs(
                config_path=config_path,
                files=dict(render_cfg.iterate_files(used_by="manifest input validation")),
            )
            # Validate all explicitly declared manifest sources before reuse or raster IO.
            for _ in render_cfg.iterate_sources(
                    build_dir=build_dir, region=region,
                    used_by="manifest input validation", require_exists=True,
                    build_manifest=build_manifest):
                pass
        elif manifest_name is not None:
            raise ValueError(
                "The request supplies 'manifest_file', but render.yml declares "
                "standalone 'sources:' mode. Remove the manifest_file parameter."
            )

        # 4. Resolve only the resources needed by the active pipeline, once.
        # This is  path resolution, not raster opening.
        resources = derive_resources(
            render_cfg=render_cfg, build_dir=build_dir, region=region,
            build_manifest=build_manifest,
        )

        # 5. Use timestamp-based full-render reuse decision.
        # In manifest mode, both freshness and rendering resolve semantic source paths
        # through the same validated manifest. Never consult legacy suffixes.
        trace_target = params.get("pixel_trace")
        reuse_output = trace_target is None and self.can_reuse_output(
            render_cfg=render_cfg, config_path=config_path, build_dir=build_dir,
            region=region, final_out_path=final_out_path,
            render_fraction=render_fraction, build_manifest=build_manifest,
            manifest_path=manifest_path,
        )

        # Only create the output directory after request/config validation.
        build_dir.mkdir(parents=True, exist_ok=True)
        temp_out_path = self.build_temp_output_path(final_out_path, job_id)

        # Setup preview state
        envelope: Optional[Window] = None
        write_offset = (0, 0)
        source_metadata = {}
        trace_pixel = None
        pixel_trace_path = None

        # 5. Hashing
        geography_hash, final_hashes = self.render_system.resolve_job_hashes(render_cfg, resources)

        # Bind the identity to the resources
        resources = resources.with_hashes(geography_hash=geography_hash, hashes=final_hashes)

        # 6. Path Validation and Profile Building
        try:
            with IOManager(render_cfg, resources.sources, resources.anchor_key) as io:
                profile = self.build_output_profile(io, render_cfg)

                for source_key in resources.sources:
                    try:
                        source = io.sources[source_key]
                        source_metadata[source_key] = {
                            "width": source.width, "height": source.height,
                        }
                    except OSError as exc:
                        raise IOError(f"IO error opening source '{source_key}': {exc}") from exc

                if 0.0 < render_fraction < 1.0:
                    envelope = calculate_preview_window(io.anchor_src,
                                                             render_fraction=render_fraction,
                                                             rel_x=col_focal, rel_y=row_focal)
                    if envelope is not None:
                        profile.update({
                            "width": int(envelope.width), "height": int(envelope.height),
                            "transform": io.anchor_src.window_transform(envelope),
                        })
                        write_offset = (int(envelope.row_off), int(envelope.col_off))

                if trace_target is not None:
                    trace_pixel = resolve_trace_pixel(trace_target, io.anchor_src, envelope)
                    pixel_trace_path = final_out_path.parent / TRACE_FILENAME
                    pixel_trace_path.unlink(missing_ok=True)

        except ConfigError:
            # Preserve structured configuration diagnostics unchanged.
            raise
        except OSError as exc:
            # Resource/file failures are job-scoped, but do not hide
            # programming errors such as KeyError, AttributeError, or TypeError.
            raise IOError(f"Resource validation failed: {exc}") from exc

        manifest.render_cfg = render_cfg
        manifest.resources = resources
        manifest.reuse_output = reuse_output
        manifest.final_out_path = final_out_path
        manifest.temp_out_path = temp_out_path
        manifest.profile = profile
        manifest.region_id = geography_hash
        manifest.envelope = envelope
        manifest.write_offset = write_offset
        manifest.render_params = (render_fraction, row_focal, col_focal)
        manifest.source_metadata = source_metadata
        manifest.trace_pixel = trace_pixel
        manifest.pixel_trace_path = pixel_trace_path
        manifest.manifest_status = ManifestStatus.READY

    @staticmethod
    def can_reuse_output(
            *, render_cfg: RenderConfig, config_path: Path, build_dir: Path, region: str,
            final_out_path: Path, render_fraction: float,
            build_manifest: InputManifest | None = None,
            manifest_path: Path | None = None, ) -> bool:
        """Return whether an existing full-render output is current.

        Compare the output modification time against the render configuration,
        the build manifest (in manifest mode), declared files, and resolved
        raster sources. Preview renders are never reused.

        Args:
            render_cfg: Validated render configuration.
            config_path: Path to the render configuration YAML.
            build_dir: Directory containing the region's build outputs.
            region: Region name used to resolve raster source paths.
            final_out_path: Final rendered output path.
            render_fraction: Requested fraction of the full image.
            build_manifest: Loaded manifest for manifest-based source resolution.
            manifest_path: Path to the loaded manifest; required when
                ``build_manifest`` is provided.

        Returns:
            ``True`` if every declared input is no newer than the output;
            otherwise ``False``. Unreadable inputs invalidate reuse.
        """
        def stale(reason: str, path: Path | None = None) -> bool:
            """Explain why the existing output cannot be reused."""
            detail = f" input='{path}'" if path is not None else ""
            print(f"[RENDER REUSE] Rebuild required: {reason}{detail} "
                  f"output='{final_out_path}'")
            return False

        if render_fraction != 1.0:
            return stale("preview render requested")
        if not final_out_path.is_file():
            return stale("output does not exist")
        if build_manifest is not None and manifest_path is None:
            return stale("loaded build manifest has no path for freshness checking")

        try:
            output_mtime = final_out_path.stat().st_mtime

            if config_path.stat().st_mtime > output_mtime:
                return stale("render configuration is newer than output", config_path)

            if manifest_path is not None and manifest_path.stat().st_mtime > output_mtime:
                return stale("build manifest is newer than output", manifest_path)

            for _file_key, file_path in render_cfg.iterate_files(
                    used_by="output freshness check", ):
                if file_path.stat().st_mtime > output_mtime:
                    return stale("declared file is newer than output", file_path)

            for _source_key, source_path in render_cfg.iterate_sources(
                    build_dir=build_dir, region=region,
                    used_by="output freshness check",
                    build_manifest=build_manifest, ):
                if source_path.stat().st_mtime > output_mtime:
                    return stale("raster source is newer than output", source_path)

        except OSError as exc:
            # Never reuse output when a freshness dependency cannot be inspected.
            return stale(f"cannot inspect freshness input ({exc})")

        return True

    @staticmethod
    def build_temp_output_path(final_path: Path, job_id: str) -> Path:
        """
        Build a temporary output path in the same directory as the final output.

        Args:
            final_path: Final published output path.
            job_id: Active job identifier.

        Returns:
            Temporary render output path.
        """
        return final_path.with_name(f"{final_path.stem}.{job_id}.tmp")

    @staticmethod
    def build_output_profile(io: "IOManager", render_cfg: RenderConfig) -> dict:
        """
        Assemble the GeoTIFF profile from anchor geometry and explicit encoding.

        Args:
            io: Open IO manager for the anchor dataset.
            render_cfg: Validated render configuration containing output settings.

        Returns:
            Raster output profile dictionary.
        """
        anchor = io.anchor_src
        output = render_cfg.output
        profile = {
            "driver": "GTiff", "height": anchor.height, "width": anchor.width, "count": 3,
            "dtype": "uint8", "crs": anchor.crs, "transform": anchor.transform, "tiled": True,
            "blockxsize": 256, "blockysize": 256,
            "compress": output["compress"], "bigtiff": output["bigtiff"],
            "nodata": None,
        }
        # GDAL prediction applies only to compressed TIFFs.
        if output["compress"] != "none":
            profile["predictor"] = output["predictor"]
        return profile
