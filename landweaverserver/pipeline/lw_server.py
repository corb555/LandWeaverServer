"""Provide the command-line entry point for LandWeaverServer.

Parse server startup arguments, construct ``RenderSystem`` and
``PipelineService``, and delegate execution to ``PipelineService.start()``.
Worker process creation belongs to ``PipelineRuntime.start()``, not this
entry point. Individual render jobs are managed by ``PipelineOrchestrator``.
"""

import argparse

from landweaverserver.pipeline.pipeline_service import PipelineService
from landweaverserver.render.render_config import RenderConfig
from landweaverserver.render.render_system import RenderSystem


def _validate_file_existence(cfg: RenderConfig):
    """Check the existence of configured files and the output parent directory.

    This helper is not called by the current ``main()`` startup path.

    Args:
        cfg: Render configuration containing resolved supporting-file paths.

    Raises:
        ValueError: If the configuration is None.
        FileNotFoundError: If a required file or the output directory is missing.
    """
    if cfg is None:
        raise ValueError("_validate_file_existence: cfg is None")

    for key, path in cfg.files.items():
        if key == "output":
            if not path.parent.exists():
                raise FileNotFoundError(f"Output directory missing: {path.parent}")
            continue

        if not path.exists():
            raise FileNotFoundError(f"Required input file missing: [{key}] -> {path}")


def main():
    """Parse server arguments and run the pipeline service.

    The required ``--config`` argument supplies the system configuration path.
    ``--profile`` profiles tile computation in one renderer until shutdown.
    ``--describe`` is accepted by the parser but is not currently used by
    this function. Construct the render system and pipeline service, then
    invoke the service's startup method. Exceptions raised during service
    execution are printed with their tracebacks.
    """
    parser = argparse.ArgumentParser(description="Land Weaver Server")
    parser.add_argument("--config", required=True, help="Path to LandWeaver System config file")
    parser.add_argument("--describe", action="store_true", help="Generate pipeline description")

    parser.add_argument("--profile", action="store_true",
                        help="Profile one renderer and save cumulative cProfile statistics on shutdown")

    print("Land Weaver Server")
    args = parser.parse_args()
    print(f"System Config File: {args.config}")

    # 2. Initialize Engine
    render_system = RenderSystem()
    pipeline = PipelineService(args.config, render_system, profile=args.profile)

    # 4. Execute renders
    try:
        pipeline.start()
        print("\n🛑 Shutdown complete.")
    except Exception as e:
        print(f"\n❌ pipeline error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()
