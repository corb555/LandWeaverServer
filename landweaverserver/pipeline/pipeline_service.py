"""Assemble and run the server-side pipeline services.

The command-line entry point in lw_server constructs PipelineService with a
system configuration path and RenderSystem. This module loads SystemConfig,
constructs PipelineRuntime and IOSystem, connects ClientProxy to the runtime
queues and supplies those components to PipelineOrchestrator.

PipelineRuntime owns process creation and shared memory. PipelineOrchestrator
owns job scheduling and shutdown policy; ClientProxy owns socket transport.
This service connects their lifecycles rather than executing raster tiles.
"""

from pathlib import Path

from landweaverserver.contract.protocol import (SERVER_SOCKET_FILE, ClientMsgType,
                                                REPORT_REQUEST_SCHEMA)
from landweaverserver.pipeline.client_proxy import ClientProxy
from landweaverserver.pipeline.io_manager import IOSystem
from landweaverserver.pipeline.pipeline_orchestrator import PipelineOrchestrator
from landweaverserver.pipeline.pipeline_runtime import PipelineRuntime
from landweaverserver.pipeline.system_config import SystemConfig
from landweaverserver.render.render_system import RenderSystem


def dbg(msg, id):
    pass


MINUTES = 60


# pipeline_service.py
class PipelineService:
    """Connect runtime, client transport and job orchestration.

    Construction loads the system configuration, creates the runtime and wires
    its status and response queues to the client proxy. The orchestrator receives
    the runtime, I/O service and supplied render system. Processes are started
    later by start(), not by the constructor.

    Args:
        system_yml_path: Path to the server system configuration.
        render_system: Render configuration and engine preparation service.
        profile: Enable cumulative tile profiling in one renderer process.
    """
    def __init__(self, system_yml_path: Path, render_system: RenderSystem, *,
                 profile: bool = False):
        engine_cfg = SystemConfig.load_engine_specs(system_yml_path)
        self.runtime = PipelineRuntime(engine_cfg, source_specs=engine_cfg.source_specs,
                                       profile=profile)
        io_system = IOSystem()
        self.client_proxy = ClientProxy(SERVER_SOCKET_FILE, status_q=self.runtime.status_q,
                                        response_q=self.runtime.response_q,
                                        request_schema={
                                            ClientMsgType.RENDER_REQUEST: render_system.get_render_request_schema(),
                                            ClientMsgType.REPORT_REQUEST: REPORT_REQUEST_SCHEMA,
                                        })
        self.orchestrator = PipelineOrchestrator(pipeline_runtime=self.runtime, io_system=io_system,
                                                 render_system=render_system,
                                                 idle_timeout=120 * MINUTES)
        self.render_system = render_system

    def start(self) -> None:
        """Start persistent workers and run the server event loop.

        Start the runtime first, then the client proxy, then enter the orchestrator
        loop. Stop the client proxy when that loop returns. Worker shutdown and
        shared-memory reclamation belong to the runtime/orchestrator lifecycle.
        This method does not itself render tiles or create per-job processes.
        """
        self.runtime.start()
        self.client_proxy.start()
        self.orchestrator.loop()  # Loop does not return unless error

        # LOOP terminated. Clean up and exit
        self.client_proxy.stop()
