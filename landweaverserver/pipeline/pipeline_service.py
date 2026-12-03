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
    def __init__(self, system_yml_path: Path, render_system: RenderSystem):
        engine_cfg = SystemConfig.load_engine_specs(system_yml_path)
        self.runtime = PipelineRuntime(engine_cfg, source_specs=engine_cfg.source_specs)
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
        self.runtime.start()
        self.client_proxy.start()
        self.orchestrator.loop()  # Loop does not return unless error

        # LOOP terminated. Clean up and exit
        self.client_proxy.stop()
