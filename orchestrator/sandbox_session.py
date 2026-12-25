"""Prepare a private scoped workspace and reviewable manifest; never execute it."""
from __future__ import annotations

from dataclasses import dataclass

from .sandbox import SandboxPlan
from .sandbox_manifest import SandboxManifest, build_sandbox_manifest
from .sandbox_staging import StagedWorkspace, stage_allowed_files
from .task_contract import TaskSpec


@dataclass
class PreparedSandboxSession:
    staged_workspace: StagedWorkspace
    manifest: SandboxManifest
    spec: TaskSpec

    @property
    def workspace_root(self) -> str:
        return self.staged_workspace.root

    def to_dict(self) -> dict[str, object]:
        result = self.manifest.to_dict()
        result["staging_root"] = self.workspace_root
        return result

    def cleanup(self) -> None:
        self.staged_workspace.cleanup()

    def __enter__(self) -> "PreparedSandboxSession":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.cleanup()


def prepare_sandbox_session(
    spec: TaskSpec,
    plan: SandboxPlan,
    source_root: str,
    image_digest: str,
    *,
    cpu_count: int = 1,
    pids_limit: int = 64,
    execution_id: str | None = None,
) -> PreparedSandboxSession:
    """Stage only scoped files, then create the exact content-bound approval manifest."""
    staged = stage_allowed_files(spec, plan, source_root)
    try:
        manifest = build_sandbox_manifest(
            spec, plan, staged.root, image_digest,
            cpu_count=cpu_count, pids_limit=pids_limit, execution_id=execution_id,
        )
        return PreparedSandboxSession(staged_workspace=staged, manifest=manifest, spec=spec)
    except Exception:
        staged.cleanup()
        raise
