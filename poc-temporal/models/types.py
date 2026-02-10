from dataclasses import dataclass, field
from typing import Optional

# --- Constants ---

MAX_QUEUE_DEPTH = 2
PERSONA_NAMES = ["Alice", "Bob", "Carol"]
TASK_QUEUE = "poc-temporal"
PERSONA_MANAGER_ID = "persona-manager"


# --- Persona state ---

@dataclass
class PersonaState:
    persona: str
    queue_depth: int = 0
    total_processed: int = 0


@dataclass
class TryAcquireRequest:
    persona: str


@dataclass
class TryAcquireResponse:
    acquired: bool
    persona: str
    queue_depth: int


@dataclass
class TaskDoneRequest:
    persona: str


@dataclass
class AllPersonaStatus:
    personas: list[PersonaState] = field(default_factory=list)


# --- Pipeline ---

@dataclass
class PipelineInput:
    task: str
    persona: str


@dataclass
class PipelineResult:
    status: str  # "success" or "failed"
    result: Optional[dict] = None
    error: Optional[str] = None
    failed_step: Optional[str] = None
    completed_steps: list[str] = field(default_factory=list)


# --- Dispatcher ---

@dataclass
class DispatcherInput:
    task: str
