from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class Game:
    name: str
    participant: tuple[str, ...] = ()
    operator: tuple[str, ...] = ()
    version: int = 1
    evidence: tuple[str, ...] = ()
    kivly: bool = False
    configure: Callable[[dict | None, dict | None, object], dict] | None = None
    assign: Callable[[dict], dict] | None = None
    validate: Callable[[dict], dict] | None = None
    score: Callable[[dict, dict, object, object], dict] | None = None
    moderate: Callable[[dict, str, dict], dict] | None = None
    projection: Callable[[dict, object, Callable | None], dict] | None = None

    def capabilities(self):
        return {"configVersion": self.version, "actions": list(self.participant),
                "attempts": bool(self.evidence), "ranking": self.score is not None}
