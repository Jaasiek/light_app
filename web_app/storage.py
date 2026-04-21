import json
import threading
from datetime import datetime, timezone
from pathlib import Path

from .models import Session, Switch

DATA_FILE = Path(__file__).resolve().parent.parent / "data" / "switches.json"


class Storage:
    def __init__(self) -> None:
        self._switches: dict[str, Switch] = {}
        self._lock = threading.Lock()
        self._load()

    def _load(self) -> None:
        if not DATA_FILE.exists():
            return
        raw = json.loads(DATA_FILE.read_text(encoding="utf-8"))
        for item in raw:
            sw = Switch.model_validate(item)
            self._switches[sw.uuid] = sw

    def _persist(self) -> None:
        DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
        payload = [sw.model_dump(mode="json") for sw in self._switches.values()]
        DATA_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def add(self, uuid: str, name: str) -> Switch:
        with self._lock:
            sw = Switch(uuid=uuid, name=name)
            self._switches[uuid] = sw
            self._persist()
            return sw

    def get(self, uuid: str) -> Switch | None:
        return self._switches.get(uuid)

    def list(self) -> list[Switch]:
        return list(self._switches.values())

    def apply_state(self, uuid: str, new_state: str) -> Switch | None:
        with self._lock:
            sw = self._switches.get(uuid)
            if sw is None:
                return None
            now = datetime.now(timezone.utc)
            if new_state == "on" and sw.state != "on":
                sw.state = "on"
                sw.current_session_start = now
            elif new_state == "off" and sw.state == "on":
                start = sw.current_session_start or now
                duration = (now - start).total_seconds()
                sw.total_on_seconds += max(duration, 0.0)
                sw.sessions.append(Session(start=start, end=now))
                sw.current_session_start = None
                sw.state = "off"
            else:
                sw.state = new_state
            self._persist()
            return sw

    def stats(self, uuid: str) -> tuple[Switch, float] | None:
        sw = self._switches.get(uuid)
        if sw is None:
            return None
        total = sw.total_on_seconds
        if sw.state == "on" and sw.current_session_start is not None:
            total += (datetime.now(timezone.utc) - sw.current_session_start).total_seconds()
        return sw, total


storage = Storage()
