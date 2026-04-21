from datetime import datetime
from pydantic import BaseModel, Field


class SwitchCreate(BaseModel):
    name: str = Field(min_length=1, max_length=64)


class Session(BaseModel):
    start: datetime
    end: datetime | None = None


class Switch(BaseModel):
    uuid: str
    name: str
    state: str = "off"
    total_on_seconds: float = 0.0
    current_session_start: datetime | None = None
    sessions: list[Session] = Field(default_factory=list)


class SwitchPublic(BaseModel):
    uuid: str
    name: str
    state: str


class Stats(BaseModel):
    uuid: str
    name: str
    state: str
    total_on_seconds: float
    session_count: int
    sessions: list[Session]
