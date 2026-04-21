import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .models import Stats, SwitchCreate, SwitchPublic
from .mqtt_client import bridge
from .storage import storage

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


@asynccontextmanager
async def lifespan(_: FastAPI):
    await bridge.start()
    yield
    await bridge.stop()


app = FastAPI(title="Light Switch Controller", lifespan=lifespan)


@app.post("/switches", response_model=SwitchPublic, status_code=201)
async def register_switch(payload: SwitchCreate) -> SwitchPublic:
    try:
        ack = await bridge.register(payload.name)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="simulator did not acknowledge")

    device_uuid = ack.get("uuid")
    if not device_uuid:
        raise HTTPException(status_code=502, detail="invalid ack payload")

    sw = storage.add(device_uuid, payload.name)
    return SwitchPublic(uuid=sw.uuid, name=sw.name, state=sw.state)


@app.get("/switches", response_model=list[SwitchPublic])
def list_switches() -> list[SwitchPublic]:
    return [SwitchPublic(uuid=s.uuid, name=s.name, state=s.state) for s in storage.list()]


@app.get("/switches/{uuid}", response_model=SwitchPublic)
def get_switch(uuid: str) -> SwitchPublic:
    sw = storage.get(uuid)
    if sw is None:
        raise HTTPException(status_code=404, detail="switch not found")
    return SwitchPublic(uuid=sw.uuid, name=sw.name, state=sw.state)


@app.post("/switches/{uuid}/on", response_model=SwitchPublic)
async def turn_on(uuid: str) -> SwitchPublic:
    return await _send(uuid, "on")


@app.post("/switches/{uuid}/off", response_model=SwitchPublic)
async def turn_off(uuid: str) -> SwitchPublic:
    return await _send(uuid, "off")


async def _send(uuid: str, state: str) -> SwitchPublic:
    sw = storage.get(uuid)
    if sw is None:
        raise HTTPException(status_code=404, detail="switch not found")
    await bridge.send_cmd(uuid, state)
    return SwitchPublic(uuid=sw.uuid, name=sw.name, state=sw.state)


@app.get("/switches/{uuid}/stats", response_model=Stats)
def get_stats(uuid: str) -> Stats:
    result = storage.stats(uuid)
    if result is None:
        raise HTTPException(status_code=404, detail="switch not found")
    sw, total = result
    return Stats(
        uuid=sw.uuid,
        name=sw.name,
        state=sw.state,
        total_on_seconds=round(total, 3),
        session_count=len(sw.sessions),
        sessions=sw.sessions,
    )
