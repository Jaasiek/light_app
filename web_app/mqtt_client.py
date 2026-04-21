import asyncio
import json
import logging
import uuid as uuidlib

import aiomqtt

import os

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

TOPIC_REGISTER_REQUEST = "lights/register/request"
TOPIC_REGISTER_ACK = "lights/register/ack"
TOPIC_CMD = "lights/{uuid}/cmd"
TOPIC_STATE = "lights/{uuid}/state"

REGISTER_TIMEOUT = 5.0


from .storage import storage

log = logging.getLogger("web.mqtt")


class MqttBridge:
    def __init__(self) -> None:
        self._client: aiomqtt.Client | None = None
        self._pending: dict[str, asyncio.Future] = {}
        self._task: asyncio.Task | None = None
        self._ready = asyncio.Event()

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        while True:
            try:
                async with aiomqtt.Client(MQTT_HOST, MQTT_PORT) as client:
                    self._client = client
                    await client.subscribe(TOPIC_REGISTER_ACK)
                    await client.subscribe("lights/+/state")
                    self._ready.set()
                    log.info("MQTT connected to %s:%s", MQTT_HOST, MQTT_PORT)
                    async for msg in client.messages:
                        await self._dispatch(msg)
            except aiomqtt.MqttError as exc:
                self._ready.clear()
                self._client = None
                log.warning("MQTT disconnected: %s; retry in 3s", exc)
                await asyncio.sleep(3)

    async def _dispatch(self, msg: aiomqtt.Message) -> None:
        topic = str(msg.topic)
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            log.error("Invalid payload on %s", topic)
            return

        if topic == TOPIC_REGISTER_ACK:
            req_id = payload.get("request_id")
            fut = self._pending.pop(req_id, None)
            if fut is not None and not fut.done():
                fut.set_result(payload)
            return

        parts = topic.split("/")
        if len(parts) == 3 and parts[0] == "lights" and parts[2] == "state":
            device_uuid = parts[1]
            new_state = payload.get("state")
            if new_state in ("on", "off"):
                storage.apply_state(device_uuid, new_state)
                log.info("state update %s -> %s", device_uuid, new_state)

    async def _publish(self, topic: str, payload: dict) -> None:
        await self._ready.wait()
        assert self._client is not None
        await self._client.publish(topic, json.dumps(payload).encode("utf-8"))

    async def register(self, name: str) -> dict:
        request_id = str(uuidlib.uuid4())
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = fut
        try:
            await self._publish(
                TOPIC_REGISTER_REQUEST,
                {"request_id": request_id, "name": name},
            )
            return await asyncio.wait_for(fut, timeout=REGISTER_TIMEOUT)
        except asyncio.TimeoutError:
            self._pending.pop(request_id, None)
            raise

    async def send_cmd(self, device_uuid: str, state: str) -> None:
        await self._publish(TOPIC_CMD.format(uuid=device_uuid), {"state": state})


bridge = MqttBridge()
