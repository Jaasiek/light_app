import asyncio
import json
import logging
import uuid as uuidlib
from dataclasses import dataclass, field

import aiomqtt

import os

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

TOPIC_REGISTER_REQUEST = "lights/register/request"
TOPIC_REGISTER_ACK = "lights/register/ack"
TOPIC_CMD = "lights/{uuid}/cmd"
TOPIC_STATE = "lights/{uuid}/state"

REGISTER_TIMEOUT = 5.0


logging.basicConfig(
    level=logging.INFO, format="%(asctime)s simulator %(levelname)s %(message)s"
)
log = logging.getLogger("simulator")


@dataclass
class SimSwitch:
    uuid: str
    name: str
    state: str = "off"


@dataclass
class Simulator:
    switches: dict[str, SimSwitch] = field(default_factory=dict)

    def register(self, name: str) -> SimSwitch:
        device_uuid = str(uuidlib.uuid4())
        sw = SimSwitch(uuid=device_uuid, name=name)
        self.switches[device_uuid] = sw
        log.info("REGISTER new switch name=%s uuid=%s", name, device_uuid)
        return sw

    def apply_cmd(self, device_uuid: str, state: str) -> SimSwitch | None:
        sw = self.switches.get(device_uuid)
        if sw is None:
            log.warning("CMD for unknown uuid=%s", device_uuid)
            return None
        prev = sw.state
        sw.state = state
        log.info(
            "STATE CHANGE uuid=%s name=%s %s -> %s", device_uuid, sw.name, prev, state
        )
        return sw


async def run() -> None:
    sim = Simulator()
    while True:
        try:
            async with aiomqtt.Client(MQTT_HOST, MQTT_PORT) as client:
                await client.subscribe(TOPIC_REGISTER_REQUEST)
                await client.subscribe("lights/+/cmd")
                log.info("connected %s:%s", MQTT_HOST, MQTT_PORT)
                async for msg in client.messages:
                    await _handle(client, sim, msg)
        except aiomqtt.MqttError as exc:
            log.warning("disconnected: %s; retry 3s", exc)
            await asyncio.sleep(3)


async def _handle(client: aiomqtt.Client, sim: Simulator, msg: aiomqtt.Message) -> None:
    topic = str(msg.topic)
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        log.error("bad payload on %s", topic)
        return

    if topic == TOPIC_REGISTER_REQUEST:
        name = payload.get("name")
        request_id = payload.get("request_id")
        if not name or not request_id:
            log.error("invalid register payload: %s", payload)
            return
        sw = sim.register(name)
        ack = {"request_id": request_id, "uuid": sw.uuid, "name": sw.name}
        await client.publish(TOPIC_REGISTER_ACK, json.dumps(ack).encode("utf-8"))
        return

    parts = topic.split("/")
    if len(parts) == 3 and parts[0] == "lights" and parts[2] == "cmd":
        device_uuid = parts[1]
        new_state = payload.get("state")
        if new_state not in ("on", "off"):
            log.error("invalid cmd state: %s", payload)
            return
        sw = sim.apply_cmd(device_uuid, new_state)
        if sw is not None:
            await client.publish(
                f"lights/{device_uuid}/state",
                json.dumps({"state": sw.state}).encode("utf-8"),
            )


if __name__ == "__main__":
    asyncio.run(run())
