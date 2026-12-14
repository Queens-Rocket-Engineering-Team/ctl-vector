#!/usr/bin/env python3
"""Mock ESP32 sensor device for testing the binary protocol v2.

This simulates a sensor monitor device that:
- Responds to SSDP discovery broadcasts
- Connects to the server via TCP
- Sends configuration using binary protocol v2
- Streams batched sensor data
- Responds to control commands

Usage:
    python3 mock_device.py                    # Auto-discover server
    python3 mock_device.py --server 127.0.0.1 # Connect to specific server

Library usage (for tests):
    async with MockSensorDevice(server_ip="127.0.0.1", server_port=p, server_udp_port=u) as dev:
        await asyncio.wait_for(dev.timesync_received.wait(), timeout=2.0)
        ...
"""

import argparse
import asyncio
import contextlib
import logging
import math
import socket
import struct
import time
from typing import Any

import orjson

from vector.qlcp.config_models import SensorConfig
from vector.qlcp.config_parser import cast_control_state, cast_control_type, parse_config
from vector.qlcp.decoding import TimesyncResponsePacket, decode_packet_client
from vector.qlcp.enums import (
    ControlConfirmStatus,
    ControlState,
    ErrorCode,
    PacketType,
)
from vector.qlcp.native import HEADER_SIZE, MAGIC_NUM_SIZE, find_magic_num, get_packet_len, next_sequence
from vector.qlcp.packets import (
    AckPacket,
    ConfigPacket,
    ControlPacket,
    ControlStatus,
    DataPacket,
    DiscoveryPacket,
    EstopPacket,
    GetSinglePacket,
    HeartbeatPacket,
    NackPacket,
    PacketHeader,
    QLCPPacket,
    SensorReading,
    StatusPacket,
    StatusRequestPacket,
    StreamStartPacket,
    StreamStopPacket,
    TimesyncRequestPacket,
)


logger = logging.getLogger("MockDevice")

# Re-run TIMESYNC at least this often to bound clock drift (PROTOCOL_SPECIFICATION 7.7.4).
TIMESYNC_RESYNC_INTERVAL_S = 5.0

MOCK_SIGNAL_FREQUENCY_HZ = 0.25
MOCK_SIGNAL_AMPLITUDE = 20.0
MOCK_SIGNAL_PHASE_STEP_RAD = math.pi / 4.0

_SIGNAL_CENTER_BY_UNIT: dict[str, float] = {
    "C": 25.0,
    "F": 77.0,
    "K": 298.0,
    "PSI": 15.0,
    "BAR": 1.0,
    "PASCAL": 100000.0,
    "VOLTS": 3.3,
    "AMPS": 0.25,
    "OHMS": 100.0,
}

_POSITIVE_SIGNAL_UNITS = frozenset(("KG", "G", "LB", "N"))


def sensor_signal_center_amplitude(sensor: SensorConfig) -> tuple[float, float]:
    """Return the unit-specific center and fixed test sine amplitude."""
    if sensor.unit in _POSITIVE_SIGNAL_UNITS:
        return MOCK_SIGNAL_AMPLITUDE, MOCK_SIGNAL_AMPLITUDE
    return _SIGNAL_CENTER_BY_UNIT.get(sensor.unit, 0.0), MOCK_SIGNAL_AMPLITUDE


def control_state_str(state: ControlState | int | float) -> str:
    """Render a control state as a string that cast_control_state can parse back."""
    return state.name if isinstance(state, ControlState) else str(state)


def sensor_signal_value(sensor: SensorConfig, elapsed_s: float, sensor_id: int) -> float:
    center, amplitude = sensor_signal_center_amplitude(sensor)
    phase = sensor_id * MOCK_SIGNAL_PHASE_STEP_RAD
    return center + amplitude * math.sin((2.0 * math.pi * MOCK_SIGNAL_FREQUENCY_HZ * elapsed_s) + phase)

# Default device config: 2 thermocouples (ids 0-1, CELSIUS) + 2 pressure transducers (ids 2-3, PSI).
# Sensor ordering in sensors determines the ids assigned by parse_config.
_DEFAULT_CONFIG: dict[str, Any] = {
    "device_name": "MockDevice",
    "device_type": "Sensor Monitor",
    "sensors": {
        "thermocouple": {
            "TC101": {
                "sensor_index": "TC1",
                "type": "K",
                "unit": "C",
            },
            "TC201": {
                "sensor_index": "TC2",
                "type": "K",
                "unit": "C",
            },
        },
        "pressure_transducer": {
            "PT101": {
                "sensor_index": "PT1",
                "resistor_ohms": 350,
                "max_pressure_PSI": 500,
                "unit": "PSI",
            },
            "PT201": {
                "sensor_index": "PT2",
                "resistor_ohms": 350,
                "max_pressure_PSI": 500,
                "unit": "PSI",
            },
            "PT202": {
                "sensor_index": "PT3",
                "resistor_ohms": 350,
                "max_pressure_PSI": 500,
                "unit": "PSI",
            },
            "PT204": {
                "sensor_index": "PT4",
                "resistor_ohms": 350,
                "max_pressure_PSI": 500,
                "unit": "PSI",
            },
        },
    },
    "controls": {
        "valve": {
            "AV101": {
                "control_index": "AV4",
                "type": "BOOL",
                "default_state": "OPEN",
            },
            "AV201": {
                "control_index": "AV_FILL",
                "type": "BOOL",
                "default_state": "CLOSED",
            },
            "AV202": {
                "control_index": "AV1",
                "type": "BOOL",
                "default_state": "OPEN",
            },
            "AV203": {
                "control_index": "AV2",
                "type": "BOOL",
                "default_state": "OPEN",
            },
            "AV204": {
                "control_index": "AV3",
                "type": "BOOL",
                "default_state": "OPEN",
            },
            "AV205": {
                "control_index": "AV_RUN",
                "type": "BOOL",
                "default_state": "CLOSED",
            },
        },
        "relay": {
            "SAFE24": {
                "control_index": "SAFE_24V_CTL",
                "type": "BOOL",
                "default_state": "OPEN",
            },
            "IGNPRIME": {
                "control_index": "IGNITOR_PRIME_CTL",
                "type": "BOOL",
                "default_state": "OPEN",
            },
            "IGNRUN": {
                "control_index": "IGNITOR_RUN_CTL",
                "type": "BOOL",
                "default_state": "OPEN",
            },
        },
        "heater": {
            "HEATER1": {
                "control_index": "HEATER1",
                "type": "FLOAT32",
                "default_state": 0,
                "unit": "C",
            },
        },
    },
}


class MockSensorDevice:
    """Simulates an ESP32 sensor monitor device.

    Can be used as an async context manager for test isolation::

        async with MockSensorDevice(server_ip="127.0.0.1", server_port=p, server_udp_port=u) as dev:
            await asyncio.wait_for(dev.timesync_received.wait(), timeout=2.0)
            # device is registered and synced
    """

    def __init__(
        self,
        device_name: str = "MockDevice",
        server_ip: str | None = None,
        server_port: int = 50000,
        server_udp_port: int = 50001,
        config: dict[str, Any] | None = None,
    ):
        self.server_ip = server_ip
        self.server_port = server_port
        self.server_udp_port = server_udp_port

        # Build config: start from the default, override device_name; or use caller-supplied config.
        if config is not None:
            self.config = config
        else:
            self.config = {**_DEFAULT_CONFIG, "device_name": device_name}

        # Parse with the same parser the server uses — ids are derived, not hardcoded.
        self._device_config = parse_config(self.config)

        # Per-sensor simulated state (keyed by sensor_id).
        self._sensor_values: dict[int, float] = {sid: self._initial_value(s) for sid, s in self._device_config.sensors_by_id.items()}
        # Seconds axis, matching send_sensor_data's `time.monotonic() - _signal_start_monotonic`.
        self._signal_start_monotonic = time.monotonic()

        # Control states (keyed by control name), initialised from config defaults.
        self.control_states: dict[str, str] = {c.name: control_state_str(c.default) for c in self._device_config.controls_by_id.values()}

        # Streaming state
        self.streaming = False
        self.stream_frequency = 10
        self.stream_task: asyncio.Task[None] | None = None
        self.command_task: asyncio.Task[None] | None = None
        self.timesync_task: asyncio.Task[None] | None = None
        self.ssdp_task: asyncio.Task[None] | None = None

        # Timesync offset: added to local monotonic ms to produce server-scale timestamps.
        self.timesync_offset = 0

        # Sockets
        self.sock: socket.socket | None = None
        self.ssdp_sock: socket.socket | None = None
        # UDP socket is reusable (no "connected" state); created once at startup.
        self.udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_sock.setblocking(False)

        # Controls CLI-mode auto-reconnect via SSDP; False in library/test mode.
        self._auto_reconnect = False

        # Observability events for test synchronisation — never use fixed sleeps in tests;
        # await these instead.
        self.config_sent: asyncio.Event = asyncio.Event()
        self.timesync_received: asyncio.Event = asyncio.Event()
        self.control_handled: asyncio.Event = asyncio.Event()
        self.stream_started: asyncio.Event = asyncio.Event()
        self.stream_stopped: asyncio.Event = asyncio.Event()
        self.data_sent: asyncio.Event = asyncio.Event()

    # ---------------------------------------------------------------------- #
    # Properties                                                               #
    # ---------------------------------------------------------------------- #

    @property
    def device_name(self) -> str:
        return self._device_config.name

    # ---------------------------------------------------------------------- #
    # Simulation helpers                                                       #
    # ---------------------------------------------------------------------- #

    @staticmethod
    def _initial_value(sensor: SensorConfig) -> float:
        """Return the center point for a simulated sensor unit."""
        center, _amplitude = sensor_signal_center_amplitude(sensor)
        return center

    # ---------------------------------------------------------------------- #
    # Lifecycle                                                                #
    # ---------------------------------------------------------------------- #

    def reset_device_state(self, *, announce: bool = False) -> None:
        """Reset runtime state after a disconnect or ESTOP."""
        self.streaming = False
        if self.stream_task:
            self.stream_task.cancel()
            self.stream_task = None

        self._sensor_values = {sid: self._initial_value(s) for sid, s in self._device_config.sensors_by_id.items()}
        self._signal_start_monotonic = time.monotonic()
        self.control_states = {c.name: control_state_str(c.default) for c in self._device_config.controls_by_id.values()}
        self.timesync_offset = 0

        # Clear observability events so test code can re-await them after a reset.
        self.config_sent.clear()
        self.timesync_received.clear()
        self.control_handled.clear()
        self.stream_started.clear()
        self.stream_stopped.clear()
        self.data_sent.clear()

        if announce:
            logger.info("Device state reset after disconnect")

    async def start(self) -> None:
        """Connect directly to server_ip (no SSDP). Intended for library/test use.

        Raises RuntimeError if server_ip is not set.
        """
        if self.server_ip is None:
            raise RuntimeError("server_ip must be set to call start(); use run() for SSDP discovery")
        await self.connect_to_server()

    async def stop(self) -> None:
        """Cancel all tasks and close all sockets. Idempotent."""
        self.streaming = False

        if self.stream_task:
            self.stream_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.stream_task
            self.stream_task = None

        if self.command_task:
            self.command_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.command_task
            self.command_task = None

        if self.timesync_task:
            self.timesync_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.timesync_task
            self.timesync_task = None

        if self.ssdp_task:
            self.ssdp_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.ssdp_task
            self.ssdp_task = None

        if self.sock:
            with contextlib.suppress(Exception):
                self.sock.close()
            self.sock = None

        if self.ssdp_sock:
            with contextlib.suppress(Exception):
                self.ssdp_sock.close()
            self.ssdp_sock = None

        with contextlib.suppress(Exception):
            self.udp_sock.close()

        logger.info("Mock device stopped")

    async def __aenter__(self) -> "MockSensorDevice":
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.stop()

    # ---------------------------------------------------------------------- #
    # Timestamp helper                                                         #
    # ---------------------------------------------------------------------- #

    def _get_adjusted_ts(self) -> int:
        """Return a server-scale timestamp (microseconds) by applying the TIMESYNC offset.

        Per PROTOCOL_SPECIFICATION 7.7.3, after sync all outgoing timestamps are
        ``device_time_us() - ts_offset``.
        """
        return (int(time.monotonic_ns() // 1000) - self.timesync_offset) & 0xFFFFFFFFFFFFFFFF

    # ---------------------------------------------------------------------- #
    # SSDP discovery                                                           #
    # ---------------------------------------------------------------------- #

    def ensure_ssdp_listener(self) -> None:
        """Start the SSDP listener in the background if not already running."""
        if self.ssdp_task and not self.ssdp_task.done():
            return
        self.ssdp_task = asyncio.create_task(self.start_ssdp_listener())

    async def handle_server_disconnect(self) -> None:
        """Clean up the TCP socket and optionally resume SSDP discovery."""
        if self.sock:
            with contextlib.suppress(Exception):
                self.sock.close()
        self.sock = None
        self.server_ip = None
        self.reset_device_state(announce=True)
        if self._auto_reconnect:
            logger.warning("Listening for discovery after disconnect…")
            self.ensure_ssdp_listener()

    async def start_ssdp_listener(self) -> None:
        """Listen for SSDP M-SEARCH broadcasts and initiate connection on discovery."""
        logger.info("Starting QLCP discovery listener on 239.100.0.1:10000")

        if self.ssdp_sock:
            with contextlib.suppress(Exception):
                self.ssdp_sock.close()
            self.ssdp_sock = None

        self.ssdp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.ssdp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        with contextlib.suppress(AttributeError):
            self.ssdp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        self.ssdp_sock.bind(("", 10000))

        membership = struct.pack("4sL", socket.inet_aton("239.100.0.1"), socket.INADDR_ANY)
        self.ssdp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        self.ssdp_sock.setblocking(False)

        loop = asyncio.get_event_loop()
        logger.info("Waiting for QLCP discovery broadcast…")

        while True:
            try:
                data, addr = await loop.sock_recvfrom(self.ssdp_sock, 1024)
                packet = decode_packet_client(data)

                if isinstance(packet, DiscoveryPacket):
                    logger.info("Received discovery from %s", addr[0])
                    if self.server_ip is None:
                        self.server_ip = addr[0]
                        await asyncio.sleep(0.5)
                        await self.connect_to_server()

            except asyncio.CancelledError:
                break
            except Exception as e:
                if "Resource temporarily unavailable" not in str(e):
                    logger.error("SSDP error: %s", e)
                await asyncio.sleep(0.1)

    # ---------------------------------------------------------------------- #
    # TCP connection and config                                                #
    # ---------------------------------------------------------------------- #

    async def connect_to_server(self) -> None:
        """Open a TCP connection to server_ip:server_port and send CONFIG."""
        if self.sock is not None:
            logger.warning("Already connected to server")
            return

        logger.info("Connecting to %s:%s", self.server_ip, self.server_port)

        try:
            loop = asyncio.get_event_loop()
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.setblocking(False)
            await loop.sock_connect(self.sock, (self.server_ip, self.server_port))
            logger.info("TCP connection established")

            await self.send_config()

            self.command_task = asyncio.create_task(self.handle_commands())
            self.timesync_task = asyncio.create_task(self.periodic_timesync())

        except Exception as e:
            logger.error("Connection failed: %s", e)
            if self.sock:
                with contextlib.suppress(Exception):
                    self.sock.close()
            self.sock = None

    async def send_config(self) -> None:
        """Send the device CONFIG packet to the server."""
        sock = self.sock
        if sock is None:
            raise RuntimeError("Cannot send CONFIG before connecting to server")

        config_json = orjson.dumps(self.config)
        packet = ConfigPacket.create(config_json.decode("utf-8"))
        encoded = packet.encode()

        loop = asyncio.get_event_loop()
        await loop.sock_sendall(sock, encoded)

        self.config_sent.set()
        logger.info("Sent CONFIG (%d bytes)", len(encoded))

    # ---------------------------------------------------------------------- #
    # Command receive loop                                                     #
    # ---------------------------------------------------------------------- #

    async def handle_commands(self) -> None:
        """Listen for and handle commands from the server, framing on the magic number."""
        sock = self.sock
        if sock is None:
            return

        loop = asyncio.get_event_loop()
        buffer = b""

        # Initial timesync request
        timesync_req = TimesyncRequestPacket.create()
        await loop.sock_sendall(sock, timesync_req.encode())

        logger.info("Listening for commands…")

        try:
            while True:
                data = await loop.sock_recv(sock, 4096)
                if not data:
                    logger.warning("Server disconnected")
                    break

                buffer += data

                while len(buffer) >= HEADER_SIZE:
                    # Frame on the magic number, discarding any leading bytes
                    # before it to resynchronize (PROTOCOL_SPECIFICATION 5.1).
                    magic_index = find_magic_num(buffer)
                    if magic_index is None:
                        # Keep a possible partial magic number at the tail for
                        # the next read; the rest is garbage.
                        buffer = buffer[-(MAGIC_NUM_SIZE - 1):]
                        break
                    if magic_index > 0:
                        buffer = buffer[magic_index:]
                        if len(buffer) < HEADER_SIZE:
                            break

                    try:
                        packet_len = get_packet_len(buffer)
                        if len(buffer) < packet_len:
                            break

                        packet_data = buffer[:packet_len]
                        packet = decode_packet_client(packet_data)

                        logger.debug("Decoded %s (%d bytes)", packet.__class__.__name__, packet_len)

                        if isinstance(packet, TimesyncResponsePacket):
                            t1_us = packet.t1_echo_us
                            t2_us = packet.t2_us
                            t3_us = packet.header.timestamp_us
                            t4_us = int(time.monotonic_ns() // 1000) & 0xFFFFFFFFFFFFFFFF

                            self.timesync_offset = ((t1_us - t2_us) + (t4_us - t3_us)) // 2
                            logger.info("TIMESYNC: locked to server (offset=%s us)", self.timesync_offset)

                            ack = AckPacket.create(ack_packet=packet)
                            await loop.sock_sendall(sock, ack.encode())

                            self.timesync_received.set()

                        elif isinstance(packet, EstopPacket):
                            logger.warning("Received ESTOP — stopping stream and resetting state")
                            self.reset_device_state(announce=True)
                            # Device MUST report control states after ESTOP (PROTOCOL_SPECIFICATION 10.3).
                            await self.send_status(packet)

                        elif isinstance(packet, ControlPacket):
                            await self.handle_control_command(packet)

                        elif isinstance(packet, StreamStartPacket):
                            await self.handle_stream_start(packet)

                        elif isinstance(packet, StreamStopPacket):
                            await self.handle_stream_stop(packet)

                        elif isinstance(packet, GetSinglePacket):
                            await self.send_single_reading()

                        elif isinstance(packet, StatusRequestPacket):
                            await self.send_status(packet)

                        elif isinstance(packet, HeartbeatPacket):
                            ack = AckPacket.create(ack_packet=packet)
                            await loop.sock_sendall(sock, ack.encode())

                        buffer = buffer[packet_len:]

                    except ValueError:
                        break
                    except Exception as e:
                        logger.error("Error decoding packet: %s", e)
                        break

        except asyncio.CancelledError:
            logger.info("Command handler cancelled")
            raise
        except Exception as e:
            logger.error("Command handler error: %s", e)
        finally:
            self.command_task = None
            task = asyncio.current_task()
            if self.sock is not None and not (task and task.cancelled()):
                await self.handle_server_disconnect()

    async def periodic_timesync(self) -> None:
        """Re-issue TIMESYNC_REQ at least every 60s to bound clock drift (PROTOCOL_SPECIFICATION 7.7.4)."""
        loop = asyncio.get_event_loop()
        try:
            while True:
                await asyncio.sleep(TIMESYNC_RESYNC_INTERVAL_S)
                sock = self.sock
                if sock is None:
                    break
                try:
                    timesync_req = TimesyncRequestPacket.create()
                    await loop.sock_sendall(sock, timesync_req.encode())
                    logger.debug("Sent periodic TIMESYNC_REQ")
                except Exception as e:
                    logger.error("Periodic timesync failed: %s", e)
                    break
        except asyncio.CancelledError:
            raise

    # ---------------------------------------------------------------------- #
    # Command handlers                                                         #
    # ---------------------------------------------------------------------- #

    async def handle_control_command(self, packet: ControlPacket) -> None:
        if self.sock is None:
            return

        loop = asyncio.get_event_loop()
        command_id = packet.control_id
        state = packet.control_state

        control = self._device_config.controls_by_id.get(command_id)
        if control is not None:
            self.control_states[control.name] = control_state_str(state)
            logger.info("Control: %s → %s", control.name, state)

            await self.send_status(packet)

            self.control_handled.set()
        else:
            logger.error("Invalid command_id: %s", command_id)
            nack = NackPacket.create(nack_packet=packet, error_code=ErrorCode.INVALID_ID)
            await loop.sock_sendall(self.sock, nack.encode())

    async def handle_stream_start(self, packet: StreamStartPacket) -> None:
        if self.sock is None:
            return

        self.stream_frequency = packet.frequency_hz
        self.streaming = True
        logger.info("Starting stream at %s Hz", self.stream_frequency)

        loop = asyncio.get_event_loop()
        ack = AckPacket.create(ack_packet=packet)
        await loop.sock_sendall(self.sock, ack.encode())

        if self.stream_task:
            self.stream_task.cancel()
        self.stream_task = asyncio.create_task(self.stream_data())
        self.stream_started.set()

    async def handle_stream_stop(self, packet: StreamStopPacket) -> None:
        if self.sock is None:
            return

        self.streaming = False
        logger.info("Stopping stream")

        if self.stream_task:
            self.stream_task.cancel()
            self.stream_task = None

        loop = asyncio.get_event_loop()
        ack = AckPacket.create(ack_packet=packet)
        await loop.sock_sendall(self.sock, ack.encode())
        self.stream_stopped.set()

    # ---------------------------------------------------------------------- #
    # Telemetry                                                                #
    # ---------------------------------------------------------------------- #

    async def stream_data(self) -> None:
        interval = 1.0 / self.stream_frequency
        next_send = time.monotonic()

        try:
            while self.streaming:
                now = time.monotonic()
                if now < next_send:
                    await asyncio.sleep(0)
                    continue
                await self.send_sensor_data()
                next_send += interval
                if time.monotonic() > next_send:
                    next_send = time.monotonic() + interval
        except asyncio.CancelledError:
            pass

    def _sensor_value(self, sensor_id: int, sensor: SensorConfig, elapsed_s: float) -> float:
        """Compute the simulated sample for one sensor. Subclasses override this
        to swap the default test sine for a different simulation (e.g. the
        Chimera GPS flight profile in chimera_mock_device.py)."""
        return sensor_signal_value(sensor, elapsed_s, sensor_id)

    async def send_sensor_data(self) -> None:
        """Build and send a DATA packet over UDP with one reading per configured sensor."""
        readings: list[SensorReading] = []
        elapsed_s = time.monotonic() - self._signal_start_monotonic
        for sensor_id, sensor in self._device_config.sensors_by_id.items():
            self._sensor_values[sensor_id] = self._sensor_value(sensor_id, sensor, elapsed_s)
            readings.append(
                SensorReading(
                    sensor_id=sensor_id,
                    value=self._sensor_values[sensor_id],
                ),
            )

        # Stamp with server-base time (device_time - ts_offset) per PROTOCOL_SPECIFICATION 7.7.3.
        packet = DataPacket(
            header=PacketHeader(sequence=next_sequence(), timestamp_us=self._get_adjusted_ts()),
            readings=readings,
        )

        loop = asyncio.get_event_loop()
        await loop.sock_sendto(self.udp_sock, packet.encode(), (self.server_ip, self.server_udp_port))

        self.data_sent.set()
        self.data_sent.clear()  # reset immediately so it acts as a pulse for next waiter

        if logger.isEnabledFor(logging.DEBUG):
            summary = " ".join(
                f"{s.name}={self._sensor_values[sid]:.1f}{s.unit}"
                for sid, s in self._device_config.sensors_by_id.items()
            )
            logger.debug("Data: %s", summary)

    async def send_single_reading(self) -> None:
        """Send one DATA packet over UDP in response to GET_SINGLE. No ACK is sent."""
        logger.info("Sending single reading")
        await self.send_sensor_data()

    # ---------------------------------------------------------------------- #
    # Status                                                                   #
    # ---------------------------------------------------------------------- #

    def _current_control_states(self) -> list[ControlStatus]:
        return [
            ControlStatus(
                id=control_id,
                type=control.type,
                state=cast_control_state(control.type, self.control_states.get(control.name, control_state_str(control.default))),
                status=ControlConfirmStatus.CONFIRMED,
            )
            for control_id, control in self._device_config.controls_by_id.items()
        ]

    async def send_status(self, ack_packet: QLCPPacket) -> None:
        """Send STATUS in response to a CONTROL or STATUS_REQUEST packet."""
        if self.sock is None:
            return

        status = StatusPacket.create(ack_packet=ack_packet, control_states=self._current_control_states())

        loop = asyncio.get_event_loop()
        await loop.sock_sendall(self.sock, status.encode())

        logger.info("Sent STATUS: ACTIVE")
        logger.info(
            "Control states: %s",
            ", ".join(f"{c.name}={self.control_states.get(c.name, 'UNKNOWN')}" for c in self._device_config.controls_by_id.values()),
        )

    async def send_unsolicited_status(self) -> None:
        """Send a device-initiated STATUS update, not in response to any server request."""
        if self.sock is None:
            return

        status = StatusPacket.create_unsolicited(control_states=self._current_control_states())

        loop = asyncio.get_event_loop()
        await loop.sock_sendall(self.sock, status.encode())

        logger.info("Sent unsolicited STATUS")

    # ---------------------------------------------------------------------- #
    # CLI run loop                                                             #
    # ---------------------------------------------------------------------- #

    async def run(self) -> None:
        """Run as a CLI device until KeyboardInterrupt.

        Connects directly if server_ip is given, otherwise waits for SSDP discovery
        and auto-reconnects after disconnects.
        """
        logger.info("=== Mock Sensor Device Started ===")
        logger.info("Device name: %s", self.device_name)
        logger.info("Sensors: %s", ", ".join(f"{s.name} ({s.unit})" for s in self._device_config.sensors_by_id.values()))
        logger.info("Controls: %s", ", ".join(c.name for c in self._device_config.controls_by_id.values()))

        if self.server_ip:
            logger.info("Connecting directly to %s", self.server_ip)
            await self.connect_to_server()
        else:
            self._auto_reconnect = True
            logger.info("Waiting for server discovery…")
            self.ensure_ssdp_listener()

        try:
            await asyncio.Event().wait()
        except KeyboardInterrupt:
            pass
        finally:
            await self.stop()

        logger.info("=== Mock Device Stopped ===")


# --------------------------------------------------------------------------- #
# CLI entry point                                                               #
# --------------------------------------------------------------------------- #


class _ColoredFormatter(logging.Formatter):
    """Logging formatter that adds ANSI colour codes by log level."""

    _COLORS = {
        logging.DEBUG: "\033[96m",
        logging.INFO: "\033[94m",
        logging.WARNING: "\033[93m",
        logging.ERROR: "\033[91m",
        logging.CRITICAL: "\033[91m",
    }
    _RESET = "\033[0m"

    def format(self, record: logging.LogRecord) -> str:
        color = self._COLORS.get(record.levelno, "")
        return f"{color}{super().format(record)}{self._RESET}"


async def async_main() -> None:
    parser = argparse.ArgumentParser(description="Mock ESP32 sensor device for protocol testing")
    parser.add_argument("--server", "-s", help="Server IP address (default: auto-discover)")
    parser.add_argument("--name", "-n", default="MockDevice", help="Device name")
    args = parser.parse_args()

    # Configure coloured console logging for CLI use.
    handler = logging.StreamHandler()
    handler.setFormatter(
        _ColoredFormatter(
            fmt="%(asctime)s [%(name)s] %(message)s",
            datefmt="%H:%M:%S",
        )
    )
    root = logging.getLogger("MockDevice")
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)

    device = MockSensorDevice(device_name=args.name, server_ip=args.server)
    await device.run()


def main() -> None:
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        print("\n\nStopped by user")


if __name__ == "__main__":
    main()
