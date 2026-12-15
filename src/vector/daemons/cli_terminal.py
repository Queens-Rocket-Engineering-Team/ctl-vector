from __future__ import annotations
import asyncio
import logging
from collections.abc import AsyncGenerator
from typing import TYPE_CHECKING

from prompt_toolkit import PromptSession

from vector.runtime.telemetry_ingest import (
    TARE_DEFAULT_SAMPLES,
    TARE_SAMPLE_CAPACITY,
    TareCaptureError,
)


if TYPE_CHECKING:
    from vector.runtime.esp_connection_runtime import ESPDeviceSession
    from vector.runtime.services import RuntimeServices


logger = logging.getLogger(__name__)


def _find_device(devices: dict[str, ESPDeviceSession], name: str) -> ESPDeviceSession | None:
    for device in devices.values():
        if device.name.lower() == name.lower():
            return device
    return None


SERVER_COMMANDS = [
    "QUIT",
    "EXIT",
    "DISCOVER",
    "AUTODISCOVERY",
    "AUTOD",
    "LIST",
    "HELP",
    "INFO",
    "REMOVE",
    "ESTOP",
    "TARE",
]

DEVICE_COMMANDS = [
    "GETS",
    "STREAM",
    "STOP",
    "CONTROL",
    "OPEN",
    "CLOSE",
    "STATUS",
]


async def _handle_tare_command(runtime: RuntimeServices, args: list) -> None:
    """Handle `tare`, `tare <sensor> [samples]`, and `tare <sensor> clear`."""
    if not args:
        tares = runtime.system_state.tares()
        if not tares:
            logger.info("No sensors are tared.")
            logger.info("  Try: tare <sensor_name>")
            return
        logger.info("Tared sensors (%d):", len(tares))
        for sensor_name, offset in tares.items():
            logger.info("  %s - %s", sensor_name, offset)
        return

    sensor_name = args[0]

    if len(args) > 1 and args[1].lower() in ("clear", "reset", "off"):
        event = runtime.system_state.clear_tare(sensor_name)
        if event is None:
            logger.info("Sensor '%s' is not tared", sensor_name)
            return
        runtime.state_stream.publish(event)
        logger.info("Cleared tare for '%s'", sensor_name)
        return

    samples = TARE_DEFAULT_SAMPLES
    if len(args) > 1:
        try:
            samples = int(args[1])
        except ValueError:
            logger.info("Invalid sample count: %r. Usage: tare <sensor> [samples|clear]", args[1])
            return
        if not 1 <= samples <= TARE_SAMPLE_CAPACITY:
            logger.info("Sample count must be between 1 and %d", TARE_SAMPLE_CAPACITY)
            return

    try:
        offset, device_name, count = runtime.telemetry_runtime.capture_tare_offset(sensor_name, samples=samples)
    except TareCaptureError as exc:
        logger.info("%s", exc)
        return

    runtime.state_stream.publish(runtime.system_state.set_tare(sensor_name, offset))
    logger.info("Tared '%s' to %s from %d readings on %s", sensor_name, offset, count, device_name)


async def handle_server_command(runtime: RuntimeServices, command: str, args: list) -> None:
    logger.info("Server command received: %s", command)
    cmd = command.upper()
    if cmd in ("QUIT", "EXIT"):
        logger.info("Shutting down server...")
        await asyncio.sleep(0.1)
    elif cmd == "DISCOVER":
        logger.info("Sending discovery broadcast...")
        runtime.discovery_service.discover()
        logger.info("Discovery sent. Devices will auto-connect.")
    elif cmd in ("AUTODISCOVERY", "AUTOD"):
        if not args:
            logger.info(
                "Autodiscovery: enabled=%s, interval=%ss",
                runtime.discovery_service.periodic_enabled,
                runtime.discovery_service.periodic_interval_s,
            )
            logger.info("Usage: autodiscovery <on|off|interval <seconds>|status>")
            return

        sub = args[0].lower()
        if sub in ("status", "show"):
            logger.info(
                "Autodiscovery: enabled=%s, interval=%ss",
                runtime.discovery_service.periodic_enabled,
                runtime.discovery_service.periodic_interval_s,
            )
        elif sub in ("on", "enable", "enabled", "true"):
            runtime.discovery_service.periodic_enabled = True
            logger.info("Autodiscovery enabled")
        elif sub in ("off", "disable", "disabled", "false"):
            runtime.discovery_service.periodic_enabled = False
            logger.info("Autodiscovery disabled")
        elif sub == "interval":
            if len(args) < 2:
                logger.info("Usage: autodiscovery interval <seconds>")
                return
            try:
                interval = float(args[1])
            except ValueError:
                logger.info("Invalid interval: %r. Must be a positive number.", args[1])
                return

            if interval <= 0:
                logger.info("Autodiscovery interval must be greater than 0 seconds")
                return

            runtime.discovery_service.periodic_interval_s = interval
            logger.info("Autodiscovery interval set to %ss", interval)
        else:
            logger.info("Usage: autodiscovery <on|off|interval <seconds>|status>")
    elif cmd == "LIST":
        devices = runtime.esp_runtime.get_registered_devices()
        if not devices:
            logger.info("No devices connected.")
            logger.info("  Try: discover")
        else:
            logger.info("Connected devices (%d):", len(devices))
            for registered_device in devices.values():
                logger.info("  %s - %s", registered_device.name, registered_device.address)
                logger.info("    Sensors: %d, Controls: %d", len(registered_device.sensors), len(registered_device.controls))
    elif cmd == "REMOVE":
        if not args:
            logger.info("Usage: remove <device_name>")
            return
        devices = runtime.esp_runtime.get_registered_devices()
        device = _find_device(devices, args[0])
        if not device:
            logger.info("Device '%s' not currently registered. Use \"LIST\" to see devices.", args[0])
            return
        runtime.esp_runtime.remove_device(device)
        logger.info("Removed device '%s'", device.name)

    elif cmd == "INFO":
        if not args:
            logger.info("Usage: info <device_name>")
            return
        devices = runtime.esp_runtime.get_registered_devices()
        device = _find_device(devices, args[0])
        if not device:
            logger.info("Device '%s' not found", args[0])
            return
        logger.info("Device: %s", device.name)
        logger.info("  Address: %s", device.address)
        logger.info("  Sensors (%d):", len(device.sensors))
        for idx, name in enumerate(device.sensors.keys()):
            logger.info("    [%d] %s", idx, name)
        logger.info("  Controls (%d):", len(device.controls))
        for idx, name in enumerate(device.controls.keys()):
            logger.info("    [%d] %s", idx, name)
    elif cmd == "TARE":
        await _handle_tare_command(runtime, args)
    elif cmd == "HELP":
        logger.info("Available commands:")
        logger.info("  discover           - Discover devices")
        logger.info("  autodiscovery      - Show autodiscovery status")
        logger.info("  autodiscovery on   - Enable periodic discovery")
        logger.info("  autodiscovery off  - Disable periodic discovery")
        logger.info("  autodiscovery interval <seconds> - Set discovery interval")
        logger.info("  list               - Show connected devices")
        logger.info("  info <device>      - Show device details")
        logger.info("  stream <dev> <hz>  - Start streaming")
        logger.info("  stop <device>      - Stop streaming")
        logger.info("  open <dev> <ctrl>  - Open valve/control")
        logger.info("  close <dev> <ctrl> - Close valve/control")
        logger.info("  status <device>    - Get device status / control states")
        logger.info("  tare               - Show applied sensor tares")
        logger.info("  tare <sensor> [n]  - Zero a sensor using its last n readings")
        logger.info("  tare <sensor> clear - Remove a sensor's tare")
        logger.info("  quit               - Exit")
    elif cmd == "ESTOP":
        devices = runtime.esp_runtime.get_registered_devices()
        for device in devices.values():
            await runtime.esp_runtime.emergency_stop(device)
        logger.info("Emergency stop sent to all devices")


async def handle_device_command(runtime: RuntimeServices, command: str, args: list) -> None:
    if not args:
        logger.info("Usage: %s <device_name> [args...]", command.lower())
        return

    device_name = args[0]
    devices = runtime.esp_runtime.get_registered_devices()
    device = _find_device(devices, device_name)

    if not device:
        logger.info("Device '%s' not found. Use 'list' to see devices.", device_name)
        return

    cmd = command.upper()
    try:
        if cmd == "GETS":
            await runtime.esp_runtime.get_single(device)
            logger.info("Requested data from %s", device.name)
        elif cmd == "STREAM":
            if len(args) < 2:
                logger.info("Usage: stream <device> <frequency_hz>")
                return
            freq = int(args[1])
            await runtime.esp_runtime.start_streaming(device, freq)
            logger.info("Streaming from %s at %d Hz", device.name, freq)
        elif cmd == "STOP":
            await runtime.esp_runtime.stop_streaming(device)
            logger.info("Stopped streaming from %s", device.name)
        elif cmd == "CONTROL":
            if len(args) < 3:
                logger.info("Usage: control <device> <name> <OPEN|CLOSED|value>")
                return
            await runtime.esp_runtime.set_control(device, args[1], args[2])
            logger.info("Sent %s to %s on %s", args[2], args[1], device.name)
        elif cmd == "OPEN":
            if len(args) < 2:
                logger.info("Usage: open <device> <control_name>")
                return
            await runtime.esp_runtime.set_control(device, args[1], "OPEN")
            logger.info("Opened %s on %s", args[1], device.name)
        elif cmd == "CLOSE":
            if len(args) < 2:
                logger.info("Usage: close <device> <control_name>")
                return
            await runtime.esp_runtime.set_control(device, args[1], "CLOSED")
            logger.info("Closed %s on %s", args[1], device.name)
        elif cmd == "STATUS":
            await runtime.esp_runtime.get_status(device)
            logger.info("Requested status from %s", device.name)
    except Exception:
        logger.exception("Failed to run %s for %s", cmd, device_name)


async def process_command(runtime: RuntimeServices, command: str) -> None:
    """Process a command and send it to all connected devices."""
    full_command = command.strip()
    cmd = full_command.split(" ")[0]
    args = full_command.split(" ")[1:]

    if cmd.upper() in SERVER_COMMANDS:
        await handle_server_command(runtime, cmd, args)
    elif cmd.upper() in DEVICE_COMMANDS:
        await handle_device_command(runtime, cmd, args)
    else:
        logger.error("Unknown command: %s. Available commands: %s", cmd, ", ".join(SERVER_COMMANDS + DEVICE_COMMANDS))


async def cli_reader() -> AsyncGenerator[str, None]:
    """Read commands from CLI input."""
    session: PromptSession[str] = PromptSession()
    while True:
        try:
            command = await session.prompt_async("QRET> ")
            if command.lower() in ["quit", "exit"]:
                raise KeyboardInterrupt
            yield command.strip()
        except asyncio.CancelledError:
            break


async def command_processor(runtime: RuntimeServices) -> None:
    """Process commands from various input sources."""
    logger.info("Started command processor daemon task.")

    try:
        async for command in cli_reader():
            if command:
                await process_command(runtime, command)
    except KeyboardInterrupt:
        logger.info("Command processor stopped by user")
        raise
