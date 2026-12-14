from typing import TypedDict, cast

import yaml  # type: ignore[import-untyped]


class AccountServiceConfig(TypedDict):
    username: str
    password: str


class CameraConfig(TypedDict):
    ip: str
    onvif_port: int


class MediaMTXConfig(TypedDict):
    ip: str
    api_port: int


class RecordingsConfig(TypedDict):
    root: str
    mediamtx_container_root: str


class ServicesConfig(TypedDict):
    mediamtx: MediaMTXConfig
    recordings: RecordingsConfig


class ServerConfig(TypedDict):
    accounts: dict[str, AccountServiceConfig]
    cameras: list[CameraConfig]
    services: ServicesConfig


RECORDINGS_DEFAULTS: RecordingsConfig = {
    "root": "./recordings",
    # Must match the media service's bind mount in the compose files.
    "mediamtx_container_root": "/recordings",
}


def load_config(config_path: str) -> ServerConfig:
    try:
        with open(config_path, "r") as file:
            loaded = yaml.safe_load(file.read())
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Configuration file not found: {config_path}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"Failed to parse YAML configuration file '{config_path}': {exc}") from exc

    if not isinstance(loaded, dict):
        # An empty or scalar config file otherwise fails much later, as an AttributeError
        # on None somewhere in startup.
        raise ValueError(f"Configuration file '{config_path}' must contain a YAML mapping")

    config = cast("ServerConfig", loaded)
    services = config.setdefault("services", {})  # type: ignore[typeddict-item]
    services["recordings"] = {**RECORDINGS_DEFAULTS, **services.get("recordings", {})}
    return config
