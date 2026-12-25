"""Where generated data goes: a Kafka endpoint (Eventstream or local) and ADLS Gen2."""

import os
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from confluent_kafka import Producer

from generator.events import Message


def _oauth_scope(bootstrap: str) -> str:
    """Derives the Entra OAuth scope from the first broker in a bootstrap.servers list."""
    first = bootstrap.split(",", 1)[0].strip()
    parsed = urlsplit(first if "://" in first else f"//{first}")
    host = parsed.hostname
    if not host:
        raise ValueError(f"EVENTSTREAM_BOOTSTRAP has no valid host: {bootstrap!r}")
    return f"https://{host}/.default"


def kafka_config(auth: str | None = None, bootstrap: str | None = None) -> dict:
    """Connection settings from the environment (or explicit overrides).

    EVENTSTREAM_AUTH: `none` (local broker), `entra` (preferred in Fabric) or `sas`.
    """
    servers = bootstrap if bootstrap is not None else os.environ.get("EVENTSTREAM_BOOTSTRAP", "127.0.0.1:19092")
    config = {"bootstrap.servers": servers}
    mode = auth if auth is not None else os.environ.get("EVENTSTREAM_AUTH", "none")
    if mode == "none":
        return config
    config["security.protocol"] = "SASL_SSL"
    if mode == "sas":
        secret = os.environ.get("EVENTSTREAM_CONNECTION_STRING") or _from_key_vault()
        if not secret:
            raise ValueError("EVENTSTREAM_CONNECTION_STRING is empty and Key Vault returned no secret")
        return config | {
            "sasl.mechanisms": "PLAIN",
            "sasl.username": "$ConnectionString",
            "sasl.password": secret,
        }
    if mode == "entra":
        from azure.identity import DefaultAzureCredential

        credential = DefaultAzureCredential()
        scope = os.environ.get("EVENTSTREAM_OAUTH_SCOPE") or _oauth_scope(servers)

        def token(_):
            t = credential.get_token(scope)
            return t.token, float(t.expires_on)

        return config | {"sasl.mechanisms": "OAUTHBEARER", "oauth_cb": token}
    raise ValueError(f"EVENTSTREAM_AUTH must be none, sas or entra, not {mode!r}")


def _from_key_vault() -> str:
    vault = os.environ.get("KEY_VAULT_URL")
    if not vault:
        raise ValueError("EVENTSTREAM_AUTH=sas requires EVENTSTREAM_CONNECTION_STRING or KEY_VAULT_URL")
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient

    name = os.environ.get("EVENTSTREAM_SECRET_NAME", "eventstream-connection")
    value = SecretClient(vault, DefaultAzureCredential()).get_secret(name).value
    if not value:
        raise RuntimeError(f"Key Vault secret {name!r} has no value")
    return value


def send(messages: Iterable[Message], topic: str, realtime: bool = True, flush_timeout: float = 60.0) -> dict:
    """Sends messages, each at its own time when `realtime`. Fails if any was not acknowledged."""
    producer = Producer(kafka_config() | {"acks": "all", "linger.ms": 50, "message.timeout.ms": 60000})
    failed: list[str] = []
    failed_count = 0
    acked = 0

    def report(error, _):
        nonlocal acked, failed_count
        if error:
            failed_count += 1
            if len(failed) < 20:
                failed.append(str(error))
        else:
            acked += 1

    try:
        for m in messages:
            while realtime and (wait := (m.send_at - datetime.now(UTC)).total_seconds()) > 0:
                producer.poll(min(wait, 0.2))
            while True:
                try:
                    producer.produce(topic, m.body, m.key, on_delivery=report)
                    break
                except BufferError:
                    producer.poll(0.5)
            producer.poll(0)
    finally:
        deadline = time.monotonic() + flush_timeout
        while producer.flush(5) and time.monotonic() < deadline:
            pass
    if failed_count or len(producer):
        raise RuntimeError(f"{failed_count} messages failed and {len(producer)} are unsent; first error: {failed[:1]}")
    return {"acknowledged": acked}


def upload(folder: Path, account: str, container: str) -> int:
    """Copies the landing folder to ADLS Gen2 with the caller's own Entra identity."""
    paths = sorted(folder.rglob("*.parquet"))
    if not paths:
        raise ValueError(f"No parquet files found under {folder}")
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    service = DataLakeServiceClient(f"https://{account}.dfs.core.windows.net", DefaultAzureCredential())
    files = service.get_file_system_client(container)
    for path in paths:
        with path.open("rb") as handle:
            files.get_file_client(path.relative_to(folder).as_posix()).upload_data(handle, overwrite=True)
    return len(paths)
