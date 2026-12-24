"""Where generated data goes: a Kafka endpoint (Eventstream or local) and ADLS Gen2."""

import os
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Producer

from generator.events import Message


def kafka_config() -> dict:
    """Connection settings from the environment.

    EVENTSTREAM_AUTH: `none` (local broker), `entra` (preferred in Fabric) or `sas`.
    """
    config = {"bootstrap.servers": os.environ.get("EVENTSTREAM_BOOTSTRAP", "127.0.0.1:19092")}
    auth = os.environ.get("EVENTSTREAM_AUTH", "none")
    if auth == "none":
        return config
    config["security.protocol"] = "SASL_SSL"
    if auth == "sas":
        secret = os.environ.get("EVENTSTREAM_CONNECTION_STRING") or _from_key_vault()
        return config | {
            "sasl.mechanisms": "PLAIN",
            "sasl.username": "$ConnectionString",
            "sasl.password": secret,
        }
    if auth == "entra":
        from azure.identity import DefaultAzureCredential

        credential = DefaultAzureCredential()
        host = config["bootstrap.servers"].split(":")[0]

        def token(_):
            t = credential.get_token(f"https://{host}/.default")
            return t.token, float(t.expires_on)

        return config | {"sasl.mechanisms": "OAUTHBEARER", "oauth_cb": token}
    raise SystemExit(f"EVENTSTREAM_AUTH must be none, sas or entra, not {auth!r}")


def _from_key_vault() -> str:
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient

    vault, name = os.environ["KEY_VAULT_URL"], os.environ.get("EVENTSTREAM_SECRET_NAME", "eventstream-connection")
    return SecretClient(vault, DefaultAzureCredential()).get_secret(name).value


def send(messages: Iterable[Message], topic: str, realtime: bool = True) -> dict:
    """Sends messages, each at its own time when `realtime`. Fails if any was not acknowledged."""
    producer = Producer(kafka_config() | {"acks": "all", "linger.ms": 50})
    failed: list[str] = []
    acked = 0

    def report(error, _):
        nonlocal acked
        if error:
            failed.append(str(error))
        else:
            acked += 1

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
    deadline = time.monotonic() + 60
    while producer.flush(5) and time.monotonic() < deadline:
        pass
    if failed or len(producer):
        raise SystemExit(f"{len(failed)} messages failed and {len(producer)} are unsent; first error: {failed[:1]}")
    return {"acknowledged": acked}


def upload(folder: Path, account: str, container: str) -> int:
    """Copies the landing folder to ADLS Gen2 with the caller's own Entra identity."""
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    service = DataLakeServiceClient(f"https://{account}.dfs.core.windows.net", DefaultAzureCredential())
    files = service.get_file_system_client(container)
    paths = sorted(folder.rglob("*.parquet"))
    for path in paths:
        files.get_file_client(path.relative_to(folder).as_posix()).upload_data(path.read_bytes(), overwrite=True)
    return len(paths)
