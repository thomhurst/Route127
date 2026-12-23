"""A generic container, which starts nothing but Route127.Azure. Testcontainers for Python has no Service Bus module."""

import os
import subprocess
import time
from pathlib import Path

from azure.servicebus import ServiceBusClient, ServiceBusMessage
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

IMAGE = os.environ.get("ROUTE127_TEST_IMAGE", "route127-azure:local")
CONFIG = Path(__file__).parent.parent / "Config.json"


def test_generic_container():
    container = (
        DockerContainer(IMAGE)
        .with_exposed_ports(5672, 5300)
        .with_volume_mapping(str(CONFIG), "/ServiceBus_Emulator/ConfigFiles/Config.json", "ro")
        .waiting_for(HttpWaitStrategy(5300, "/health"))
    )
    started = time.monotonic()
    with container:
        print(f"ready in {(time.monotonic() - started) * 1000:.0f} ms")

        def connection_string(port):
            host = f"{container.get_container_host_ip()}:{container.get_exposed_port(port)}"
            return (
                f"Endpoint=sb://{host};SharedAccessKeyName=RootManageSharedAccessKey;"
                "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
            )

        send_and_complete(connection_string(5672))
        # Uses the .NET administration client. See ../check.
        subprocess.run(["dotnet", os.environ["ROUTE127_CHECK"], "admin", connection_string(5300)], check=True)

        docker_container = container.get_wrapped_container()
        started = time.monotonic()
        # Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
        docker_container.stop(timeout=60)
        print(f"stopped in {(time.monotonic() - started) * 1000:.0f} ms")
        code = docker_container.wait()["StatusCode"]
        assert code == 0, docker_container.logs().decode()

    left = subprocess.run(["docker", "ps", "-aq", "--filter", f"id={docker_container.id}"], check=True, capture_output=True)
    assert left.stdout == b""


def send_and_complete(connection_string):
    with ServiceBusClient.from_connection_string(connection_string) as client:
        with client.get_queue_sender("orders") as sender:
            sender.send_messages(ServiceBusMessage("hello"))
        with client.get_queue_receiver("orders") as receiver:
            # The time only ends a run that hangs.
            [message] = receiver.receive_messages(max_message_count=1, max_wait_time=300)
            assert str(message) == "hello"
            receiver.complete_message(message)
            assert receiver.peek_messages() == []
