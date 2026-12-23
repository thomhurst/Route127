"""Checks the examples of the pages for new users, and runs the quick start. See README.md.

Usage: examples.py check          compares the examples with the tested files, without Docker
       examples.py run [IMAGE]    does the same, then runs the commands of the quick start and of `docker run`
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
import xml.etree.ElementTree as ElementTree
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "interop" / "connecting"))

from check_page import BLOCK, read_example  # noqa: E402

# The name of the image in every example. To change it, change it here, and the check names each page that differs.
IMAGE = "ghcr.io/thomhurst/route127-azure:latest"
README = "README.md"
SWITCHING = "docs/switching.md"
PAGES = [README, "docs/intro.md", "docs/run-from-source.md", SWITCHING]
# These pages only have to use the right name of the image. Other tests check their examples.
IMAGE_PAGES = [
    *PAGES,
    "docs/aspire.md",
    "docs/configuration.md",
    "docs/connecting.md",
    "docs/metrics.md",
    "docs/testcontainers.md",
]
# What a sentence can call the image: its name, or that of the copy on Docker Hub, whose account has no second "h".
NAMES_WITHOUT_TAG = (IMAGE.removesuffix(":latest"), "docker.io/tomhurst/route127-azure")
# Other images that a page explains.
OTHER_IMAGES = {
    "docs/run-from-source.md": "route127-azure:local",
    "docs/testcontainers.md": "tomhurst/route127-azure:latest",
}
# A title names a file in one of these directories.
EXAMPLES = [ROOT / "tests" / "integrations", ROOT / "tests" / "interop" / "connecting"]
# The tests use an image that is not published, so these parts of their code differ from the page.
REPLACEMENTS = {
    "Checks.Image": f'"{IMAGE}"',
    "Checks.IMAGE": f'"{IMAGE}"',
    '"thomhurst/route127-azure", "local"': '"thomhurst/route127-azure", "latest"',
    "route127-azure:local": IMAGE,
}
# With a tag, or with a registry, as in a sentence that gives the name without a tag.
IMAGE_NAME = re.compile(r"(?:[\w.-]+/)*route127-azure:[\w.-]+|[\w-]+\.[\w.-]+/(?:[\w.-]+/)*route127-azure(?![\w-])")
LOCAL_BUILD = "docker build -f docker/Dockerfile -t route127-azure:local ."
# The name of the container and the host ports in the examples. A run uses others, so that it shares nothing with another
# run or with a server of the user.
CONTAINER = "route127"
CONTAINER_NAME = re.compile(rf"(?<![\w./-]){CONTAINER}(?![\w./-])")
AMQP_PORT = 5672
MANAGEMENT_PORT = 5300


def section(page: str, heading: str) -> str:
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", page, re.MULTILINE | re.DOTALL)
    if match is None:
        raise ValueError(f"there is no section '{heading}'")
    return match[1]


def after(diff: str) -> str:
    """The new side of a diff. Each line starts with a plus, a minus or a space, and can be empty instead of one space."""
    lines = diff.strip("\n").split("\n")
    if wrong := [line for line in lines if line and line[0] not in "+- "]:
        raise ValueError(f"a line of a diff starts with neither '+', '-' nor a space: {wrong[0]}")
    return "\n".join(line[1:] for line in lines if not line.startswith("-"))


def tested_example(title: str) -> str | None:
    for directory in EXAMPLES:
        if (directory / title).is_file():
            code = read_example(directory / title)
            for old, new in REPLACEMENTS.items():
                code = code.replace(old, new)
            return code
    return None


def quick_start_blocks(pages: dict[str, str]) -> list[tuple[str, str]]:
    return [(language, code) for language, _, code in BLOCK.findall(section(pages[README], "Quick start"))]


def docker_run_command(pages: dict[str, str]) -> str:
    blocks = [code for language, _, code in BLOCK.findall(section(pages[SWITCHING], "Docker run")) if language == "diff"]
    if len(blocks) != 1:
        raise ValueError(f"{SWITCHING}: the section 'Docker run' must have one diff")
    return after(blocks[0])


def find_problems(pages: dict[str, str], ci_commands: str) -> list[str]:
    problems = []
    # What `run` executes, and what the workflows do.
    executed = {code.strip("\n") for language, code in quick_start_blocks(pages) if language == "shell"}
    executed.add(docker_run_command(pages))
    known_commands = {line for block in executed for line in block.splitlines()}
    ci_lines = [line.strip().removeprefix("- ").removeprefix("run: ") for line in ci_commands.splitlines()]

    for name, page in pages.items():
        for language, options, code in BLOCK.findall(page):
            code = code.strip("\n")
            title = re.search(r'title="([^"]*)"', options)
            shown = after(code) if language == "diff" else code
            if title is not None:
                expected = tested_example(title[1])
                if expected is None:
                    problems.append(f"{name}: {title[1]} does not exist")
                elif shown != expected:
                    problems.append(f"{name}: {title[1]} differs from its block. The block, or the new side of it, must be:\n{expected}\n")
            elif language == "diff" and shown in executed:
                pass
            elif language == "shell":
                # CI can add options, such as --no-build.
                problems += [
                    f"{name}: nothing runs the command: {line}"
                    for line in code.splitlines()
                    if line not in known_commands and not any(f"{ci_line} ".startswith(f"{line} ") for ci_line in ci_lines)
                ]
            elif language != "text":
                problems.append(f"{name}: a block of {language or 'code'} has no title, so nothing tests it")
    return problems


def find_wrong_images(pages: dict[str, str]) -> list[str]:
    return [
        f"{name}: the image is {image}, and must be {IMAGE}"
        for name, page in pages.items()
        for image in IMAGE_NAME.findall(page.replace(LOCAL_BUILD, ""))
        if image not in (IMAGE, *NAMES_WITHOUT_TAG, OTHER_IMAGES.get(name))
    ]


def sdk_version() -> str:
    packages = ElementTree.parse(ROOT / "Directory.Packages.props").iter("PackageVersion")
    return next(package.attrib["Version"] for package in packages if package.attrib["Include"] == "Azure.Messaging.ServiceBus")


def for_test(command: str, image: str, container: str) -> str:
    """The command with the image under test, a container name of its own, host ports that the operating system chooses,
    and the version of the SDK that the other tests use."""
    command = CONTAINER_NAME.sub(container, command.replace(IMAGE, image))
    if "docker run" in command:
        if f"--name {container} " not in command:
            raise ValueError(f"the command does not name the container {CONTAINER}: {command}")
        for port in (AMQP_PORT, MANAGEMENT_PORT):
            if f"-p {port}:{port} " not in command:
                raise ValueError(f"the command does not publish the port {port}: {command}")
            command = command.replace(f"-p {port}:{port} ", f"-p 127.0.0.1::{port} ")
    return re.sub(r"^(dotnet add package \S+)$", rf"\1 --version {sdk_version()}", command, flags=re.MULTILINE)


def program_for_test(code: str, address: str) -> str:
    """The program with the address of the server under test."""
    documented = f"sb://localhost:{AMQP_PORT};"
    if documented not in code:
        raise ValueError(f"the program does not connect to {documented}")
    return code.replace(documented, f"sb://{address};")


def host_address(container: str, port: int) -> str:
    """The address on the host, such as 127.0.0.1:49153, of a port of the container."""
    return subprocess.run(["docker", "port", container, f"{port}/tcp"], check=True, capture_output=True, text=True).stdout.strip()


def wait_until_healthy(address: str) -> None:
    # The time only stops a server that never becomes ready.
    deadline = time.monotonic() + 300
    while True:
        try:
            with urllib.request.urlopen(f"http://{address}/health", timeout=10):
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.1)


def container_exists(container: str) -> bool:
    names = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}"], check=True, capture_output=True, text=True).stdout
    return container in names.split()


def wait_until_removed(container: str) -> None:
    # Docker removes a container with --rm after `docker stop` has returned. The time only stops a wait that never ends.
    deadline = time.monotonic() + 300
    while container_exists(container):
        if time.monotonic() > deadline:
            raise RuntimeError(f"Docker did not remove the container {container}")
        time.sleep(0.1)


def run_shell(command: str, directory: Path) -> str:
    """Runs the command in a shell of its own, and returns its output."""
    print(f"$ {command}", flush=True)
    result = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", command], cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False
    )
    print(result.stdout, flush=True)
    if result.returncode != 0:
        raise RuntimeError(f"exit code {result.returncode}: {command}")
    return result.stdout


def run_blocks(blocks: list[tuple[str, str]], directory: Path, image: str, container: str) -> None:
    output = ""
    for language, code in blocks:
        code = code.strip("\n")
        if language == "shell":
            output = run_shell(for_test(code, image, container), directory)
            # The next block starts where this one ended.
            for target in re.findall(r"^cd (\S+)$", code, re.MULTILINE):
                directory /= target
            if "docker run" in code:
                wait_until_healthy(host_address(container, MANAGEMENT_PORT))
        elif language == "csharp":
            program = program_for_test(code, host_address(container, AMQP_PORT))
            (directory / "Program.cs").write_text(program + "\n", encoding="utf-8")
        elif language == "text":
            if code not in output.splitlines():
                raise RuntimeError(f"the output does not have the line: {code}")
        else:
            raise RuntimeError(f"the quick start has a block of {language}, which nothing runs")


def run(pages: dict[str, str], image: str) -> None:
    container = f"route127-examples-{uuid.uuid4().hex}"
    # Outside the repository, whose settings for .NET projects would otherwise apply.
    work = Path(tempfile.mkdtemp(prefix="route127-examples-"))
    try:
        run_blocks(quick_start_blocks(pages), work, image, container)
        wait_until_removed(container)
        print("passed: the quick start", flush=True)

        shutil.copy(ROOT / "tests" / "integrations" / "Config.json", work)
        (work / "Config.json").chmod(0o644)
        run_blocks([("shell", docker_run_command(pages))], work, image, container)
        request = urllib.request.Request(
            f"http://{host_address(container, MANAGEMENT_PORT)}/orders?api-version=2021-05",
            headers={"Authorization": "SharedAccessSignature sr=x&sig=x&se=9999999999&skn=x"},
        )
        with urllib.request.urlopen(request, timeout=60) as response:
            if b"<QueueDescription" not in response.read():
                raise RuntimeError("the server does not have the queue of Config.json")
        print("passed: docker run with a Config.json", flush=True)
    finally:
        subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)
        shutil.rmtree(work, ignore_errors=True)


def main(arguments: list[str]) -> int:
    if arguments[:1] not in (["check"], ["run"]) or len(arguments) > (2 if arguments[0] == "run" else 1):
        print(__doc__, file=sys.stderr)
        return 2
    texts = {name: (ROOT / name).read_text(encoding="utf-8") for name in IMAGE_PAGES}
    pages = {name: texts[name] for name in PAGES}
    workflows = (ROOT / ".github" / "workflows").glob("*.yml")
    problems = find_problems(pages, "\n".join(path.read_text(encoding="utf-8") for path in workflows))
    problems += find_wrong_images(texts)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        return 1
    print("passed: every example is a tested one")
    if arguments[0] == "run":
        run(pages, arguments[1] if len(arguments) > 1 else "route127-azure:local")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
