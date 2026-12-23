# The Python scenarios with one version of azure-servicebus. See ../README.md.
FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7
ARG SDK_VERSION
WORKDIR /interop
COPY requirements-${SDK_VERSION}.txt requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore --no-deps --require-hashes -r requirements.txt
# run.sh --latest sets this to a new value each time, so that Docker does not reuse an older release.
ARG LATEST
RUN test -z "$LATEST" || pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore --upgrade azure-servicebus
COPY pytest.ini *.py ./
# The latest release uses the entities of the pinned version.
ENV ENTITY_VERSION=${SDK_VERSION}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER nobody
CMD ["pytest"]
