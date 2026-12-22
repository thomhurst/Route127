# The Python scenarios with one version of azure-servicebus. See ../README.md.
FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7
ARG SDK_VERSION
WORKDIR /interop
COPY requirements-${SDK_VERSION}.txt requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore --no-deps --require-hashes -r requirements.txt
COPY pytest.ini *.py ./
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER nobody
CMD ["pytest"]
