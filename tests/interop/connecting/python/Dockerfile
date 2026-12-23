# The Python programs of docs/connecting.md. The context is tests/interop. See ../README.md.
FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7
WORKDIR /programs
# The same packages as in the scenarios.
COPY python/requirements-7.15.0.txt requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore --no-deps --require-hashes -r requirements.txt
COPY connecting/python/*.py ./
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER nobody
ENTRYPOINT ["sh", "-c", "exec timeout 120 python \"$0.py\""]
