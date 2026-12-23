# The Python SDK over TLS. The context is tests/interop. See ../README.md.
FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7
WORKDIR /tls
COPY python/requirements-7.15.0.txt requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore --no-deps --require-hashes -r requirements.txt
COPY tls/python/admin.py tls/python/messages.py ./
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 REQUESTS_CA_BUNDLE=/tls/certificate.pem
USER nobody
CMD ["timeout", "600", "sh", "-c", "python admin.py && python messages.py"]
