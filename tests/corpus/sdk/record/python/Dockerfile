FROM python:3.13-slim-bookworm
RUN pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore azure-servicebus==7.15.0
COPY client.py /
CMD ["python", "/client.py"]
