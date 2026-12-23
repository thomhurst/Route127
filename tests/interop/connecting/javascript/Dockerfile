# The JavaScript programs of docs/connecting.md. The context is tests/interop. See ../README.md.
FROM node:24-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202
WORKDIR /programs
# The same packages as in the TLS test.
COPY tls/javascript/package.json tls/javascript/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY connecting/javascript/*.mjs ./
USER node
ENTRYPOINT ["sh", "-c", "exec timeout 120 node \"$0.mjs\""]
