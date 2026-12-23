# The JavaScript SDK over TLS. The context is tests/interop. See ../README.md.
FROM node:24-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202
WORKDIR /tls
COPY tls/javascript/package.json tls/javascript/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tls/javascript/messages.js ./
ENV NODE_EXTRA_CA_CERTS=/tls/certificate.pem
USER node
CMD ["timeout", "120", "node", "messages.js"]
