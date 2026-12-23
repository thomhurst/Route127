# The JavaScript scenarios with one version of @azure/service-bus. See ../README.md.
FROM node:24-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202
ARG SDK_VERSION
WORKDIR /interop
COPY ${SDK_VERSION}/package.json ${SDK_VERSION}/package-lock.json ./
RUN npm ci --no-audit --no-fund
# run.sh --latest sets this to a new value each time, so that Docker does not reuse an older release.
ARG LATEST
RUN test -z "$LATEST" || npm install --no-audit --no-fund @azure/service-bus@latest
COPY *.js ./
# The latest release uses the entities of the pinned version.
ENV ENTITY_VERSION=${SDK_VERSION}
# Shows the warnings of receivers. Scenario 5 reads them.
ENV DEBUG=azure:service-bus:receiver:warning
USER node
# Node.js reads NODE_EXTRA_CA_CERTS only when it starts, so the certificate must be there before the tests. Without one, only
# scenario 19 of 7.9.5 fails. A scenario that hangs fails after 60 seconds, and the others still run.
ENV CERTIFICATE_PATH=/tmp/route127.pem
CMD ["sh", "-c", "node certificate.js; NODE_EXTRA_CA_CERTS=$CERTIFICATE_PATH exec node --test --test-isolation=none --test-timeout=60000 --test-force-exit --test-reporter=./reporter.js *.test.js"]
