# Builds the integration tests of the Java Service Bus SDK. See README.md.

# Empty, so Maven downloads everything. `--build-context maven-repository=<directory>` replaces it with saved downloads.
FROM scratch AS maven-repository

FROM maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS source
ARG UPSTREAM_COMMIT=42eb155efac0f9c8d36eedc7357862382b5fb71d
WORKDIR /upstream
RUN git init -q \
    && git remote add origin https://github.com/Azure/azure-sdk-for-java.git \
    && git sparse-checkout set sdk/servicebus/azure-messaging-servicebus sdk/parents \
    && git fetch -q --depth 1 --filter=blob:none origin "$UPSTREAM_COMMIT" \
    && git checkout -q FETCH_HEAD
COPY no-recording-proxy.patch no-blocking-receive.patch /suite/
RUN git apply --verbose /suite/no-recording-proxy.patch /suite/no-blocking-receive.patch

FROM source AS build
WORKDIR /upstream/sdk/servicebus/azure-messaging-servicebus
COPY settings.xml /root/.m2/settings.xml
RUN --mount=type=bind,from=maven-repository,target=/saved \
    mkdir -p /root/.m2/repository && cp -R /saved/. /root/.m2/repository/ \
    && mvn -B -ntp test-compile \
    -Dcheckstyle.skip -Dcodesnippet.skip -Denforcer.skip -Djacoco.skip -Drevapi.skip -Dspotbugs.skip -Dspotless.skip
# Skips every test, but downloads what a run needs, so that the runner works offline.
RUN AZURE_TEST_MODE=PLAYBACK mvn -B -ntp surefire:test -Dtest=ServiceBusSenderClientIntegrationTest \
    && rm -rf target/surefire-reports target/*-test.log

# Everything that Maven downloaded, for .github/workflows/maven-cache.yml to save.
FROM scratch AS downloads
COPY --from=build /root/.m2/repository /

FROM build
COPY run-suite.sh exclusions.txt minimum-tests.txt /suite/
ENTRYPOINT ["/suite/run-suite.sh"]
