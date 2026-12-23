# Builds the Java smoke test. The context is the parent directory, which has settings.xml. See ../README.md.
# Build it with `--target smoke`: the last stage has only the downloads.

# Empty, so Maven downloads everything. `--build-context maven-repository=<directory>` replaces it with saved downloads.
FROM scratch AS maven-repository

FROM maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS smoke
WORKDIR /smoke
COPY settings.xml /root/.m2/settings.xml
COPY smoke/pom.xml ./
RUN --mount=type=bind,from=maven-repository,target=/saved \
  mkdir -p /root/.m2/repository && cp -R /saved/. /root/.m2/repository/ && mvn -B -ntp dependency:copy-dependencies
COPY smoke/src src
RUN mvn -B -ntp compile
# The limit stops a run that hangs, with exit code 124.
ENTRYPOINT ["timeout", "120", "java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=error", "-cp", "target/classes:target/lib/*", "route127.Smoke"]

# Everything that Maven downloaded, for .github/workflows/java-smoke-cache.yml to save.
FROM scratch AS downloads
COPY --from=smoke /root/.m2/repository /
