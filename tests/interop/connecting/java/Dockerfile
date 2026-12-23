# The Java programs of docs/connecting.md. The context is tests/interop. See ../README.md.

# Empty, so Maven downloads everything. `--build-context maven-repository=<directory>` replaces it with the saved downloads of
# the smoke test, which has the same packages and runs the same goals.
FROM scratch AS maven-repository

FROM maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
WORKDIR /programs
COPY java/settings.xml /root/.m2/settings.xml
# The same packages as in the smoke test.
COPY java/smoke/pom.xml ./
RUN --mount=type=bind,from=maven-repository,target=/saved \
  mkdir -p /root/.m2/repository && cp -R /saved/. /root/.m2/repository/ && mvn -B -ntp dependency:copy-dependencies
COPY connecting/java/*.java src/main/java/
RUN mvn -B -ntp compile
ENTRYPOINT ["sh", "-c", "exec timeout 120 java -Dorg.slf4j.simpleLogger.defaultLogLevel=error -cp 'target/classes:target/lib/*' \"$0\""]
