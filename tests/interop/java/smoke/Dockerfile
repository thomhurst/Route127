# Builds the Java smoke test. The context is the parent directory, which has settings.xml. See ../README.md.
# Build it with `--target smoke`: the last stage has only the downloads.

# Empty, so Maven downloads everything. `--build-context maven-repository=<directory>` replaces it with saved downloads.
FROM scratch AS maven-repository

FROM maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS smoke
WORKDIR /smoke
COPY settings.xml /root/.m2/settings.xml
COPY smoke/pom.xml ./
RUN --mount=type=bind,from=maven-repository,target=/saved \
  mkdir -p /root/.m2/repository && cp -R /saved/. /root/.m2/repository/ \
  && mvn -B -ntp dependency:copy-dependencies -Dlib=/smoke/lib/7.19.2 \
  && mvn -B -ntp dependency:copy-dependencies -Dservicebus.version=7.17.8 -Dlib=/smoke/lib/7.17.8
COPY smoke/src src
# The older release, because the program may use only what both have.
RUN mvn -B -ntp compile -Dservicebus.version=7.17.8
COPY smoke/run-version.sh ./
ENTRYPOINT ["./run-version.sh"]

# Everything that Maven downloaded, for .github/workflows/maven-cache.yml to save.
FROM scratch AS downloads
COPY --from=smoke /root/.m2/repository /
