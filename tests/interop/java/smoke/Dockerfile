# Builds the Java smoke test. The context is the parent directory, which has settings.xml. See ../README.md.
FROM maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
WORKDIR /smoke
COPY settings.xml /root/.m2/settings.xml
COPY smoke/pom.xml ./
RUN mvn -B -ntp dependency:copy-dependencies
COPY smoke/src src
RUN mvn -B -ntp compile
# The limit stops a run that hangs, with exit code 124.
ENTRYPOINT ["timeout", "120", "java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=error", "-cp", "target/classes:target/lib/*", "route127.Smoke"]
