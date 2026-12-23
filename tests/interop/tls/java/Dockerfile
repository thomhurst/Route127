# The administration client of the Java SDK over TLS. The context is tests/interop. See ../README.md.
FROM maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
WORKDIR /tls
COPY java/settings.xml /root/.m2/settings.xml
# The same packages as in the smoke test.
COPY java/smoke/pom.xml ./
RUN mvn -B -ntp dependency:copy-dependencies
COPY tls/java/Admin.java src/main/java/route127/
RUN mvn -B -ntp compile
COPY tls/java/run.sh ./
CMD ["./run.sh"]
