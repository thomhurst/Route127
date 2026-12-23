FROM maven:3.9.16-eclipse-temurin-21
WORKDIR /client
COPY pom.xml .
RUN mvn -q -B dependency:copy-dependencies -DoutputDirectory=lib
COPY Client.java .
RUN javac -cp 'lib/*' Client.java
CMD ["java", "-cp", "lib/*:.", "Client"]
