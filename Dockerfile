FROM maven:3.9-eclipse-temurin-11 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -q package -DskipTests

FROM flink:1.19.1-java11
COPY --from=build /build/target/flink-wordcount.jar /opt/flink/usrlib/flink-wordcount.jar
