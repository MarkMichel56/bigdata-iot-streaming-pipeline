FROM maven:3.9.9-eclipse-temurin-17 AS dependencies

WORKDIR /build
COPY pom.xml .

RUN mvn -B dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/opt/dependencies

FROM apache/spark:3.5.6

USER root

COPY --from=dependencies /opt/dependencies/ /opt/spark/jars/

USER 185
