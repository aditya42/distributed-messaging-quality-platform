ARG MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-21
FROM ${MAVEN_IMAGE} AS build
WORKDIR /build
COPY pom.xml .
COPY src/main src/main
RUN mvn -B -ntp -Dmaven.test.skip=true package

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY --from=build /build/target/messaging-lab.jar app.jar
USER 10001:10001
EXPOSE 8092
ENTRYPOINT ["java","-XX:MaxRAMPercentage=65","-jar","/app/app.jar"]
