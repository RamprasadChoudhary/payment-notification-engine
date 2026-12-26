FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
# Separate step, so a code change does not download every dependency again
COPY pom.xml .
RUN mvn --batch-mode --quiet dependency:go-offline
COPY src/main src/main
# CI runs the tests; they are not part of the image
RUN mvn --batch-mode --quiet -Dmaven.test.skip=true package

FROM eclipse-temurin:17-jre-noble
WORKDIR /app
COPY --from=build /build/target/payment-notification-engine-*.jar app.jar
# Not root. Any number works, no such user has to exist.
USER 10001:10001
# See application-prod.yml for the settings this profile needs
ENV SPRING_PROFILES_ACTIVE=prod
# Restart rather than limp on when out of memory
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
