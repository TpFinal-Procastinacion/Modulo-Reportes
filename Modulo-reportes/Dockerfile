FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -q -DskipTests clean package

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
RUN addgroup -S reportes && adduser -S reportes -G reportes
COPY --from=build /build/target/mtn-reportes-*.jar app.jar
USER reportes
ENTRYPOINT ["java", "-jar", "app.jar"]
