# Packages a jar built by "mvn package". SERVICE picks which one.
FROM eclipse-temurin:21-jre
ARG SERVICE
COPY ${SERVICE}/target/${SERVICE}-*.jar /app.jar
USER nobody
ENTRYPOINT ["java", "-jar", "/app.jar"]
