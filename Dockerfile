FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml ./
RUN mvn -B -ntp dependency:go-offline
COPY app app
COPY api api
COPY db db
RUN mvn -B -ntp package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
ADD --chmod=0444 https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem /app/rds-ca.pem
COPY --from=build /src/target/settlement-reconciliation-1.0.0-SNAPSHOT.jar /app/settlement.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java","-jar","/app/settlement.jar"]
