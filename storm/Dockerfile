

FROM maven:3.9.9-eclipse-temurin-17 AS flux_builder

WORKDIR /build
COPY flux-runner/pom.xml ./pom.xml

RUN mvn -q -DskipTests=true package

# Normalize the shaded jar output to a stable filename/path.
RUN set -eux; \
  JAR_PATH="$(ls -1 target/storm-flux-runner-*.jar | head -n 1)"; \
  cp "$JAR_PATH" /build/storm-flux-runner.jar


FROM storm:2.6.1

USER root

# Install Python tooling (Storm image is Java-focused).
RUN apt-get -o Acquire::Check-Date=false -o Acquire::Check-Valid-Until=false update \
  && apt-get install -y --no-install-recommends python3 python3-pip \
  && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# Copy the shaded Flux runner jar into the image.
RUN mkdir -p /opt/storm/flux
COPY --from=flux_builder /build/storm-flux-runner.jar /opt/storm/flux/storm-flux-runner.jar

USER storm
