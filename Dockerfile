# syntax=docker/dockerfile:1
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

ARG JDK_BASE_IMAGE
ARG JRE_BASE_IMAGE

FROM ${JDK_BASE_IMAGE} AS build
ARG VERSION
ENV LAKEINDEX_VERSION=${VERSION}
WORKDIR /workspace
COPY project/build.properties /tmp/build.properties
RUN SBT_VERSION="$(sed -n 's/^sbt.version=//p' /tmp/build.properties)" \
    && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" -o /tmp/sbt.tgz \
    && tar -xzf /tmp/sbt.tgz -C /opt \
    && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt
COPY versions.env build.sbt ./
COPY project ./project
COPY modules ./modules
RUN test -n "${VERSION}" || (echo "VERSION build-arg is required" >&2; exit 1) \
    && sbt -batch controlPlane/imageStage

FROM ${JRE_BASE_IMAGE} AS runtime
ARG VERSION
ARG REVISION=unknown
LABEL org.opencontainers.image.title="LakeIndex" \
      org.opencontainers.image.description="Iceberg-native index-first data-skipping CLI and lookup service" \
      org.opencontainers.image.source="https://github.com/adnan-bashir-fuaad/lakeindex" \
      org.opencontainers.image.url="https://github.com/adnan-bashir-fuaad/lakeindex" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN groupadd --system --gid 10001 lakeindex \
    && useradd --system --uid 10001 --gid lakeindex --home-dir /opt/lakeindex --shell /usr/sbin/nologin lakeindex \
    && mkdir -p /opt/lakeindex \
    && chown -R 10001:10001 /opt/lakeindex
WORKDIR /opt/lakeindex
COPY --from=build --chown=10001:10001 /workspace/target/image-stage/ /opt/lakeindex/
USER 10001:10001
ENTRYPOINT ["/opt/lakeindex/lakeindex"]
CMD ["--help"]
