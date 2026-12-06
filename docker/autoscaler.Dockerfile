ARG AIRFLOW_VERSION
FROM docker:29-cli AS docker-cli
FROM calango-airflow:${AIRFLOW_VERSION}

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose \
    /usr/local/libexec/docker/cli-plugins/docker-compose

USER root
ENV HOME=/home/airflow
WORKDIR /opt/calango-runtime
ENTRYPOINT ["/home/airflow/.local/bin/calango-autoscaler"]
CMD []
