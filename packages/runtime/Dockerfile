# The engine for a container of Materialize. Build it from the root of the repository:
#
#   docker build -f packages/runtime/Dockerfile -t mz-workflows-engine .
#
# An application adds the artifact that mz-workflows-sdk build wrote:
#
#   FROM mz-workflows-engine
#   COPY shop.artifact /application.artifact
#
# CREATE CONTAINER ... USING DDIR RUNTIME gives it the address of its runtime. Workers run elsewhere and connect to
# port 8888. The runtime computes the dataflow, so the DDIR server is not in this image.
FROM ghcr.io/astral-sh/uv:python3.13-trixie-slim AS build
WORKDIR /src
# The workspace needs the metadata of all its members. Only the code of these two is installed.
COPY pyproject.toml uv.lock README.md ./
COPY sdk-core/python/pyproject.toml sdk-core/python/
COPY packages packages
RUN UV_PROJECT_ENVIRONMENT=/engine uv sync --frozen --no-dev --no-editable --compile-bytecode --package mz-workflows-runtime

FROM python:3.13-slim-trixie
COPY --from=build /engine /engine
ENV MZ_WORKFLOWS_ARTIFACT=/application.artifact
USER nobody
EXPOSE 8888
ENTRYPOINT ["/engine/bin/mz-workflows"]
CMD ["run", "--host", "0.0.0.0", "--port", "8888"]
