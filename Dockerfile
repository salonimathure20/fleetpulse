# One image for all services; the container command picks which one runs.

# ---- build: generate gRPC stubs and build wheels -----------------------
FROM python:3.12-slim AS build
WORKDIR /src
RUN pip install --no-cache-dir grpcio-tools==1.86.0
COPY pyproject.toml ./
COPY proto ./proto
COPY src ./src
RUN python -m grpc_tools.protoc -Iproto --python_out=src --pyi_out=src --grpc_python_out=src \
      proto/fleetpulse/v1/fleet.proto \
 && pip wheel --no-cache-dir --wheel-dir /wheels .

# ---- runtime -----------------------------------------------------------
FROM python:3.12-slim
RUN useradd --system --uid 10001 app
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir /wheels/*.whl && rm -rf /wheels
USER 10001
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "fleetpulse.ingest.server"]
