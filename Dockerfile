# Condense builds from the repository root and runs one stateful replica.
FROM node:22-slim AS console
WORKDIR /console
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN VITE_DEFAULT_SOURCE=live npm run build

FROM python:3.11-slim
WORKDIR /app
ARG PRAHARI_PIP_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple/
COPY services/requirements.txt ./
RUN python -m pip install --no-cache-dir --index-url "${PRAHARI_PIP_INDEX}" -r requirements.txt
COPY services/prahari ./prahari
COPY services/data ./data
COPY services/condense/pipeline.json ./condense/pipeline.json
COPY --from=console /console/dist /app/frontend/dist
ENV PYTHONUNBUFFERED=1 PRAHARI_ROLE=condense GATEWAY_PORT=8080 FRONTEND_DIST=/app/frontend/dist
EXPOSE 8080
ENTRYPOINT ["python", "-m", "prahari.run"]
