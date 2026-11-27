# Build context: repository root. Includes the real console in the gateway image.
FROM node:22-slim AS console
WORKDIR /console
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN VITE_DEFAULT_SOURCE=live npm run build

FROM python:3.11-slim
WORKDIR /app
COPY services/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY services/prahari ./prahari
COPY services/data ./data
COPY services/condense ./condense
COPY --from=console /console/dist /app/frontend/dist
ENV PYTHONUNBUFFERED=1 PRAHARI_ROLE=gateway GATEWAY_HOST=0.0.0.0 GATEWAY_PORT=8080 FRONTEND_DIST=/app/frontend/dist
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2)"
ENTRYPOINT ["python", "-m", "prahari.run"]
