# One image for every PRAHARI role. Condense custom apps set PRAHARI_ROLE (or use the
# per-app Dockerfiles in apps/, which only differ in that variable).
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY prahari ./prahari
COPY data ./data
COPY condense ./condense
ENV HTTP_PORT=8080 PYTHONUNBUFFERED=1
EXPOSE 8080
ENTRYPOINT ["python", "-m", "prahari.run"]
