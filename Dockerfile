FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir mistralai-workflows mistralai httpx pydantic
COPY traffic_watcher.py .
CMD ["python", "traffic_watcher.py"]
