FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . /app
RUN pip install --no-cache-dir trafilatura beautifulsoup4 markdownify boto3 pycryptodome pyyaml

ENV PYTHONUNBUFFERED=1 TZ=Asia/Shanghai
EXPOSE 8721
CMD ["python3", "/app/server.py"]
