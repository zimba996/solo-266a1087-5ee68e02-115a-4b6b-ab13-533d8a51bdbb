FROM python:3.12-slim

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 角色通过 command 覆盖：
#   uvicorn app.sender:app --host 0.0.0.0 --port 8000
#   uvicorn app.receiver:app --host 0.0.0.0 --port 8000
EXPOSE 8000 5000 5005/udp
