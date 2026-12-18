FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY dhan_desk_v2 ./dhan_desk_v2
COPY data ./data

EXPOSE 8000
CMD ["uvicorn", "dhan_desk_v2.app:app", "--host", "0.0.0.0", "--port", "8000"]

