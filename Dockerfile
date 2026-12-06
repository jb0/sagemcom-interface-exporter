FROM python:3.14-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY exporter.py ./

RUN useradd --system --no-create-home exporter
USER exporter

EXPOSE 9780

ENTRYPOINT ["python", "-u", "exporter.py"]
