FROM python:3.11-slim

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# Copy processing script
COPY main.py .

# Run the ETL script
ENTRYPOINT ["python", "main.py"]
