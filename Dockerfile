FROM python:3.13-slim

# Set working directory
WORKDIR /smcAlgo

# Install system-level dependencies if needed
RUN apt-get update && apt-get install -y --no-install-recommends gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install them
COPY requirements.txt /smcAlgo/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY . /smcAlgo

# Expose application port
EXPOSE 5000

# Start Flask
CMD ["python", "app.py"]
