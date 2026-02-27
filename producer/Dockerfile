FROM python:3.10-slim

# 1. Install Java (Essential for Spark)
# We use 'procps' so Spark can monitor process IDs
RUN apt-get update && \
    apt-get install -y default-jdk procps && \
    apt-get clean

# 2. Set the working directory
WORKDIR /app

# 3. Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 4. Copy all code (and producer if needed)
COPY . .

# 5. Use a shell as the default entrypoint
# This makes it easier to override the command in docker-compose
CMD ["python"]
