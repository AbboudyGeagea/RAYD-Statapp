# Use a Python 3.11 slim image for a smaller footprint
FROM python:3.11-slim

# 1. Install system dependencies
# libaio1 and libaio-dev are required for the Oracle Instant Client
# libpq-dev is required for the PostgreSQL connection
RUN apt-get update && apt-get install -y \
    libpq-dev \
    gcc \
    libaio1t64 \
    libaio-dev \
    tzdata \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

# 2. Set the working directory inside the container
WORKDIR /app

# 3. Copy requirements first to leverage Docker cache
# Ensure 'apscheduler' and 'gunicorn' are in your requirements.txt
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 3b. Packages added after the sites were installed (Super Report PDF, Report AI).
# A separate layer: the base layer above stays byte-identical, so a site rebuild
# reuses its cached copy and only downloads these over a slow link (Farah, 2026-12-08:
# a full re-download of the base packages failed with pip exit code 2).
# Add new packages here, not to requirements.txt.
COPY requirements-extra.txt .
RUN pip install --no-cache-dir --timeout 120 --retries 10 -r requirements-extra.txt

# 4. Copy the rest of the application code
COPY . .

# 4b. Install entrypoint
RUN chmod +x /app/scripts/entrypoint.sh

# 5. Set Environment Variables
# LD_LIBRARY_PATH must point to the folder we map in docker-compose.yml
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV LD_LIBRARY_PATH=/opt/oracle/instantclient_21_13

# 6. Expose the internal port (Nginx will handle 443 externally)
EXPOSE 8080

# 7. Start via entrypoint (cron daemon + gunicorn)
CMD ["/app/scripts/entrypoint.sh"]
