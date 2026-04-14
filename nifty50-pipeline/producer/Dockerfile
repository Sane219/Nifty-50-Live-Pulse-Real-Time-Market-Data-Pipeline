FROM python:3.11-slim

WORKDIR /app

# Install uv
RUN pip install --no-cache-dir uv

# Copy project files
COPY pyproject.toml .

# Sync dependencies using uv
RUN uv sync --frozen

COPY main.py .

# Run the producer
CMD ["uv", "run", "python", "main.py"]
