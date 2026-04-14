FROM python:3.11-slim

WORKDIR /app

# Install uv
RUN pip install --no-cache-dir uv

# Copy project files
COPY pyproject.toml .

# Sync dependencies using uv
RUN uv sync --frozen

COPY main.py .

# Expose port
EXPOSE 8000

# Run the API server
CMD ["uv", "run", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
