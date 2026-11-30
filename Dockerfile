FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml fdic_mcp.py ./
RUN pip install --no-cache-dir .
ENV FDIC_TRANSPORT=streamable-http PORT=8000 FDIC_EXPORT_MODE=inline
EXPOSE 8000
CMD ["fdic-mcp"]
