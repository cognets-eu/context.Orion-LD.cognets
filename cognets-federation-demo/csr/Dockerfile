# CogNets Context Source Registry - see README.md
#   docker build -t cognets/csr .
#   docker run -e CSR_DEVICE_ID=dev1 -e CSR_CONTEXT_URL=http://context/cognets-v1.jsonld -p 8220:8220 cognets/csr
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY cognets_csr ./cognets_csr
USER nobody
EXPOSE 8220
HEALTHCHECK --interval=3s --timeout=3s --start-period=2s --retries=20 CMD ["python", "-m", "cognets_csr", "--healthcheck"]
CMD ["python", "-m", "cognets_csr"]
