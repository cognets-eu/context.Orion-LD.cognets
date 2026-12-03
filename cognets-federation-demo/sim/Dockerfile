# Build context: the demo root (docker-compose.yml: context ., dockerfile sim/Dockerfile).
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY sim/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# The mocks and tools use the CSR's own library (plan, NGSI-LD client); the CSR itself runs from its own image (../csr).
COPY csr/cognets_csr ./cognets_csr
COPY sim/cognets_sim ./cognets_sim
CMD ["python", "-m", "cognets_sim.agent"]
