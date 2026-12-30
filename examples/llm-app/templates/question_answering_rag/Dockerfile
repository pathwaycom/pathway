ARG PATHWAY_SRC_IMAGE=pathwaycom/pathway:latest

FROM ${PATHWAY_SRC_IMAGE}

WORKDIR /app

RUN apt-get update \
    && apt-get install -y python3-opencv tesseract-ocr-eng poppler-utils libreoffice \
    && rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*

COPY requirements.txt .
# Keep the explicitly listed requirements current without upgrading every transitive dependency.
RUN pip install --no-cache-dir uv==0.13.13 \
    && uv pip install --system --no-cache-dir \
       --upgrade-package pathway --upgrade-package python-dotenv -r requirements.txt

COPY . .

CMD ["python", "app.py"]
