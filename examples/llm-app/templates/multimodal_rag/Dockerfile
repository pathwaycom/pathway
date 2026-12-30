FROM pathwaycom/pathway:latest

WORKDIR /app

RUN apt-get update \
    && apt-get install -y python3-opencv tesseract-ocr-eng \
    && rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*

COPY requirements.txt .
# Keep the explicitly listed requirements current without upgrading every transitive dependency.
RUN pip install --no-cache-dir uv==0.13.13 \
    && uv pip install --system --no-cache-dir \
       --upgrade-package pathway --upgrade-package python-dotenv -r requirements.txt

COPY . .

EXPOSE 8000

CMD ["python", "app.py"]
