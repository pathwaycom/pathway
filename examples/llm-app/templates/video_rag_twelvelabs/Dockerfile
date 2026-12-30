FROM pathwaycom/pathway:latest

WORKDIR /app

COPY requirements.txt .
# Keep the explicitly listed requirements current without upgrading every transitive dependency.
RUN pip install --no-cache-dir uv==0.13.13 \
    && uv pip install --system --no-cache-dir \
       --upgrade-package pathway --upgrade-package python-dotenv --upgrade-package twelvelabs -r requirements.txt

COPY . .

EXPOSE 8000

CMD ["python", "app.py"]
