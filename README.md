# AWS Data Lake Pipeline

Production-grade PySpark ETL pipeline with medallion architecture.
Entire AWS infrastructure provisioned with Terraform.

## Run locally (no AWS needed)

```bash
git clone https://github.com/Sharminrahi/aws-data-lake-pipeline.git
cd aws-data-lake-pipeline
pip install -r requirements.txt
python src/pipeline.py --local
```

## Run tests

```bash
pytest tests/ -v
# 25 tests — no AWS required
```

## Stack
- PySpark 3.5 — medallion architecture (bronze/silver/gold)
- AWS EMR, S3, Glue, Athena — cloud execution
- Terraform — zero manual AWS console steps
- GitHub Actions CI — pytest on every push

## Author
Sharmin Akhter | github.com/Sharminrahi
