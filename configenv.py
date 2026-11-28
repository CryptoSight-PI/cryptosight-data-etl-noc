import os

# Provide a clear, actionable error if required dependencies are missing.
missing = []
try:
    import boto3
except ModuleNotFoundError:
    missing.append("boto3")
try:
    from dotenv import load_dotenv, find_dotenv
except ModuleNotFoundError:
    missing.append("python-dotenv")
try:
    import mysql.connector
except ModuleNotFoundError:
    missing.append("mysql-connector-python")

if missing:
    print(
        "Dependências faltando: {}.\nInstale com: pip install -r requirements.txt".format(
            ", ".join(missing)
        )
    )
    raise SystemExit(1)

load_dotenv(find_dotenv())

BUCKET_RAW = os.getenv("BUCKET_RAW")
BUCKET_TRUSTED = os.getenv("BUCKET_TRUSTED")
BUCKET_CURATED = os.getenv("BUCKET_CURATED")

session = boto3.Session()
s3 = session.client("s3")

conn = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "3306")),
    "user": os.getenv("DB_USER", "root"),
    "password": os.getenv("DB_PASSWORD", "root"),
    "database": os.getenv("DB_NAME", "cryptosight"),
}

conexao = mysql.connector.connect(**conn)
cursor = conexao.cursor()
