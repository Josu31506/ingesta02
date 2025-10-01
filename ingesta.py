#!/usr/bin/env python3
import sys
import csv
import boto3
import pymysql
import argparse
from datetime import datetime
from decimal import Decimal
from pymysql.cursors import SSCursor  # server-side cursor (streaming)

def to_serializable(v):
    if isinstance(v, Decimal):
        return str(v)
    return v

def export_mysql_to_csv(host, port, user, password, db, table, csv_path, fetch_size):
    print(f"[INFO] MySQL -> {user}@{host}:{port}/{db} tabla={table}")
    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db,
        charset="utf8mb4",
        cursorclass=SSCursor,   # streaming en servidor
        autocommit=False,
        read_timeout=300,
        write_timeout=300,
    )
    total = 0
    try:
        with conn.cursor() as cur, open(csv_path, "w", newline="", encoding="utf-8") as f:
            sql = f"SELECT * FROM `{table}`"
            print(f"[INFO] Ejecutando: {sql}")
            cur.execute(sql)

            # Encabezados
            cols = [d[0] for d in cur.description]
            writer = csv.writer(f)
            writer.writerow(cols)

            # Lectura por lotes
            while True:
                rows = cur.fetchmany(fetch_size)
                if not rows:
                    break
                for r in rows:
                    writer.writerow([to_serializable(x) for x in r])
                total += len(rows)
                print(f"[INFO] Filas acumuladas: {total}")
    finally:
        try:
            conn.close()
        except Exception:
            pass

    print(f"[OK] CSV generado: {csv_path} ({total} filas)")
    return total

def upload_to_s3(local_path, bucket, key=None, region=None):
    if not key:
        key = local_path  # mismo nombre por defecto
    session_kwargs = {}
    if region:
        session_kwargs["region_name"] = region
    s3 = boto3.client("s3", **session_kwargs)
    print(f"[INFO] Subiendo a s3://{bucket}/{key}")
    s3.upload_file(local_path, bucket, key)
    print("[OK] Subida completa a S3.")
    return {"bucket": bucket, "key": key}

def parse_args():
    p = argparse.ArgumentParser(
        description="Ingesta MySQL -> CSV -> S3 (sin .env, vía CLI flags)"
    )
    # MySQL
    p.add_argument("--mysql-host", default="127.0.0.1", help="Host MySQL (def: 127.0.0.1)")
    p.add_argument("--mysql-port", type=int, default=8005, help="Puerto MySQL (def: 8005)")
    p.add_argument("--mysql-user", default="ingesta", help="Usuario MySQL (def: ingesta)")
    p.add_argument("--mysql-password", required=True, help="Password MySQL (requerido)")
    p.add_argument("--mysql-db", default="farmacia_db", help="Base de datos (def: farmacia_db)")
    p.add_argument("--mysql-table", default="ventas", help="Tabla (def: ventas)")

    # CSV
    p.add_argument("--csv-path", default="data.csv", help="Ruta CSV a generar (def: data.csv)")
    p.add_argument("--fetch-size", type=int, default=10000, help="Tamaño de lote (def: 10000)")

    # S3
    p.add_argument("--s3-bucket", default="gcr-output-01", help="Bucket S3 (def: gcr-output-01)")
    p.add_argument("--s3-key", default=None, help="Key S3 (def: nombre del archivo)")
    p.add_argument("--aws-region", default=None, help="Región AWS (opcional)")

    return p.parse_args()

def main():
    args = parse_args()

    # 1) exportar MySQL -> CSV
    export_mysql_to_csv(
        host=args.mysql_host,
        port=args.mysql_port,
        user=args.mysql_user,
        password=args.mysql_password,
        db=args.mysql_db,
        table=args.mysql_table,
        csv_path=args.csv_path,
        fetch_size=args.fetch_size,
    )

    # 2) subir a S3
    resp = upload_to_s3(
        local_path=args.csv_path,
        bucket=args.s3_bucket,
        key=args.s3_key,
        region=args.aws_region
    )
    print(resp)
    print("Ingesta completada")

if __name__ == "__main__":
    sys.exit(main())
