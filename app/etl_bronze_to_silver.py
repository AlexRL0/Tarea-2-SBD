import hashlib
import io
import os
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "13082004A")
RGPD_SALT = os.getenv("RGPD_SALT", "ELECTRONOVA_RGPD_SALT_2026_")

BUCKET_BRONZE = "bronze-raw"
BRONZE_KEY = "ventas/ventas_raw.csv"
SILVER_BUCKET = "silver-curated"
SILVER_PREFIX = "ventas"


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="eu-west-1",
    )


def extract_from_bronce(s3) -> pd.DataFrame:
    response = s3.get_object(Bucket=BUCKET_BRONZE, Key=BRONZE_KEY)
    raw_bytes = response["Body"].read()
    df = pd.read_csv(io.BytesIO(raw_bytes), dtype=str)
    print(f"[EXTRACT] Filas leídas desde s3://{BUCKET_BRONZE}/{BRONZE_KEY}: {len(df):,}")
    return df


def parse_date(series: pd.Series) -> pd.Series:
    clean_s = series.str.strip()
    fechas = pd.to_datetime(clean_s, format="%Y-%m-%d", errors="coerce")
    fechas_fallo = fechas.isna()
    fechas.loc[fechas_fallo] = pd.to_datetime(
        clean_s.loc[fechas_fallo], format="%d/%m/%Y", errors="coerce"
    )
    return fechas


def pseudonymize_email(email: str) -> str:
    normalizado = str(email).strip().lower()
    return hashlib.sha256(f"{RGPD_SALT}{normalizado}".encode("utf-8")).hexdigest()


def transform(df: pd.DataFrame) -> pd.DataFrame:
    total_inicial = len(df)

    df["id_pedido"] = df["id_pedido"].str.strip()
    df = df.drop_duplicates(subset=["id_pedido"], keep="first").copy()
    despues_duplicados = len(df)
    print(f"[TRANSFORM] Duplicados eliminados: {total_inicial - despues_duplicados:,}")

    df["fecha_pedido"] = parse_date(df["fecha_pedido"])

    df["ciudad"] = df["ciudad"].str.strip().str.title()
    for col in ["sku", "producto", "categoria", "canal_venta", "metodo_pago", "estado"]:
        df[col] = df[col].str.strip()

    df["unidades"] = pd.to_numeric(df["unidades"], errors="coerce")
    df["precio_unitario"] = pd.to_numeric(df["precio_unitario"], errors="coerce")

    validados = (
        df["fecha_pedido"].notna()
        & df["unidades"].notna()
        & (df["unidades"] > 0)
        & df["precio_unitario"].notna()
        & (df["precio_unitario"] > 0)
    )

    invalidos = (~validados).sum()
    df = df.loc[validados].copy()
    print(f"[TRANSFORM] Filas inválidas descartadas: {invalidos:,}")

    df["unidades"] = df["unidades"].astype("int")
    df["precio_unitario"] = df["precio_unitario"].astype("float")
    df["importe_total"] = (df["unidades"] * df["precio_unitario"]).round(2)
    df["anio"] = df["fecha_pedido"].dt.year.astype("int")
    df["fecha_pedido"] = df["fecha_pedido"].dt.date

    df["cliente_hash"] = df["email_cliente"].apply(pseudonymize_email)
    df = df.drop(columns=["email_cliente"])

    print(f"[TRANSFORM] Filas limpias para Silver: {len(df):,}")
    return df


def load_parquet(s3, df: pd.DataFrame) -> None:
    existentes = s3.list_objects_v2(Bucket=SILVER_BUCKET, Prefix=f"{SILVER_PREFIX}/")
    if "Contents" in existentes:
        to_delete = [{"Key": obj["Key"]} for obj in existentes["Contents"]]
        s3.delete_objects(Bucket=SILVER_BUCKET, Delete={"Objects": to_delete})

    particiones = 0
    total_bytes = 0
    ultima_key = f"{SILVER_PREFIX}/"

    for (anio, categoria), group in df.groupby(["anio", "categoria"]):
        grupo_sin_claves = group.drop(columns=["anio", "categoria"])
        tabla = pa.Table.from_pandas(grupo_sin_claves, preserve_index=False)
        buffer = io.BytesIO()
        pq.write_table(tabla, buffer, compression="snappy")
        parquet_bytes = buffer.getvalue()
        key = f"{SILVER_PREFIX}/anio={anio}/categoria={categoria}/part-0.parquet"
        s3.put_object(Bucket=SILVER_BUCKET, Key=key, Body=parquet_bytes)
        ultima_key = key
        particiones += 1
        total_bytes += len(parquet_bytes)

    total_mb = total_bytes / (1024 * 1024)
    print(f"[LOAD] {particiones} particiones subidas a s3://{SILVER_BUCKET}/{ultima_key} ({total_mb:.2f} MB totales)")


if __name__ == "__main__":
    s3_client = get_s3_client()
    df_raw = extract_from_bronce(s3_client)
    df_clean = transform(df_raw)
    load_parquet(s3_client, df_clean)