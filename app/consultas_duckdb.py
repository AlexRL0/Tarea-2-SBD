import os
import duckdb


def get_duckdb_connection():
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    s3_host = os.getenv(
        "MINIO_HOST",
        endpoint.replace("http://", "").replace("https://", ""),
    )
    access_key = os.getenv("MINIO_ACCESS_KEY", "admin")
    secret_key = os.getenv("MINIO_SECRET_KEY", "13082004A")

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        SET s3_endpoint='{s3_host}';
        SET s3_access_key_id='{access_key}';
        SET s3_secret_access_key='{secret_key}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con


def main():
    con = get_duckdb_connection()
    parquet_path = "s3://silver-curated/ventas/**/*.parquet"

    print("=== CONSULTA 1: Facturación total y nº de pedidos Completado por anio y categoria ===")
    q1 = con.execute(f"""
        SELECT
            anio,
            categoria,
            ROUND(SUM(importe_total), 2) AS facturacion_total,
            COUNT(*) AS num_pedidos
        FROM read_parquet('{parquet_path}', hive_partitioning=true)
        WHERE LOWER(TRIM(estado)) = 'completado'
        GROUP BY anio, categoria
        ORDER BY anio ASC, facturacion_total DESC
    """).fetchdf()
    print(q1.to_string(index=False))

    print("\n=== CONSULTA 2: Top 3 ciudades con mayor facturación en 2025 (Completado) ===")
    q2 = con.execute(f"""
        SELECT
            ciudad,
            ROUND(SUM(importe_total), 2) AS facturacion_2025,
            COUNT(*) AS num_pedidos
        FROM read_parquet('{parquet_path}', hive_partitioning=true)
        WHERE anio = 2025
          AND LOWER(TRIM(estado)) = 'completado'
        GROUP BY ciudad
        ORDER BY facturacion_2025 DESC
        LIMIT 3
    """).fetchdf()
    print(q2.to_string(index=False))

    print("\n=== CONSULTA 3: Nº de pedidos y ticket medio por canal_venta y metodo_pago ===")
    q3 = con.execute(f"""
        SELECT
            canal_venta,
            metodo_pago,
            COUNT(*) AS num_pedidos,
            ROUND(AVG(importe_total), 2) AS ticket_medio
        FROM read_parquet('{parquet_path}', hive_partitioning=true)
        GROUP BY canal_venta, metodo_pago
        ORDER BY canal_venta ASC, ticket_medio DESC
    """).fetchdf()
    print(q3.to_string(index=False))


if __name__ == "__main__":
    main()