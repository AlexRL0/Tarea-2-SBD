import os
import duckdb
import psycopg2


def get_duckdb_s3():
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


def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "dwh_electronova"),
        user=os.getenv("PG_USER", "sbd_user"),
        password=os.getenv("PG_PASSWORD", "13082004A"),
    )


def main():
    dcon = get_duckdb_s3()
    df = dcon.execute("""
        SELECT *
        FROM read_parquet('s3://silver-curated/ventas/**/*.parquet', hive_partitioning=true)
    """).fetchdf()

    df["fecha_dt"] = df["fecha_pedido"].astype(str).str.slice(0, 10)
    df["anio"] = df["anio"].astype(int)
    df["mes"] = df["fecha_pedido"].apply(lambda d: int(str(d)[:7].split("-")[1]))
    df["trimestre"] = ((df["mes"] - 1) // 3 + 1).astype(int)
    df["unidades"] = df["unidades"].astype(int)
    df["precio_unitario"] = df["precio_unitario"].astype(float)
    df["importe_total"] = df["importe_total"].astype(float)

    pg = get_pg_conn()
    cur = pg.cursor()

    cur.execute("""
        DROP TABLE IF EXISTS fact_ventas CASCADE;
        DROP TABLE IF EXISTS dim_producto CASCADE;
        DROP TABLE IF EXISTS dim_tiempo CASCADE;
        DROP TABLE IF EXISTS dim_ubicacion CASCADE;

        CREATE TABLE dim_producto (
            sku VARCHAR(100) PRIMARY KEY,
            producto VARCHAR(255) NOT NULL,
            categoria VARCHAR(100) NOT NULL
        );

        CREATE TABLE dim_tiempo (
            fecha DATE PRIMARY KEY,
            anio INT NOT NULL,
            mes INT NOT NULL,
            trimestre INT NOT NULL
        );

        CREATE TABLE dim_ubicacion (
            ciudad_id SERIAL PRIMARY KEY,
            ciudad VARCHAR(150) UNIQUE NOT NULL
        );

        CREATE TABLE fact_ventas (
            id_pedido VARCHAR(100) PRIMARY KEY,
            fecha DATE NOT NULL REFERENCES dim_tiempo(fecha),
            sku VARCHAR(100) NOT NULL REFERENCES dim_producto(sku),
            ciudad_id INT NOT NULL REFERENCES dim_ubicacion(ciudad_id),
            cliente_hash VARCHAR(128),
            canal_venta VARCHAR(100),
            metodo_pago VARCHAR(100),
            estado VARCHAR(100),
            unidades INT NOT NULL,
            precio_unitario NUMERIC(12, 2) NOT NULL,
            importe_total NUMERIC(14, 2) NOT NULL
        );
    """)

    productos = df[["sku", "producto", "categoria"]].drop_duplicates(subset=["sku"]).values.tolist()
    cur.executemany(
        """
        INSERT INTO dim_producto (sku, producto, categoria)
        VALUES (%s, %s, %s)
        ON CONFLICT (sku) DO UPDATE
        SET producto = EXCLUDED.producto,
            categoria = EXCLUDED.categoria;
        """,
        productos,
    )

    tiempos = df[["fecha_dt", "anio", "mes", "trimestre"]].drop_duplicates(subset=["fecha_dt"]).values.tolist()
    cur.executemany(
        """
        INSERT INTO dim_tiempo (fecha, anio, mes, trimestre)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (fecha) DO NOTHING;
        """,
        tiempos,
    )

    ciudades = [[c] for c in sorted(df["ciudad"].dropna().unique().tolist())]
    cur.executemany(
        """
        INSERT INTO dim_ubicacion (ciudad)
        VALUES (%s)
        ON CONFLICT (ciudad) DO NOTHING;
        """,
        ciudades,
    )

    cur.execute("SELECT ciudad, ciudad_id FROM dim_ubicacion;")
    ciudad_map = dict(cur.fetchall())

    hechos = []
    for row in df.itertuples(index=False):
        cid = ciudad_map[row.ciudad]
        hechos.append((
            row.id_pedido,
            row.fecha_dt,
            row.sku,
            cid,
            row.cliente_hash,
            row.canal_venta,
            row.metodo_pago,
            row.estado,
            row.unidades,
            row.precio_unitario,
            row.importe_total,
        ))

    cur.executemany(
        """
        INSERT INTO fact_ventas (
            id_pedido, fecha, sku, ciudad_id, cliente_hash,
            canal_venta, metodo_pago, estado, unidades, precio_unitario, importe_total
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (id_pedido) DO NOTHING;
        """,
        hechos,
    )

    pg.commit()
    cur.close()
    pg.close()
    print(f"Capa Gold cargada correctamente en PostgreSQL ({len(hechos)} filas en fact_ventas).")


if __name__ == "__main__":
    main()