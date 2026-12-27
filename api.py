from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import psycopg
from psycopg.rows import dict_row

app = FastAPI(title="Taxi Analytics API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173"
    ],
    allow_methods=["GET"],
    allow_headers=["*"]
)

def query(sql):
    with psycopg.connect(
        host="127.0.0.1",
        port=15432,
        dbname="taxi_analytics",
        user="taxi_user",
        row_factory=dict_row
    ) as conn:
        return conn.execute(sql).fetchall()


@app.get("/api/summary")
def summary():
    return query("""
        SELECT COUNT(*) AS total_trips,
               COALESCE(SUM(total_amount), 0) AS total_charges,
               AVG(distance) AS avg_distance
        FROM stream_events
    """)[0]


@app.get("/api/minutes")
def minutes():
    return query("""
        SELECT DATE_TRUNC('minute', pickup_at) AS minute,
               COUNT(*) AS trips,
               SUM(total_amount) AS charges
        FROM stream_events
        GROUP BY minute
        ORDER BY minute
    """)


@app.get("/api/zones")
def zones():
    return query("""
        SELECT zone,
               COUNT(*) AS trips,
               SUM(total_amount) AS charges
        FROM stream_events
        GROUP BY zone
        ORDER BY trips DESC
        LIMIT 10
    """)


@app.get("/api/daily")
def daily():
    return query("""
        SELECT *
        FROM daily_metrics
        ORDER BY pickup_date
    """)
