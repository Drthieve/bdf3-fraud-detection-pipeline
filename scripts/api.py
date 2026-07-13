from fastapi import FastAPI, HTTPException
import psycopg2
from psycopg2.extras import RealDictCursor

app = FastAPI()

# Config PostgreSQL
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB = "projet"
PG_USER = "postgres"
PG_PASSWORD = "postgres"

def get_db_connection():
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        database=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD
    )
    return conn

@app.get("/client_metrics/{client_id}")
def read_client_metrics(client_id: int):
    conn = get_db_connection()
    cursor = conn.cursor(cursor_factory=RealDictCursor)
    query = "SELECT * FROM client_metrics WHERE client_id = %s"
    cursor.execute(query, (client_id,))
    result = cursor.fetchone()
    cursor.close()
    conn.close()
    
    if result is None:
        raise HTTPException(status_code=404, detail="Client not found")
    
    return result
