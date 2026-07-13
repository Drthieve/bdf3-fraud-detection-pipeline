from elasticsearch import Elasticsearch
import psycopg2

def index_clients():
    es = Elasticsearch("http://localhost:9200")
    conn = psycopg2.connect(dbname="projet", user="postgres", password="postgres", host="localhost")
    cur = conn.cursor()
    cur.execute("SELECT * FROM client_metrics")
    rows = cur.fetchall()
    print(f"Nombre de lignes récupérées: {len(rows)}")

    for row in rows:
        doc = {
            "client_id": row[0],
            "total_transactions": row[1],
            "total_amount": row[2],
            "total_frauds": row[3],
            "avg_transaction_amount": row[4],
            "avg_client_age": row[5],
            "segment_revenu": row[6],
            "segment_fraude": row[7]
        }
        response = es.index(index="client_metrics", id=doc["client_id"], document=doc)
        print(f"Indexé doc {doc['client_id']}, response: {response['result']}")

    cur.close()
    conn.close()


    
    for row in rows:
        doc = {
            "client_id": row[0],
            "total_transactions": row[1],
            "total_amount": row[2],
            "total_frauds": row[3],
            "avg_transaction_amount": row[4],
            "avg_client_age": row[5],
            "segment_revenu": row[6],
            "segment_fraude": row[7]
        }
        es.index(index="client_metrics", id=doc["client_id"], document=doc)

    cur.close()
    conn.close()

if __name__ == "__main__":
    index_clients()
