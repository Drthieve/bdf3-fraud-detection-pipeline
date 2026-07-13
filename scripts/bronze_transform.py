import os
import json
import csv
from pathlib import Path
from datetime import datetime, date
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import logging

# Logger configuration
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("BronzeTransform")

# Répertoires
ROOT_DIR = Path(__file__).parent.parent
DATA_DIR = ROOT_DIR / 'data'
BRONZE_DIR = ROOT_DIR / 'bronze'
SITUATION_DATE = date.today()


class BronzeProcessor:
    def __init__(self, data_dir, output_dir, situation_date):
        self.data_dir = data_dir
        self.output_dir = output_dir
        self.situation_date = situation_date

    def process_cards(self):
        logger.info("📦 Processing cards_data.csv...")
        input_path = self.data_dir / 'cards_data.csv'
        output_dir = self.output_dir / 'cards' / f'situation_date={self.situation_date}'
        output_dir.mkdir(parents=True, exist_ok=True)

        df = pd.read_csv(input_path)
        df['credit_limit'] = df['credit_limit'].replace(r'[\$,]', '', regex=True).astype(float)
        df['situation_date'] = pd.to_datetime(self.situation_date)

        df.to_parquet(output_dir / 'cards_data.parquet', index=False, engine='pyarrow', compression='snappy', coerce_timestamps="us")
        logger.info(f"✅ Saved cards data to {output_dir}")

    def process_fraud_labels(self):
        logger.info("📦 Processing train_fraud_labels.json...")
        input_path = self.data_dir / 'train_fraud_labels.json'
        output_dir = self.output_dir / 'fraud_labels' / f'situation_date={self.situation_date}'
        output_dir.mkdir(parents=True, exist_ok=True)

        with open(input_path) as f:
            data = json.load(f)

        # Correction : les labels sont les chaînes "Yes"/"No" — bool(v) donnait True partout
        rows = [{'id': int(k), 'is_fraud': v == 'Yes', 'situation_date': self.situation_date} for k, v in data['target'].items()]
        table = pa.Table.from_pylist(rows, schema=pa.schema([
            ('id', pa.int64()),
            ('is_fraud', pa.bool_()),
            ('situation_date', pa.date32())
        ]))

        pq.write_table(table, output_dir / 'train_fraud_labels.parquet', compression='snappy', coerce_timestamps='us')
        logger.info(f"✅ Saved fraud labels to {output_dir}")

    def process_mcc(self):
        logger.info("📦 Processing mcc_codes.json...")
        input_path = self.data_dir / 'mcc_codes.json'
        output_dir = self.output_dir / 'mcc' / f'situation_date={self.situation_date}'
        output_dir.mkdir(parents=True, exist_ok=True)

        with open(input_path) as f:
            data = json.load(f)

        rows = [{'mcc': k, 'description': v, 'situation_date': self.situation_date} for k, v in data.items()]
        table = pa.Table.from_pylist(rows, schema=pa.schema([
            ('mcc', pa.string()),
            ('description', pa.string()),
            ('situation_date', pa.date32())
        ]))

        pq.write_table(table, output_dir / 'mcc_data.parquet', compression='snappy')
        logger.info(f"✅ Saved MCC data to {output_dir}")

    def process_users(self):
        logger.info("📦 Processing users_data.csv...")
        input_path = self.data_dir / 'users_data.csv'
        output_dir = self.output_dir / 'users' / f'situation_date={self.situation_date}'
        output_dir.mkdir(parents=True, exist_ok=True)

        rows = []
        with open(input_path, newline='') as f:
            reader = csv.DictReader(f)
            for row in reader:
                row['client_id'] = int(row['id']) if row['id'] else None
                row['age'] = int(row['current_age']) if row['current_age'] else None
                row['gender'] = row['gender']
                row['per_capita_income'] = float(row['per_capita_income'].replace('$', '').replace(',', ''))
                row['yearly_income'] = float(row['yearly_income'].replace('$', '').replace(',', ''))
                row['total_debt'] = float(row['total_debt'].replace('$', '').replace(',', ''))
                row['situation_date'] = self.situation_date

                rows.append({
                    'client_id': row['client_id'],
                    'age': row['age'],
                    'gender': row['gender'],
                    'per_capita_income': row['per_capita_income'],
                    'yearly_income': row['yearly_income'],
                    'total_debt': row['total_debt'],
                    'situation_date': row['situation_date']
                })

        table = pa.Table.from_pylist(rows, schema=pa.schema([
            ('client_id', pa.int64()),
            ('age', pa.int32()),
            ('gender', pa.string()),
            ('per_capita_income', pa.float64()),
            ('yearly_income', pa.float64()),
            ('total_debt', pa.float64()),
            ('situation_date', pa.date32())
        ]))

        pq.write_table(table, output_dir / 'users_data.parquet', compression='snappy')
        logger.info(f"✅ Saved user data to {output_dir}")

    def process_transactions(self):
        logger.info("📦 Processing transactions_data.csv...")
        input_path = self.data_dir / 'transactions_data.csv'
        df = pd.read_csv(input_path, parse_dates=['date'])
        df['amount'] = df['amount'].replace(r'[\$,]', '', regex=True).astype(float)

        first_date = date(2025, 5, 20)
        df_first = df.iloc[:6_000_000].copy()
        df_first['situation_date'] = first_date
        self.save_partition(df_first, self.output_dir / 'transactions', first_date)

        df_full = df  # copie évitée : df n'est plus utilisé ensuite (limite la RAM sur 13M lignes)
        df_full['situation_date'] = self.situation_date
        self.save_partition(df_full, self.output_dir / 'transactions', self.situation_date)

    def save_partition(self, df, base_dir, partition_val):
        output_dir = base_dir / f"situation_date={partition_val}"
        output_dir.mkdir(parents=True, exist_ok=True)
        file_path = output_dir / 'data.parquet'
        if file_path.exists():
            file_path.unlink()
        df.to_parquet(file_path, index=False, engine='pyarrow', compression='snappy',coerce_timestamps="us")
        logger.info(f"✅ Saved {len(df)} rows to {file_path}")


if __name__ == "__main__":
    logger.info(f"🟤 Starting Bronze Layer Transformation – {SITUATION_DATE}")
    processor = BronzeProcessor(DATA_DIR, BRONZE_DIR, SITUATION_DATE)
    processor.process_cards()
    processor.process_fraud_labels()
    processor.process_mcc()
    processor.process_users()
    processor.process_transactions()
    logger.info("🎉 All Bronze data processed successfully.")
