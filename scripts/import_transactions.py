import pandas as pd
from sqlalchemy import create_engine

engine = create_engine('postgresql://postgres:postgres@localhost:5432/projet_final_db')

chunksize = 100000  # Traite 100k lignes par fois

csv_file = 'data/transactions_data.csv'

def clean_amount(x):
    if isinstance(x, str):
        return float(x.replace('$', '').replace(',', ''))
    return x

for chunk in pd.read_csv(csv_file, chunksize=chunksize, parse_dates=['date']):
    chunk['amount'] = chunk['amount'].apply(clean_amount)
    chunk.to_sql('transactions', engine, if_exists='append', index=False)
    print(f'Inséré chunk de {len(chunk)} lignes')
