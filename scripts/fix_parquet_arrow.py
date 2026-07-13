from pathlib import Path

import pyarrow.parquet as pq

import pyarrow as pa
 
# === Fichier à corriger ===

input_path = Path("/Users/kevinchristyras/Desktop/projet_final/bronze/transactions/situation_date=2025-05-23/data.parquet")

output_path = input_path.parent / "data_fixed.parquet"
 
# Lire le fichier original

table = pq.read_table(input_path)
 
# Corriger les colonnes timestamp au format ms

schema = table.schema

new_fields = []
 
for field in schema:

    if pa.types.is_timestamp(field.type) and field.type.unit == "ns":

        # Convertir en timestamp[ms]

        new_field = pa.field(field.name, pa.timestamp("ms"))

    else:

        new_field = field

    new_fields.append(new_field)
 
new_schema = pa.schema(new_fields)

# Appliquer le nouveau schéma aux données (cast sans pandas)

new_table = table.cast(new_schema)
 
# Écrire le fichier corrigé

pq.write_table(new_table, output_path)

print(f"✅ Fichier corrigé enregistré : {output_path}")

 