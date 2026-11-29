# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import base64
import json
import time
import sempy.fabric as fabric

WORKSPACE_NAME = "02_ws_contoso_commerce_shortcut_dev"
LAKEHOUSE_NAME = "lh_contoso_commerce"
SEMANTIC_MODEL_NAME = "02_sm_contoso_commerce"
TARGET_NOTEBOOKS = [
    "02_nb_bronze_ingestion",
    "02_nb_silver_transformation",
    "02_nb_gold_star_schema",
]

client = fabric.FabricRestClient()
ws_id = fabric.resolve_workspace_id(WORKSPACE_NAME)


def fabric_lro_get_definition(url: str) -> dict:
    resp = client.post(url)
    if resp.status_code == 200:
        return resp.json()["definition"]
    if resp.status_code == 202:
        op_url = resp.headers["Location"].replace("https://api.fabric.microsoft.com/", "")
        retry_after = int(resp.headers.get("Retry-After", "2"))
        while True:
            time.sleep(max(retry_after, 2))
            st = client.get(op_url)
            data = st.json()
            state = data.get("status")
            if state == "Succeeded":
                res_url = st.headers.get("Location", op_url + "/result").replace(
                    "https://api.fabric.microsoft.com/", ""
                )
                return client.get(res_url).json()["definition"]
            if state in ("Failed", "Cancelled"):
                raise RuntimeError(f"LRO failed: {data}")
    raise RuntimeError(f"HTTP {resp.status_code}: {resp.text}")


print("=" * 80)
print("1. ARTEFAKTY W WORKSPACE")
print("=" * 80)
ws_info = client.get(f"v1/workspaces/{ws_id}").json()
print(f"Workspace: {ws_info.get('displayName')} | Opis: {ws_info.get('description')}")

items = client.get(f"v1/workspaces/{ws_id}/items").json().get("value", [])
for it in sorted(items, key=lambda x: (x.get("type", ""), x.get("displayName", ""))):
    print(f"- [{it['type']}] {it['displayName']} (id={it['id']}) | {it.get('description', '')}")

print("\n" + "=" * 80)
print("2. ONELAKE SHORTCUTS & TABELE LAKEHOUSE")
print("=" * 80)
lh_item = next((i for i in items if i["displayName"] == LAKEHOUSE_NAME and i["type"] == "Lakehouse"), None)
if lh_item:
    lh_id = lh_item["id"]
    try:
        shortcuts = client.get(f"v1/workspaces/{ws_id}/items/{lh_id}/shortcuts").json().get("value", [])
        print("Shortcuts:")
        for sc in shortcuts:
            print(f"  - path={sc.get('path')}, name={sc.get('name')}, target_keys={list(sc.get('target', {}).keys())}")
    except Exception as e:
        print(f"Nie udało się pobrać shortcuts: {e}")

    try:
        tbls_api = client.get(f"v1/workspaces/{ws_id}/lakehouses/{lh_id}/tables").json().get("data", [])
        print(f"Tabele Delta z API ({len(tbls_api)}):")
        for t in tbls_api:
            print(f"  - {t.get('name')} (type={t.get('type')}, format={t.get('format')})")
    except Exception as e:
        print(f"Nie udało się pobrać tabel z API: {e}")

try:
    spark_tables = [t.name for t in spark.catalog.listTables()]
    print(f"Liczba wierszy (Spark, {len(spark_tables)} tabel):")
    for tname in sorted(spark_tables):
        try:
            cnt = spark.table(tname).count()
            cols_n = len(spark.table(tname).columns)
            print(f"  - {tname}: {cnt:,} wierszy, {cols_n} kolumn")
        except Exception as te:
            print(f"  - {tname}: błąd odczytu ({te})")
except Exception as e:
    print(f"Spark Lakehouse niedostępny (brak podpiętego Lakehouse do tego notebooka): {e}")

print("\n" + "=" * 80)
print("3. MODEL SEMANTYCZNY (TRYB I RELACJE)")
print("=" * 80)
try:
    parts_df = fabric.list_partitions(dataset=SEMANTIC_MODEL_NAME, workspace=WORKSPACE_NAME)
    print("Partycje / Storage Mode:")
    print(parts_df[["Table Name", "Mode", "Source Type"]].drop_duplicates().to_string(index=False))
except Exception as e:
    print(f"Błąd list_partitions: {e}")

try:
    rel_df = fabric.list_relationships(dataset=SEMANTIC_MODEL_NAME, workspace=WORKSPACE_NAME)
    print("\nRelacje:")
    print(rel_df[["From Table", "From Column", "To Table", "To Column", "Multiplicity", "Active"]].to_string(index=False))
except Exception as e:
    print(f"Błąd list_relationships: {e}")

print("\n" + "=" * 80)
print("4. ZAWARTOŚĆ NOTEBOOKÓW ETL")
print("=" * 80)
for nb_name in TARGET_NOTEBOOKS:
    nb_item = next((i for i in items if i["displayName"] == nb_name and i["type"] == "Notebook"), None)
    if not nb_item:
        print(f"\n[!] Nie znaleziono notebooka: {nb_name}")
        continue
    print(f"\n{'#' * 80}")
    print(f"NOTEBOOK: {nb_name}")
    print(f"{'#' * 80}")
    defn = fabric_lro_get_definition(
        f"v1/workspaces/{ws_id}/notebooks/{nb_item['id']}/getDefinition?format=ipynb"
    )
    ipynb_part = next(p for p in defn["parts"] if p["path"].endswith(".ipynb"))
    nb_json = json.loads(base64.b64decode(ipynb_part["payload"]).decode("utf-8"))
    for idx, cell in enumerate(nb_json.get("cells", []), start=1):
        ctype = cell.get("cell_type")
        src = "".join(cell.get("source", [])).strip()
        if not src:
            continue
        print(f"\n--- [{nb_name}] Cell {idx} ({ctype}) ---")
        print(src)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
