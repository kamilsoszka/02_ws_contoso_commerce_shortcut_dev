# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1b8cfaa0-9a53-45f8-9c1c-dd0aa4a7c09d",
# META       "default_lakehouse_name": "lh_contoso_commerce",
# META       "default_lakehouse_workspace_id": "71d36168-3a0c-4516-b47f-e0f1a71660bc",
# META       "known_lakehouses": [
# META         {
# META           "id": "1b8cfaa0-9a53-45f8-9c1c-dd0aa4a7c09d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import base64
import json
import time

import sempy.fabric as fabric

LAKEHOUSE_NAME = "lh_contoso_commerce"
SEMANTIC_MODEL_NAME = "02_sm_contoso_commerce"
TARGET_NOTEBOOKS = [
    "02_nb_bronze_ingestion",
    "02_nb_silver_transformation",
    "02_nb_gold_star_schema",
    "02_nb_report_builder",
]

client = fabric.FabricRestClient()
ws_id = fabric.get_workspace_id()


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
print("1. FABRIC WORKSPACE INVENTORY")
print("=" * 80)
ws_info = client.get(f"v1/workspaces/{ws_id}").json()
workspace_name = ws_info.get("displayName", ws_id)
print(f"Workspace: {workspace_name} | Description: {ws_info.get('description')}")

items = client.get(f"v1/workspaces/{ws_id}/items").json().get("value", [])
for it in sorted(items, key=lambda x: (x.get("type", ""), x.get("displayName", ""))):
    print(f"- [{it['type']}] {it['displayName']} (id={it['id']})")

print("\n" + "=" * 80)
print("2. ONELAKE SHORTCUT FILES & LAKEHOUSE DELTA TABLES")
print("=" * 80)
try:
    files = notebookutils.fs.ls("Files/contoso-clean-source")
    print(f"OneLake Shortcut Files/contoso-clean-source ({len(files)} file(s)):")
    for f in sorted(files, key=lambda x: x.name):
        print(f"  - {f.name}: {f.size:,} bytes")
except Exception as exc:
    print(f"Shortcut file listing skipped ({exc})")

try:
    spark_tables = [t.name for t in spark.catalog.listTables()]
    print(f"\nLakehouse Delta Tables ({len(spark_tables)}):")
    for tname in sorted(spark_tables):
        df = spark.table(tname)
        print(f"  - {tname}: {df.count():,} rows, {len(df.columns)} columns")
except Exception as exc:
    print(f"Spark Lakehouse unavailable: {exc}")

print("\n" + "=" * 80)
print("3. SEMANTIC MODEL (DIRECT LAKE & RELATIONSHIPS)")
print("=" * 80)
try:
    parts_df = fabric.list_partitions(dataset=SEMANTIC_MODEL_NAME, workspace=ws_id)
    print("Partitions / Storage Mode:")
    print(parts_df[["Table Name", "Mode", "Source Type"]].drop_duplicates().to_string(index=False))
except Exception as exc:
    print(f"Failed to list partitions: {exc}")

try:
    rel_df = fabric.list_relationships(dataset=SEMANTIC_MODEL_NAME, workspace=ws_id)
    print("\nRelationships:")
    cols = ["From Table", "From Column", "To Table", "To Column", "Multiplicity", "Active"]
    print(rel_df[cols].to_string(index=False))
except Exception as exc:
    print(f"Failed to list relationships: {exc}")

print("\n" + "=" * 80)
print("4. NOTEBOOK DEFINITIONS SUMMARY")
print("=" * 80)
for nb_name in TARGET_NOTEBOOKS:
    nb_item = next(
        (i for i in items if i["displayName"] == nb_name and i["type"] == "Notebook"),
        None,
    )
    if not nb_item:
        print(f"[!] Notebook not found: {nb_name}")
        continue
    defn = fabric_lro_get_definition(
        f"v1/workspaces/{ws_id}/notebooks/{nb_item['id']}/getDefinition?format=ipynb"
    )
    ipynb_part = next(p for p in defn["parts"] if p["path"].endswith(".ipynb"))
    nb_json = json.loads(base64.b64decode(ipynb_part["payload"]).decode("utf-8"))
    code_cells = [c for c in nb_json.get("cells", []) if "".join(c.get("source", [])).strip()]
    print(f"- {nb_name}: {len(code_cells)} active cell(s)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
