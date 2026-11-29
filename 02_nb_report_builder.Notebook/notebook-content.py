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


import requests

# --------------------------------------------------
# Fabric REST API - connection test
# --------------------------------------------------

WORKSPACE_ID = "71d36168-3a0c-4516-b47f-e0f1a71660bc"

# Obtain Microsoft Entra access token from Fabric
token = notebookutils.credentials.getToken("pbi")

# Prepare API headers
headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

# Test API connection by retrieving workspace metadata
url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}"

response = requests.get(url, headers=headers)

print("HTTP status:", response.status_code)

if response.status_code == 200:
    workspace = response.json()

    print("\nREST API connection successful!")
    print("Workspace name:", workspace.get("displayName"))
    print("Workspace ID:", workspace.get("id"))
    print("Workspace type:", workspace.get("type"))

else:
    print("\nREST API request failed.")
    print("Response:", response.text[:1000])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# --------------------------------------------------
# Fabric REST API - list reports in workspace
# --------------------------------------------------

reports_url = (
    f"https://api.fabric.microsoft.com/v1/"
    f"workspaces/{WORKSPACE_ID}/reports"
)

response = requests.get(reports_url, headers=headers)

print("HTTP status:", response.status_code)

if response.status_code == 200:

    reports_data = response.json()

    print("\nReports in workspace:")
    print("-" * 80)

    for report in reports_data.get("value", []):

        print("Name:", report.get("displayName"))
        print("Report ID:", report.get("id"))
        print("Type:", report.get("type"))
        print("-" * 80)

else:

    print("API request failed:")
    print(response.text[:1000])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# --------------------------------------------------
# Fabric REST API - get report definition
# --------------------------------------------------

REPORT_ID = "7b6bfb1a-87b1-4045-b604-ec38704f1dc9"

definition_url = (
    f"https://api.fabric.microsoft.com/v1/workspaces/"
    f"{WORKSPACE_ID}/reports/{REPORT_ID}/getDefinition"
)

response = requests.post(
    definition_url,
    headers=headers
)

print("HTTP status:", response.status_code)

if response.status_code == 200:

    report_definition = response.json()

    parts = report_definition.get("definition", {}).get("parts", [])

    print("\nDefinition retrieved successfully!")
    print("Number of definition parts:", len(parts))

    for part in parts:
        print(
            "Path:",
            part.get("path"),
            "| Payload type:",
            part.get("payloadType")
        )

elif response.status_code == 202:

    print("Definition retrieval accepted (long-running operation).")
    print("Operation location:", response.headers.get("Location"))
    print("Retry after:", response.headers.get("Retry-After"))

else:

    print("API request failed:")
    print(response.text[:2000])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# --------------------------------------------------
# Fabric REST API - poll report definition operation
# --------------------------------------------------

import time

operation_url = (
    "https://wabi-west-europe-d-primary-redirect.analysis.windows.net"
    "/v1/operations/a1609a05-4ebd-4cf6-89a1-8bf0d62fa156"
)

retry_after = 20
max_attempts = 15

for attempt in range(1, max_attempts + 1):

    print(f"Polling attempt {attempt}/{max_attempts}...")

    time.sleep(retry_after)

    operation_response = requests.get(
        operation_url,
        headers=headers
    )

    print("HTTP status:", operation_response.status_code)

    if operation_response.status_code != 200:
        print(operation_response.text[:1000])
        break

    operation_status = operation_response.json()

    print("Status:", operation_status.get("status"))
    print("Progress:", operation_status.get("percentComplete"))

    status = operation_status.get("status")

    if status == "Succeeded":
        print("\nOperation completed successfully!")
        break

    elif status == "Failed":
        print("\nOperation failed!")
        print(operation_status.get("error"))
        break

    retry_after = int(
        operation_response.headers.get("Retry-After", 20)
    )

else:
    print("\nPolling limit reached. Operation may still be running.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# --------------------------------------------------
# Fabric REST API - retrieve completed report definition
# --------------------------------------------------

import base64

result_url = operation_url.rstrip("/") + "/result"

result_response = requests.get(
    result_url,
    headers=headers
)

print("HTTP status:", result_response.status_code)

if result_response.status_code == 200:

    report_result = result_response.json()

    report_parts = (
        report_result.get("definition", {}).get("parts", [])
    )

    print("\nDefinition retrieved!")
    print("Number of parts:", len(report_parts))

    print("\nFiles in report definition:")
    print("-" * 80)

    for part in report_parts:

        print(
            "Path:", part.get("path"),
            "| Type:", part.get("payloadType")
        )

else:

    print("Failed to retrieve result:")
    print(result_response.text[:2000])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64

decoded_report_parts = {}

for part in report_parts:
    path = part.get("path")
    payload = part.get("payload")
    payload_type = part.get("payloadType")

    if payload and payload_type == "InlineBase64":
        decoded_bytes = base64.b64decode(payload)
        decoded_text = decoded_bytes.decode("utf-8", errors="replace")
        decoded_report_parts[path] = decoded_text

print(f"Decoded parts: {len(decoded_report_parts)}")
print("Done.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

def parse_json_part(path):
    content = decoded_report_parts.get(path)
    if content is None:
        return None
    try:
        return json.loads(content)
    except Exception as e:
        print(f"JSON error in {path}: {e}")
        return None

# Report binding
print("=== definition.pbir ===")
print(decoded_report_parts.get("definition.pbir", "Not found"))

# Report metadata
print("\n=== report.json ===")
print(json.dumps(
    parse_json_part("definition/report.json"),
    indent=2,
    ensure_ascii=False
))

# Pages
print("\n=== pages.json ===")
print(json.dumps(
    parse_json_part("definition/pages/pages.json"),
    indent=2,
    ensure_ascii=False
))

# Visual inventory
print("\n=== VISUAL INVENTORY ===")

for path in decoded_report_parts:
    if "/visuals/" in path and path.endswith("/visual.json"):
        visual = parse_json_part(path)
        if visual is not None:
            visual_type = visual.get("visual", {}).get("visualType", "unknown")
            visual_name = visual.get("name", "unknown")
            print(f"\nFile: {path}")
            print(f"Name: {visual_name}")
            print(f"Type: {visual_type}")
            print(json.dumps(visual, indent=2, ensure_ascii=False)[:3000])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

print("=== VISUALS: COMPACT AUDIT ===")

for path, content in decoded_report_parts.items():
    if "/visuals/" not in path or not path.endswith("/visual.json"):
        continue

    v = json.loads(content)
    visual = v.get("visual", {})
    query_state = visual.get("query", {}).get("queryState", {})
    pos = v.get("position", {})

    print("\n---", v.get("name"), "---")
    print("Type:", visual.get("visualType"))
    print("Position:", pos)

    for bucket, data in query_state.items():
        for projection in data.get("projections", []):
            field = projection.get("field", {})
            if "Column" in field:
                entity = field["Column"]["Expression"]["SourceRef"].get("Entity")
                prop = field["Column"].get("Property")
                print(f"{bucket}: COLUMN {entity}.{prop}")
            elif "Measure" in field:
                entity = field["Measure"]["Expression"]["SourceRef"].get("Entity")
                prop = field["Measure"].get("Property")
                print(f"{bucket}: MEASURE {entity}.{prop}")

    sort = visual.get("query", {}).get("sortDefinition", {})
    if sort:
        print("Sort:", json.dumps(sort, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

# Page configuration
page_path = "definition/pages/2460d1c4546e48a16067/page.json"

print("=== PAGE CONFIG ===")
print(decoded_report_parts.get(page_path, "Page file not found"))

# Textbox content and configuration
print("\n=== TEXTBOXES ===")

for path, content in decoded_report_parts.items():
    if "/visuals/" not in path or not path.endswith("/visual.json"):
        continue

    v = json.loads(content)
    visual = v.get("visual", {})

    if visual.get("visualType") == "textbox":
        print("\n---", v.get("name"), "---")
        print(json.dumps(v, indent=2, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Report ID:", REPORT_ID)
print("Workspace ID:", WORKSPACE_ID)
print("Definition parts:", len(decoded_report_parts))
print("Semantic model:", "02_sm_contoso_commerce")
print("Ready to modify existing report")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import base64
import requests
import time

# ==========================================
# 1. EXISTING VISUAL IDS
# ==========================================

page_id = "2460d1c4546e48a16067"
base = f"definition/pages/{page_id}/visuals/"

# ==========================================
# 2. NEW LAYOUT
# ==========================================

new_positions = {
    # Main chart: Units Sold
    "8ebc77df424ac89fd800": {
        "x": 20, "y": 120, "z": 10000,
        "width": 920, "height": 590, "tabOrder": 0
    },

    # Margin
    "d5e476931469e77fb909": {
        "x": 970, "y": 120, "z": 9000,
        "width": 930, "height": 285, "tabOrder": 1
    },

    # Total Cost
    "fea0bc26b480ba0f062b": {
        "x": 970, "y": 425, "z": 8000,
        "width": 450, "height": 285, "tabOrder": 2
    },

    # Net Sales
    "c798e183fcb375d771cb": {
        "x": 1450, "y": 425, "z": 7000,
        "width": 450, "height": 285, "tabOrder": 3
    },

    # Narrative / generated text visual
    "4d46bfdbea22a31271af": {
        "x": 20, "y": 730, "z": 11000,
        "width": 920, "height": 320, "tabOrder": 4
    },

    # KPI cards
    "a248f18e8f7d85f9c4d8": {
        "x": 970, "y": 20, "z": 15000,
        "width": 220, "height": 75, "tabOrder": 5
    },
    "72894d7042a05e29e477": {
        "x": 1200, "y": 20, "z": 14000,
        "width": 220, "height": 75, "tabOrder": 6
    },
    "85a63a62d95430859f7c": {
        "x": 1430, "y": 20, "z": 13000,
        "width": 220, "height": 75, "tabOrder": 7
    },
    "526e90bf1ddd9cff4843": {
        "x": 1660, "y": 20, "z": 12000,
        "width": 240, "height": 75, "tabOrder": 8
    },

    # Background shapes
    "411f9cf66e15f956c6db": {
        "x": 10, "y": 110, "z": 100,
        "width": 950, "height": 950, "tabOrder": -1
    },
    "7a2bbf34e57f00869274": {
        "x": 960, "y": 110, "z": 200,
        "width": 950, "height": 300, "tabOrder": -2
    },
    "34db1535e2b029d5799a": {
        "x": 960, "y": 415, "z": 300,
        "width": 465, "height": 645, "tabOrder": -3
    },
    "b43a955b0dfce2fae940": {
        "x": 1435, "y": 415, "z": 400,
        "width": 475, "height": 645, "tabOrder": -4
    },

    # Header text
    "052b49a0c67965d34f70": {
        "x": 20, "y": 12, "z": 20000,
        "width": 500, "height": 42, "tabOrder": 100
    },
    "fc0ec879bbb1f63fd263": {
        "x": 20, "y": 55, "z": 19000,
        "width": 600, "height": 40, "tabOrder": 99
    },

    # Top strip background
    "5540b9270ea4a2ae0a0b": {
        "x": 10, "y": 5, "z": 0,
        "width": 1900, "height": 100, "tabOrder": -10
    }
}

# ==========================================
# 3. MODIFY EXISTING PBIR PARTS
# ==========================================

modified_parts = {}

for path, content in decoded_report_parts.items():

    if "/visuals/" not in path or not path.endswith("/visual.json"):
        continue

    visual_json = json.loads(content)
    visual_id = visual_json.get("name")

    if visual_id in new_positions:
        visual_json["position"] = new_positions[visual_id]
        modified_parts[path] = json.dumps(
            visual_json, ensure_ascii=False
        )

print("Visuals repositioned:", len(modified_parts))

# ==========================================
# 4. BUILD UPDATED DEFINITION
# ==========================================

updated_report_parts = []

for part in report_parts:
    path = part["path"]

    if path in modified_parts:
        new_payload = base64.b64encode(
            modified_parts[path].encode("utf-8")
        ).decode("utf-8")

        updated_report_parts.append({
            "path": path,
            "payload": new_payload,
            "payloadType": "InlineBase64"
        })
    else:
        updated_report_parts.append(part)

# ==========================================
# 5. SEND UPDATE TO FABRIC
# ==========================================

url = (
    f"https://api.fabric.microsoft.com/v1/workspaces/"
    f"{WORKSPACE_ID}/reports/{REPORT_ID}/updateDefinition"
)

response = requests.post(
    url,
    headers=headers,
    json={"definition": {"parts": updated_report_parts}}
)

print("HTTP status:", response.status_code)
print("Response:", response.text[:3000])

if response.status_code == 200:
    print("Definition updated successfully.")

elif response.status_code == 202:
    operation_url = response.headers.get("Location")
    retry_after = int(response.headers.get("Retry-After", 10))

    print("Fabric accepted the update.")
    print("Operation:", operation_url)

    while operation_url:
        time.sleep(retry_after)

        status_response = requests.get(
            operation_url,
            headers=headers
        )

        status_response.raise_for_status()
        status_data = status_response.json()

        status = status_data.get("status")
        print("Operation status:", status)

        if status == "Succeeded":
            print("REPORT UPDATED SUCCESSFULLY!")
            break

        if status in ["Failed", "Cancelled"]:
            print("Operation failed:", status_data)
            break

        retry_after = int(
            status_response.headers.get("Retry-After", 10)
        )

else:
    print("Update failed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
import requests

operation_url = "https://wabi-west-europe-d-primary-redirect.analysis.windows.net/v1/operations/747d1732-ea41-416d-a588-da153f09ff1b"

while True:
    r = requests.get(operation_url, headers=headers)
    r.raise_for_status()
    result = r.json()

    print("Status:", result.get("status"))

    if result.get("status") == "Succeeded":
        print("✅ Report definition updated!")
        break

    if result.get("status") in ("Failed", "Cancelled"):
        print(result)
        break

    time.sleep(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

chart_ids = [
    "8ebc77df424ac89fd800",
    "d5e476931469e77fb909",
    "fea0bc26b480ba0f062b",
    "c798e183fcb375d771cb"
]

for path, content in decoded_report_parts.items():
    if "/visuals/" not in path or not path.endswith("/visual.json"):
        continue

    v = json.loads(content)
    if v.get("name") in chart_ids:
        print("\n" + "="*80)
        print("VISUAL:", v.get("name"))
        print("="*80)
        print(json.dumps(v, indent=2, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import base64
import requests
import time

chart_ids = {
    "8ebc77df424ac89fd800",
    "d5e476931469e77fb909",
    "fea0bc26b480ba0f062b",
    "c798e183fcb375d771cb"
}

modified_parts = {}

for path, content in decoded_report_parts.items():
    if "/visuals/" not in path or not path.endswith("/visual.json"):
        continue

    v = json.loads(content)
    if v.get("name") not in chart_ids:
        continue

    v["visual"]["query"]["sortDefinition"] = {
        "sort": [{
            "field": {
                "Column": {
                    "Expression": {
                        "SourceRef": {"Entity": "gold_dim_date"}
                    },
                    "Property": "yearquarter"
                }
            },
            "direction": "Ascending"
        }]
    }

    modified_parts[path] = json.dumps(v, ensure_ascii=False)

updated_report_parts = []
for part in report_parts:
    path = part["path"]
    if path in modified_parts:
        payload = base64.b64encode(
            modified_parts[path].encode("utf-8")
        ).decode("utf-8")
        updated_report_parts.append({
            "path": path,
            "payload": payload,
            "payloadType": "InlineBase64"
        })
    else:
        updated_report_parts.append(part)

url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/updateDefinition"

r = requests.post(url, headers=headers, json={
    "definition": {"parts": updated_report_parts}
})

print("HTTP:", r.status_code)
print(r.text[:2000])

if r.status_code == 202:
    operation_url = r.headers.get("Location")
    retry_after = int(r.headers.get("Retry-After", 10))

    while operation_url:
        time.sleep(retry_after)
        s = requests.get(operation_url, headers=headers)
        s.raise_for_status()
        data = s.json()
        status = data.get("status")
        print("Status:", status)

        if status == "Succeeded":
            print("✅ Chronological sorting applied!")
            break
        if status in ["Failed", "Cancelled"]:
            print(data)
            break

        retry_after = int(s.headers.get("Retry-After", 10))

elif r.status_code == 200:
    print("✅ Chronological sorting applied!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import base64
import requests
import time

chart_ids = {
    "8ebc77df424ac89fd800",
    "d5e476931469e77fb909",
    "fea0bc26b480ba0f062b",
    "c798e183fcb375d771cb"
}

modified_parts = {}

for path, content in decoded_report_parts.items():
    if "/visuals/" not in path or not path.endswith("/visual.json"):
        continue

    v = json.loads(content)

    if v.get("name") not in chart_ids:
        continue

    objects = v.setdefault("visual", {}).setdefault("objects", {})
    data_points = objects.setdefault("dataPoint", [{}])

    if not data_points:
        data_points.append({})

    props = data_points[0].setdefault("properties", {})
    props["fill"] = {
        "solid": {
            "color": {
                "expr": {
                    "Literal": {
                        "Value": "'#1473E6'"
                    }
                }
            }
        }
    }

    modified_parts[path] = json.dumps(v, ensure_ascii=False)

updated_report_parts = []

for part in report_parts:
    path = part["path"]

    if path in modified_parts:
        payload = base64.b64encode(
            modified_parts[path].encode("utf-8")
        ).decode("utf-8")

        updated_report_parts.append({
            "path": path,
            "payload": payload,
            "payloadType": "InlineBase64"
        })
    else:
        updated_report_parts.append(part)

url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/updateDefinition"

r = requests.post(url, headers=headers, json={
    "definition": {"parts": updated_report_parts}
})

print("HTTP:", r.status_code)
print(r.text[:2000])

if r.status_code == 202:
    operation_url = r.headers.get("Location")
    retry_after = int(r.headers.get("Retry-After", 10))

    while operation_url:
        time.sleep(retry_after)
        s = requests.get(operation_url, headers=headers)
        s.raise_for_status()
        data = s.json()
        status = data.get("status")
        print("Status:", status)

        if status == "Succeeded":
            print("✅ Chart colors updated!")
            break

        if status in ["Failed", "Cancelled"]:
            print(data)
            break

        retry_after = int(s.headers.get("Retry-After", 10))

elif r.status_code == 200:
    print("✅ Chart colors updated!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
import time

url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/getDefinition"

r = requests.post(url, headers=headers)
print("HTTP:", r.status_code)

if r.status_code == 202:
    operation_url = r.headers.get("Location")
    retry_after = int(r.headers.get("Retry-After", 10))

    while operation_url:
        time.sleep(retry_after)
        s = requests.get(operation_url, headers=headers)
        s.raise_for_status()
        data = s.json()

        status = data.get("status")
        print("Status:", status)

        if status == "Succeeded":
            result_url = operation_url + "/result"
            result_response = requests.get(result_url, headers=headers)
            result_response.raise_for_status()
            definition_data = result_response.json()

            report_parts = definition_data["definition"]["parts"]
            print("Fresh definition parts:", len(report_parts))
            break

        if status in ["Failed", "Cancelled"]:
            print(data)
            break

        retry_after = int(s.headers.get("Retry-After", 10))

elif r.status_code == 200:
    definition_data = r.json()
    report_parts = definition_data["definition"]["parts"]
    print("Fresh definition parts:", len(report_parts))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import base64
import requests
import time

chart_ids = {
    "8ebc77df424ac89fd800",
    "d5e476931469e77fb909",
    "fea0bc26b480ba0f062b",
    "c798e183fcb375d771cb"
}

# Dekodowanie świeżej definicji, pobranej właśnie z Fabric
decoded_fresh = {}

for part in report_parts:
    if part.get("payloadType") == "InlineBase64":
        decoded_fresh[part["path"]] = base64.b64decode(
            part["payload"]
        ).decode("utf-8")

modified_parts = {}

# Jednoczesna zmiana koloru i sortowania 4 wykresów
for path, content in decoded_fresh.items():
    if not path.endswith("/visual.json"):
        continue

    v = json.loads(content)

    if v.get("name") not in chart_ids:
        continue

    visual = v.setdefault("visual", {})

    # Jeden kolor dla wszystkich wykresów
    objects = visual.setdefault("objects", {})
    data_point = objects.setdefault("dataPoint", [{}])

    if not data_point:
        data_point.append({})

    data_point[0].setdefault("properties", {})["fill"] = {
        "solid": {
            "color": {
                "expr": {
                    "Literal": {
                        "Value": "'#1473E6'"
                    }
                }
            }
        }
    }

    # Sortowanie chronologiczne
    visual.setdefault("query", {})["sortDefinition"] = {
        "sort": [{
            "field": {
                "Column": {
                    "Expression": {
                        "SourceRef": {
                            "Entity": "gold_dim_date"
                        }
                    },
                    "Property": "yearquarter"
                }
            },
            "direction": "Ascending"
        }]
    }

    modified_parts[path] = json.dumps(v, ensure_ascii=False)

print("Charts modified:", len(modified_parts))

# Zbudowanie pełnej definicji na podstawie świeżych danych
updated_report_parts = []

for part in report_parts:
    path = part["path"]

    if path in modified_parts:
        payload = base64.b64encode(
            modified_parts[path].encode("utf-8")
        ).decode("utf-8")

        updated_report_parts.append({
            "path": path,
            "payload": payload,
            "payloadType": "InlineBase64"
        })
    else:
        updated_report_parts.append(part)

# Wysłanie jednej aktualizacji
url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/updateDefinition"

r = requests.post(url, headers=headers, json={
    "definition": {"parts": updated_report_parts}
})

print("HTTP:", r.status_code)
print(r.text[:1000])

if r.status_code == 202:
    operation_url = r.headers.get("Location")
    retry_after = int(r.headers.get("Retry-After", 10))

    while operation_url:
        time.sleep(retry_after)
        s = requests.get(operation_url, headers=headers)
        s.raise_for_status()
        data = s.json()
        status = data.get("status")
        print("Status:", status)

        if status == "Succeeded":
            print("✅ Both changes applied.")
            break

        if status in ["Failed", "Cancelled"]:
            print("❌ Operation failed:", data)
            break

        retry_after = int(s.headers.get("Retry-After", 10))

elif r.status_code == 200:
    print("✅ Both changes applied.")
else:
    print("❌ Update rejected:", r.text)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import sempy.fabric as fabric

dataset = "02_sm_contoso_commerce"
workspace = "02_ws_contoso_commerce_shortcut_dev"

print("=== TABELE I KOLUMNY ===")
cols = fabric.list_columns(dataset=dataset, workspace=workspace)
print(cols[['Table Name', 'Column Name', 'Data Type']].to_string(index=False))

print("\n=== MIARY ===")
measures = fabric.list_measures(dataset=dataset, workspace=workspace)
print(measures[['Table Name', 'Measure Name', 'Measure Expression']].to_string(index=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import time
import uuid
import sempy.fabric as fabric

# ==============================================================================
# 1. KONFIGURACJA
# ==============================================================================
WORKSPACE_NAME = "02_ws_contoso_commerce_shortcut_dev"
SEMANTIC_MODEL_NAME = "02_sm_contoso_commerce"
REPORT_NAME = "02_rp_contoso_commerce_executive"
REPORT_DESCRIPTION = "Modern 3-page Executive Analytics Report generated via Fabric Notebook (PBIR)."

client = fabric.FabricRestClient()

ws_id = fabric.resolve_workspace_id(WORKSPACE_NAME)
model_id = fabric.resolve_item_id(
    SEMANTIC_MODEL_NAME, type="SemanticModel", workspace=WORKSPACE_NAME
)

print(f"Workspace ID:      {ws_id}")
print(f"Semantic Model ID: {model_id}")


# ==============================================================================
# 2. HELPERY PBIR I FABRIC REST API
# ==============================================================================
def uid(prefix: str = "v") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def b64_json(obj: dict) -> str:
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return base64.b64encode(raw).decode("utf-8")


def col_ref(entity: str, prop: str) -> dict:
    return {
        "field": {
            "Column": {
                "Expression": {"SourceRef": {"Entity": entity}},
                "Property": prop,
            }
        },
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }


def meas_ref(entity: str, prop: str) -> dict:
    return {
        "field": {
            "Measure": {
                "Expression": {"SourceRef": {"Entity": entity}},
                "Property": prop,
            }
        },
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }


def lit(val: str) -> dict:
    return {"expr": {"Literal": {"Value": val}}}


def solid_color(hex_code: str) -> dict:
    return {"solid": {"color": lit(f"'{hex_code}'")}}


def make_topn_filter(
    entity: str, col: str, measure_entity: str, measure_prop: str, top_n: int = 5
) -> dict:
    return {
        "filters": [
            {
                "name": uid("flt"),
                "ordinal": 0,
                "field": {
                    "Column": {
                        "Expression": {"SourceRef": {"Entity": entity}},
                        "Property": col,
                    }
                },
                "type": "TopN",
                "filter": {
                    "Version": 2,
                    "From": [
                        {
                            "Name": "subquery",
                            "Expression": {
                                "Subquery": {
                                    "Query": {
                                        "Version": 2,
                                        "From": [
                                            {"Name": "c", "Entity": entity, "Type": 0},
                                            {"Name": "m", "Entity": measure_entity, "Type": 0},
                                        ],
                                        "Select": [
                                            {
                                                "Column": {
                                                    "Expression": {"SourceRef": {"Source": "c"}},
                                                    "Property": col,
                                                },
                                                "Name": "field",
                                            }
                                        ],
                                        "OrderBy": [
                                            {
                                                "Direction": 2,
                                                "Expression": {
                                                    "Measure": {
                                                        "Expression": {"SourceRef": {"Source": "m"}},
                                                        "Property": measure_prop,
                                                    }
                                                },
                                            }
                                        ],
                                        "Top": top_n,
                                    }
                                }
                            },
                            "Type": 2,
                        },
                        {"Name": "c", "Entity": entity, "Type": 0},
                    ],
                    "Where": [
                        {
                            "Condition": {
                                "In": {
                                    "Expressions": [
                                        {
                                            "Column": {
                                                "Expression": {"SourceRef": {"Source": "c"}},
                                                "Property": col,
                                            }
                                        }
                                    ],
                                    "Table": {"SourceRef": {"Source": "subquery"}},
                                }
                            }
                        }
                    ],
                },
                "isHiddenInViewMode": True,
                "isLockedInViewMode": True,
            }
        ]
    }


def make_visual_shell(
    name: str,
    x: int,
    y: int,
    w: int,
    h: int,
    z: int,
    tab_order: int,
    visual_type: str,
    query_state: dict = None,
    sort_def: dict = None,
    objects: dict = None,
    vc_objects: dict = None,
    extra_visual: dict = None,
    filter_config: dict = None,
) -> dict:
    visual_body = {
        "visualType": visual_type,
        "drillFilterOtherVisuals": True,
    }
    if query_state is not None:
        query_obj = {"queryState": query_state}
        if sort_def is not None:
            query_obj["sortDefinition"] = sort_def
        visual_body["query"] = query_obj
    if objects:
        visual_body["objects"] = objects
    if vc_objects:
        visual_body["visualContainerObjects"] = vc_objects
    if extra_visual:
        visual_body.update(extra_visual)

    container = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": name,
        "position": {
            "x": x,
            "y": y,
            "z": z,
            "width": w,
            "height": h,
            "tabOrder": tab_order,
        },
        "visual": visual_body,
    }
    if filter_config is not None:
        container["filterConfig"] = filter_config
    return container


def title_vc(text: str, subtitle: str = None) -> dict:
    vc = {
        "title": [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{text}'"),
                }
            }
        ]
    }
    if subtitle:
        vc["subTitle"] = [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{subtitle}'"),
                    "fontSize": lit("9D"),
                    "fontColor": solid_color("#64748B"),
                }
            }
        ]
    return vc


def make_header_banner(title: str, subtitle: str) -> dict:
    return make_visual_shell(
        name=uid("hdr"),
        x=0,
        y=0,
        w=1280,
        h=56,
        z=0,
        tab_order=0,
        visual_type="textbox",
        objects={
            "general": [
                {
                    "properties": {
                        "paragraphs": [
                            {
                                "textRuns": [
                                    {
                                        "value": f"CONTOSO COMMERCE   |   {title}",
                                        "textStyle": {
                                            "fontFamily": "Segoe UI Semibold",
                                            "fontSize": "14pt",
                                            "color": "#FFFFFF",
                                        },
                                    }
                                ]
                            },
                            {
                                "textRuns": [
                                    {
                                        "value": subtitle,
                                        "textStyle": {
                                            "fontFamily": "Segoe UI",
                                            "fontSize": "8.5pt",
                                            "color": "#94A3B8",
                                        },
                                    }
                                ]
                            },
                        ]
                    }
                }
            ]
        },
        vc_objects={
            "background": [
                {
                    "properties": {
                        "show": lit("true"),
                        "color": solid_color("#0F172A"),
                        "transparency": lit("0D"),
                    }
                }
            ],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
        },
    )


def make_page_navigator() -> dict:
    return make_visual_shell(
        name=uid("nav"),
        x=630,
        y=10,
        w=486,
        h=36,
        z=100,
        tab_order=10,
        visual_type="pageNavigator",
        vc_objects={
            "background": [{"properties": {"show": lit("false")}}],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
        },
    )


def make_reset_button() -> dict:
    return make_visual_shell(
        name=uid("rst"),
        x=1128,
        y=11,
        w=136,
        h=34,
        z=100,
        tab_order=20,
        visual_type="actionButton",
        vc_objects={
            "background": [{"properties": {"show": lit("false")}}],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
            "visualLink": [
                {
                    "properties": {
                        "show": lit("true"),
                        "type": lit("'ClearAllSlicers'"),
                    }
                }
            ],
        },
    )


def make_dropdown_slicer(
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    entity: str,
    prop: str,
    label: str,
    sync_group: str = None,
) -> dict:
    proj = col_ref(entity, prop)
    proj["active"] = True
    extra = {}
    if sync_group:
        extra["syncGroup"] = {
            "groupName": sync_group,
            "fieldChanges": True,
            "filterChanges": True,
        }
    return make_visual_shell(
        name=uid("slc"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=50,
        tab_order=tab_order,
        visual_type="slicer",
        query_state={"Values": {"projections": [proj]}},
        objects={
            "data": [{"properties": {"mode": lit("'Dropdown'")}}],
            "header": [
                {
                    "properties": {
                        "show": lit("true"),
                        "text": lit(f"'{label}'"),
                        "fontColor": solid_color("#475569"),
                        "fontSize": lit("9D"),
                        "fontFamily": lit("'Segoe UI Semibold'"),
                    }
                }
            ],
            "selection": [
                {
                    "properties": {
                        "selectAllCheckboxEnabled": lit("true"),
                    }
                }
            ],
        },
        vc_objects={
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
        },
        extra_visual=extra if extra else None,
    )


def make_kpi_strip(measures: list, y: int = 128, h: int = 92, tab_order: int = 100) -> dict:
    assert len(measures) <= 5, "Maksymalnie 5 kart KPI mieści się w jednym rzędzie bez zawijania!"
    projections = [meas_ref("gold_measures", m) for m in measures]
    return make_visual_shell(
        name=uid("kpi"),
        x=16,
        y=y,
        w=1248,
        h=h,
        z=20,
        tab_order=tab_order,
        visual_type="cardVisual",
        query_state={"Data": {"projections": projections}},
        objects={
            "layout": [
                {
                    "properties": {
                        "orientation": lit("0L"),
                        "maxTiles": lit(f"{len(measures)}L"),
                        "cellPadding": lit("10L"),
                    }
                }
            ]
        },
        vc_objects={
            "background": [{"properties": {"show": lit("false")}}],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
        },
    )


def make_combo_chart(
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    y_measures: list,
    y2_measures: list,
    sort_by_entity: str,
    sort_by_prop: str,
    sort_is_measure: bool = True,
    sort_dir: str = "Descending",
    top_n: int = None,
    top_n_measure: str = None,
) -> dict:
    cat = col_ref(cat_entity, cat_prop)
    cat["active"] = True
    sort_field = (
        {"Measure": {"Expression": {"SourceRef": {"Entity": sort_by_entity}}, "Property": sort_by_prop}}
        if sort_is_measure
        else {"Column": {"Expression": {"SourceRef": {"Entity": sort_by_entity}}, "Property": sort_by_prop}}
    )
    fc = (
        make_topn_filter(cat_entity, cat_prop, "gold_measures", top_n_measure or y_measures[0], top_n)
        if top_n
        else None
    )
    return make_visual_shell(
        name=uid("cmb"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="lineClusteredColumnComboChart",
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", m) for m in y_measures]},
            "Y2": {"projections": [meas_ref("gold_measures", m) for m in y2_measures]},
        },
        sort_def={"sort": [{"field": sort_field, "direction": sort_dir}]},
        objects={
            "legend": [{"properties": {"show": lit("true"), "position": lit("'Top'")}}],
            "categoryAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "y2Axis": [{"properties": {"show": lit("true"), "showAxisTitle": lit("false")}}],
            "lineStyles": [{"properties": {"strokeWidth": lit("3D"), "showMarker": lit("true")}}],
            "labels": [{"properties": {"show": lit("true")}}],
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


def make_bar_or_col_chart(
    visual_type: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    y_measures: list,
    sort_by_entity: str = None,
    sort_by_prop: str = None,
    sort_is_measure: bool = True,
    sort_dir: str = "Descending",
    top_n: int = None,
    top_n_measure: str = None,
) -> dict:
    cat = col_ref(cat_entity, cat_prop)
    cat["active"] = True
    sort_def = None
    if sort_by_entity and sort_by_prop:
        sort_field = (
            {"Measure": {"Expression": {"SourceRef": {"Entity": sort_by_entity}}, "Property": sort_by_prop}}
            if sort_is_measure
            else {"Column": {"Expression": {"SourceRef": {"Entity": sort_by_entity}}, "Property": sort_by_prop}}
        )
        sort_def = {"sort": [{"field": sort_field, "direction": sort_dir}]}
    fc = (
        make_topn_filter(cat_entity, cat_prop, "gold_measures", top_n_measure or y_measures[0], top_n)
        if top_n
        else None
    )
    return make_visual_shell(
        name=uid("crt"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type=visual_type,
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", m) for m in y_measures]},
        },
        sort_def=sort_def,
        objects={
            "legend": [
                {
                    "properties": {
                        "show": lit("true" if len(y_measures) > 1 else "false"),
                        "position": lit("'Top'"),
                    }
                }
            ],
            "categoryAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "labels": [{"properties": {"show": lit("true")}}],
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


def make_line_chart(
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    series_entity: str,
    series_prop: str,
    y_measure: str,
    top_n_series: int = None,
) -> dict:
    cat = col_ref(cat_entity, cat_prop)
    cat["active"] = True
    ser = col_ref(series_entity, series_prop)
    fc = (
        make_topn_filter(series_entity, series_prop, "gold_measures", y_measure, top_n_series)
        if top_n_series
        else None
    )
    return make_visual_shell(
        name=uid("lin"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="lineChart",
        query_state={
            "Category": {"projections": [cat]},
            "Series": {"projections": [ser]},
            "Y": {"projections": [meas_ref("gold_measures", y_measure)]},
        },
        sort_def={
            "sort": [
                {
                    "field": {"Column": {"Expression": {"SourceRef": {"Entity": cat_entity}}, "Property": cat_prop}},
                    "direction": "Ascending",
                }
            ]
        },
        objects={
            "legend": [{"properties": {"show": lit("true"), "position": lit("'Top'")}}],
            "categoryAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "lineStyles": [{"properties": {"strokeWidth": lit("2.5D"), "showMarker": lit("false")}}],
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


def make_donut_chart(
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    y_measure: str,
    top_n: int = None,
) -> dict:
    cat = col_ref(cat_entity, cat_prop)
    cat["active"] = True
    fc = (
        make_topn_filter(cat_entity, cat_prop, "gold_measures", y_measure, top_n)
        if top_n
        else None
    )
    return make_visual_shell(
        name=uid("dnt"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="donutChart",
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", y_measure)]},
        },
        sort_def={
            "sort": [
                {
                    "field": {
                        "Measure": {"Expression": {"SourceRef": {"Entity": "gold_measures"}}, "Property": y_measure}
                    },
                    "direction": "Descending",
                }
            ]
        },
        objects={
            "legend": [{"properties": {"show": lit("true"), "position": lit("'Bottom'")}}],
            "labels": [{"properties": {"show": lit("true"), "labelStyle": lit("'Percent of total'")}}],
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


def make_table(
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    columns: list,
    measures: list,
    sort_measure: str,
    top_n: int = 5,
) -> dict:
    projections = [col_ref(ent, prop) for ent, prop in columns] + [
        meas_ref("gold_measures", m) for m in measures
    ]
    top_ent, top_col = columns[0]
    fc = make_topn_filter(top_ent, top_col, "gold_measures", sort_measure, top_n) if top_n else None
    return make_visual_shell(
        name=uid("tbl"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="tableEx",
        query_state={"Values": {"projections": projections}},
        sort_def={
            "sort": [
                {
                    "field": {
                        "Measure": {"Expression": {"SourceRef": {"Entity": "gold_measures"}}, "Property": sort_measure}
                    },
                    "direction": "Descending",
                }
            ]
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


# ==============================================================================
# 3. NOWOCZESNY MOTYW GRAFICZNY (CUSTOM THEME JSON)
# ==============================================================================
theme_json = {
    "name": "ContosoExecutiveTheme",
    "dataColors": [
        "#2563EB",
        "#10B981",
        "#0EA5E9",
        "#F59E0B",
        "#6366F1",
        "#EC4899",
        "#14B8A6",
        "#64748B",
    ],
    "background": "#FFFFFF",
    "foreground": "#0F172A",
    "tableAccent": "#2563EB",
    "good": "#10B981",
    "neutral": "#F59E0B",
    "bad": "#EF4444",
    "textClasses": {
        "callout": {"fontSize": 18, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "title": {"fontSize": 10.5, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "header": {"fontSize": 9.5, "fontFace": "Segoe UI Semibold", "color": "#334155"},
        "label": {"fontSize": 8.5, "fontFace": "Segoe UI", "color": "#475569"},
    },
    "visualStyles": {
        "*": {
            "*": {
                "background": [{"show": True, "color": {"solid": {"color": "#FFFFFF"}}, "transparency": 0}],
                "border": [{"show": True, "color": {"solid": {"color": "#E2E8F0"}}, "radius": 10}],
                "dropShadow": [
                    {
                        "show": True,
                        "color": {"solid": {"color": "#0F172A"}},
                        "transparency": 94,
                        "position": "Outer",
                        "preset": "BottomRight",
                    }
                ],
                "title": [
                    {
                        "show": True,
                        "fontColor": {"solid": {"color": "#0F172A"}},
                        "fontSize": 10.5,
                        "fontFamily": "Segoe UI Semibold",
                        "alignment": "left",
                    }
                ],
                "visualHeader": [
                    {
                        "show": True,
                        "background": {"solid": {"color": "#F8FAFC"}},
                        "border": {"solid": {"color": "#E2E8F0"}},
                        "foreground": {"solid": {"color": "#475569"}},
                    }
                ],
                "categoryAxis": [
                    {
                        "labelColor": {"solid": {"color": "#475569"}},
                        "fontSize": 9,
                        "gridlineShow": False,
                    }
                ],
                "valueAxis": [
                    {
                        "labelColor": {"solid": {"color": "#64748B"}},
                        "fontSize": 9,
                        "gridlineShow": True,
                        "gridlineColor": {"solid": {"color": "#E2E8F0"}},
                        "gridlineStyle": "dotted",
                    }
                ],
                "legend": [{"labelColor": {"solid": {"color": "#475569"}}, "fontSize": 8.5}],
                "labels": [{"color": {"solid": {"color": "#334155"}}, "fontSize": 8.5}],
            }
        },
        "cardVisual": {
            "*": {
                "fillCustom": [{"$id": "default", "show": True, "fillColor": {"solid": {"color": "#FFFFFF"}}, "transparency": 0}],
                "outline": [{"$id": "default", "show": True, "lineColor": {"solid": {"color": "#E2E8F0"}}, "weight": 1}],
                "accentBar": [{"$id": "default", "show": True, "color": {"solid": {"color": "#2563EB"}}, "width": 4, "position": "Left"}],
                "value": [{"$id": "default", "fontColor": {"solid": {"color": "#0F172A"}}, "fontSize": 18, "fontFamily": "Segoe UI Semibold"}],
                "label": [{"$id": "default", "fontColor": {"solid": {"color": "#64748B"}}, "fontSize": 9.5, "fontFamily": "Segoe UI Semibold", "position": "aboveValue"}],
                "padding": [{"$id": "default", "paddingSelection": "Narrow"}],
                "shapeCustomRectangle": [{"$id": "default", "tileShape": "rectangleRounded", "rectangleRoundedCurve": 8}],
                "dropShadow": [
                    {
                        "$id": "default",
                        "show": True,
                        "color": {"solid": {"color": "#0F172A"}},
                        "transparency": 94,
                        "position": "Outer",
                        "preset": "BottomRight",
                    }
                ],
            }
        },
        "tableEx": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#F1F5F9"}},
                        "rowPadding": 5,
                        "outlineColor": {"solid": {"color": "#E2E8F0"}},
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#FFFFFF"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 9,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#0F172A"}},
                        "backColorPrimary": {"solid": {"color": "#FFFFFF"}},
                        "fontColorSecondary": {"solid": {"color": "#0F172A"}},
                        "backColorSecondary": {"solid": {"color": "#F8FAFC"}},
                        "fontSize": 9,
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#0F172A"}},
                        "backColor": {"solid": {"color": "#EFF6FF"}},
                        "fontFamily": "Segoe UI Semibold",
                    }
                ],
            }
        },
        "pageNavigator": {
            "*": {
                "background": [{"show": False}],
                "visualHeader": [{"show": False}],
                "fill": [
                    {"$id": "default", "fillColor": {"solid": {"color": "#1E293B"}}, "transparency": 0},
                    {"$id": "hover", "fillColor": {"solid": {"color": "#334155"}}, "transparency": 0},
                    {"$id": "selected", "fillColor": {"solid": {"color": "#2563EB"}}, "transparency": 0},
                ],
                "text": [
                    {"$id": "default", "fontColor": {"solid": {"color": "#CBD5E1"}}, "fontSize": 9.5, "fontFamily": "Segoe UI Semibold"},
                    {"$id": "selected", "fontColor": {"solid": {"color": "#FFFFFF"}}, "fontSize": 9.5, "fontFamily": "Segoe UI Semibold"},
                ],
                "outline": [
                    {"$id": "default", "show": True, "lineColor": {"solid": {"color": "#334155"}}, "weight": 1},
                    {"$id": "selected", "show": True, "lineColor": {"solid": {"color": "#3B82F6"}}, "weight": 1},
                ],
                "shape": [{"tileShape": "roundedRectangle", "roundEdge": 6}],
            }
        },
        "actionButton": {
            "*": {
                "icon": [{"$id": "default", "show": False}, {"$id": "disabled", "show": False}],
                "fill": [
                    {"$id": "default", "show": True, "fillColor": {"solid": {"color": "#2563EB"}}, "transparency": 0},
                    {"$id": "hover", "show": True, "fillColor": {"solid": {"color": "#1D4ED8"}}, "transparency": 0},
                    {"$id": "disabled", "show": True, "fillColor": {"solid": {"color": "#1E293B"}}, "transparency": 0},
                ],
                "text": [
                    {"$id": "default", "show": True, "text": "Reset Filters", "fontColor": {"solid": {"color": "#FFFFFF"}}, "fontSize": 9.5, "fontFamily": "Segoe UI Semibold"},
                    {"$id": "hover", "show": True, "text": "Reset Filters", "fontColor": {"solid": {"color": "#FFFFFF"}}, "fontSize": 9.5, "fontFamily": "Segoe UI Semibold"},
                    {"$id": "disabled", "show": True, "text": "Reset Filters", "fontColor": {"solid": {"color": "#94A3B8"}}, "fontSize": 9.5, "fontFamily": "Segoe UI Semibold"},
                ],
                "outline": [
                    {"$id": "default", "show": True, "lineColor": {"solid": {"color": "#3B82F6"}}, "weight": 1},
                    {"$id": "disabled", "show": True, "lineColor": {"solid": {"color": "#334155"}}, "weight": 1},
                ],
                "shape": [{"tileShape": "roundedRectangle", "roundEdge": 6}],
            }
        },
    },
}


# ==============================================================================
# 4. DEFINICJA 3 STRON RAPORTU (BEZ SCROLLBARÓW I NACHODZENIA ELEMENTÓW)
# ==============================================================================
p1_id = "pg_exec_overview"
p2_id = "pg_products_margin"
p3_id = "pg_stores_customers"

pages_spec = [
    {
        "id": p1_id,
        "displayName": "Executive Overview",
        "visuals": [
            make_header_banner(
                "Executive Overview",
                "Revenue, profitability, top markets & annual growth trajectory",
            ),
            make_page_navigator(),
            make_reset_button(),
            make_dropdown_slicer(16, 64, 240, 56, 30, "gold_dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(268, 64, 240, 56, 31, "gold_dim_date", "quarter", "Quarter", "sync_quarter"),
            make_dropdown_slicer(520, 64, 240, 56, 32, "gold_dim_product", "categoryname", "Category", "sync_cat"),
            make_dropdown_slicer(772, 64, 240, 56, 33, "gold_dim_store", "countryname", "Store Country", "sync_country"),
            make_dropdown_slicer(1024, 64, 240, 56, 34, "gold_dim_currency", "currency_code", "Currency", "sync_curr"),
            make_kpi_strip(["Net Sales", "Gross Sales", "Margin", "Margin %", "Orders"]),
            make_combo_chart(
                16, 230, 740, 236, 200,
                "Annual Net Sales & Margin % Trend",
                "Yearly revenue scale vs profitability rate (no scrolling)",
                "gold_dim_date", "year",
                ["Net Sales"], ["Margin %"],
                "gold_dim_date", "year", sort_is_measure=False, sort_dir="Ascending",
            ),
            make_bar_or_col_chart(
                "clusteredBarChart",
                768, 230, 496, 236, 201,
                "Top 5 Categories: Net Sales & Margin",
                "Highest-revenue product categories",
                "gold_dim_product", "categoryname",
                ["Net Sales", "Margin"],
                "gold_measures", "Net Sales", sort_is_measure=True, sort_dir="Descending",
                top_n=5, top_n_measure="Net Sales",
            ),
            make_bar_or_col_chart(
                "clusteredBarChart",
                16, 476, 410, 228, 300,
                "Top 5 Markets by Net Sales",
                "Leading store countries & online channel",
                "gold_dim_store", "countryname",
                ["Net Sales"],
                "gold_measures", "Net Sales", sort_is_measure=True, sort_dir="Descending",
                top_n=5, top_n_measure="Net Sales",
            ),
            make_donut_chart(
                438, 476, 340, 228, 301,
                "Orders Share by Currency",
                "Transaction currency distribution",
                "gold_dim_currency", "currency_code", "Orders",
                top_n=5,
            ),
            make_line_chart(
                790, 476, 474, 228, 302,
                "Monthly Seasonality (Top 5 Years)",
                "Net Sales curve across Jan–Dec",
                "gold_dim_date", "monthshort",
                "gold_dim_date", "year",
                "Net Sales",
                top_n_series=5,
            ),
        ],
    },
    {
        "id": p2_id,
        "displayName": "Products & Margin",
        "visuals": [
            make_header_banner(
                "Products & Profitability",
                "Top brands, subcategory margin efficiency & Top 5 SKU leaderboard",
            ),
            make_page_navigator(),
            make_reset_button(),
            make_dropdown_slicer(16, 64, 240, 56, 30, "gold_dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(268, 64, 240, 56, 31, "gold_dim_product", "categoryname", "Category", "sync_cat"),
            make_dropdown_slicer(520, 64, 240, 56, 32, "gold_dim_product", "brand", "Brand", "sync_brand"),
            make_dropdown_slicer(772, 64, 240, 56, 33, "gold_dim_product", "manufacturer", "Manufacturer", None),
            make_dropdown_slicer(1024, 64, 240, 56, 34, "gold_dim_product", "color", "Color", None),
            make_kpi_strip(["Gross Sales", "Net Sales", "Total Cost", "Margin", "Margin %"]),
            make_bar_or_col_chart(
                "clusteredBarChart",
                16, 230, 618, 236, 200,
                "Top 5 Brands by Net Sales & Margin",
                "Leading brand profitability comparison",
                "gold_dim_product", "brand",
                ["Net Sales", "Margin"],
                "gold_measures", "Net Sales", sort_is_measure=True, sort_dir="Descending",
                top_n=5, top_n_measure="Net Sales",
            ),
            make_combo_chart(
                646, 230, 618, 236, 201,
                "Top 8 Subcategories: Net Sales vs Margin %",
                "High-volume vs high-margin subcategories",
                "gold_dim_product", "subcategoryname",
                ["Net Sales"], ["Margin %"],
                "gold_measures", "Net Sales", sort_is_measure=True, sort_dir="Descending",
                top_n=8, top_n_measure="Net Sales",
            ),
            make_donut_chart(
                16, 476, 410, 228, 300,
                "Top 5 Categories by Units Sold",
                "Volume contribution of top categories",
                "gold_dim_product", "categoryname", "Units Sold",
                top_n=5,
            ),
            make_table(
                438, 476, 826, 228, 301,
                "Top 5 Products Leaderboard",
                "Best-selling SKUs with full margin breakdown",
                [
                    ("gold_dim_product", "productname"),
                    ("gold_dim_product", "categoryname"),
                ],
                ["Units Sold", "Net Sales", "Margin", "Margin %"],
                "Net Sales",
                top_n=5,
            ),
        ],
    },
    {
        "id": p3_id,
        "displayName": "Stores & Customers",
        "visuals": [
            make_header_banner(
                "Stores & Customers",
                "Top stores, weekly shopping rhythm & Top 5 customer segments",
            ),
            make_page_navigator(),
            make_reset_button(),
            make_dropdown_slicer(16, 64, 240, 56, 30, "gold_dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(268, 64, 240, 56, 31, "gold_dim_store", "countryname", "Store Country", "sync_country"),
            make_dropdown_slicer(520, 64, 240, 56, 32, "gold_dim_store", "status", "Store Status", None),
            make_dropdown_slicer(772, 64, 240, 56, 33, "gold_dim_customer", "continent", "Customer Continent", None),
            make_dropdown_slicer(1024, 64, 240, 56, 34, "gold_dim_customer", "gender", "Gender", None),
            make_kpi_strip(["Net Sales", "Orders", "Units Sold", "Margin", "Margin %"]),
            make_bar_or_col_chart(
                "clusteredBarChart",
                16, 230, 618, 236, 200,
                "Top 5 Stores by Net Sales & Margin",
                "Highest-performing store locations",
                "gold_dim_store", "description",
                ["Net Sales", "Margin"],
                "gold_measures", "Net Sales", sort_is_measure=True, sort_dir="Descending",
                top_n=5, top_n_measure="Net Sales",
            ),
            make_bar_or_col_chart(
                "clusteredColumnChart",
                646, 230, 618, 236, 201,
                "Net Sales by Day of Week",
                "Weekly shopping rhythm across all 7 days",
                "gold_dim_date", "dayofweekshort",
                ["Net Sales"],
                "gold_dim_date", "dayofweekshort", sort_is_measure=False, sort_dir="Ascending",
            ),
            make_bar_or_col_chart(
                "clusteredBarChart",
                16, 476, 390, 228, 300,
                "Top 5 Customer Occupations",
                "Highest-spending occupation segments",
                "gold_dim_customer", "occupation",
                ["Net Sales"],
                "gold_measures", "Net Sales", sort_is_measure=True, sort_dir="Descending",
                top_n=5, top_n_measure="Net Sales",
            ),
            make_donut_chart(
                418, 476, 320, 228, 301,
                "Orders by Customer Continent",
                "Regional demand distribution",
                "gold_dim_customer", "continent", "Orders",
                top_n=5,
            ),
            make_table(
                750, 476, 514, 228, 302,
                "Top 5 Customers Leaderboard",
                "Highest-value customers by Net Sales",
                [
                    ("gold_dim_customer", "customer_name"),
                    ("gold_dim_customer", "countryfull"),
                ],
                ["Orders", "Net Sales", "Margin %"],
                "Net Sales",
                top_n=5,
            ),
        ],
    },
]


# ==============================================================================
# 5. ZŁOŻENIE PACZKI PBIR (PARTS)
# ==============================================================================
parts = [
    {
        "path": ".platform",
        "payload": b64_json({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
            "metadata": {
                "type": "Report",
                "displayName": REPORT_NAME,
                "description": REPORT_DESCRIPTION,
            },
            "config": {
                "version": "2.0",
                "logicalId": "00000000-0000-0000-0000-000000000000",
            },
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition.pbir",
        "payload": b64_json({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
            "version": "4.0",
            "datasetReference": {
                "byConnection": {
                    "connectionString": f"semanticmodelid={model_id}"
                }
            },
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition/version.json",
        "payload": b64_json({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
            "version": "2.0.0",
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "StaticResources/RegisteredResources/ContosoExecutiveTheme.json",
        "payload": b64_json(theme_json),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition/report.json",
        "payload": b64_json({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.1.0/schema.json",
            "themeCollection": {
                "baseTheme": {
                    "name": "CY25SU12",
                    "reportVersionAtImport": {"visual": "2.5.0", "report": "3.1.0", "page": "2.3.0"},
                    "type": "SharedResources",
                },
                "customTheme": {
                    "name": "ContosoExecutiveTheme.json",
                    "reportVersionAtImport": {"visual": "2.5.0", "report": "3.1.0", "page": "2.3.0"},
                    "type": "RegisteredResources",
                },
            },
            "objects": {
                "outspacePane": [
                    {
                        "properties": {
                            "expanded": lit("false"),
                            "visible": lit("true"),
                        }
                    }
                ]
            },
            "settings": {
                "useStylableVisualContainerHeader": True,
                "defaultFilterActionIsDataFilter": True,
                "defaultDrillFilterOtherVisuals": True,
                "allowChangeFilterTypes": True,
                "allowInlineExploration": True,
                "useEnhancedTooltips": True,
            },
            "resourcePackages": [
                {
                    "name": "SharedResources",
                    "type": "SharedResources",
                    "items": [
                        {"name": "CY25SU12", "path": "BaseThemes/CY25SU12.json", "type": "BaseTheme"}
                    ],
                },
                {
                    "name": "RegisteredResources",
                    "type": "RegisteredResources",
                    "items": [
                        {
                            "name": "ContosoExecutiveTheme.json",
                            "path": "ContosoExecutiveTheme.json",
                            "type": "CustomTheme",
                        }
                    ],
                },
            ],
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition/pages/pages.json",
        "payload": b64_json({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
            "pageOrder": [p["id"] for p in pages_spec],
            "activePageName": p1_id,
        }),
        "payloadType": "InlineBase64",
    },
]

for page in pages_spec:
    pid = page["id"]
    parts.append({
        "path": f"definition/pages/{pid}/page.json",
        "payload": b64_json({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.0.0/schema.json",
            "name": pid,
            "displayName": page["displayName"],
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
            "objects": {
                "background": [
                    {
                        "properties": {
                            "color": solid_color("#F1F5F9"),
                            "transparency": lit("0D"),
                        }
                    }
                ]
            },
        }),
        "payloadType": "InlineBase64",
    })
    for vis in page["visuals"]:
        vid = vis["name"]
        parts.append({
            "path": f"definition/pages/{pid}/visuals/{vid}/visual.json",
            "payload": b64_json(vis),
            "payloadType": "InlineBase64",
        })


# ==============================================================================
# 6. WYSŁANIE DO FABRIC (CREATE LUB UPDATE + OBSŁUGA LRO)
# ==============================================================================
def wait_for_lro(resp):
    if resp.status_code in (200, 201):
        return resp
    if resp.status_code == 202:
        loc = resp.headers.get("Location")
        retry_after = int(resp.headers.get("Retry-After", "3"))
        rel_loc = loc.replace("https://api.fabric.microsoft.com/", "")
        while True:
            time.sleep(max(retry_after, 2))
            status_resp = client.get(rel_loc)
            data = status_resp.json()
            state = data.get("status")
            print(f"LRO status: {state}")
            if state == "Succeeded":
                return status_resp
            if state in ("Failed", "Cancelled"):
                print("SZCZEGÓŁY BŁĘDU:", json.dumps(data, ensure_ascii=False))
                raise RuntimeError(f"Operacja nie powiodła się: {data.get('error')}")
    raise RuntimeError(f"HTTP {resp.status_code}: {resp.text}")


existing_reports = client.get(f"v1/workspaces/{ws_id}/reports").json().get("value", [])
existing = next((r for r in existing_reports if r["displayName"] == REPORT_NAME), None)

if existing is None:
    print(f"Tworzenie nowego raportu '{REPORT_NAME}' ({len(parts)} plików PBIR)...")
    payload = {
        "displayName": REPORT_NAME,
        "description": REPORT_DESCRIPTION,
        "definition": {"parts": parts},
    }
    resp = client.post(f"v1/workspaces/{ws_id}/reports", json=payload)
    wait_for_lro(resp)
    reports_after = client.get(f"v1/workspaces/{ws_id}/reports").json().get("value", [])
    report_id = next(r["id"] for r in reports_after if r["displayName"] == REPORT_NAME)
else:
    report_id = existing["id"]
    print(f"Aktualizacja istniejącego raportu '{REPORT_NAME}' (ID: {report_id})...")
    payload = {"definition": {"parts": parts}}
    resp = client.post(
        f"v1/workspaces/{ws_id}/reports/{report_id}/updateDefinition?updateMetadata=True",
        json=payload,
    )
    wait_for_lro(resp)

report_url = f"https://app.powerbi.com/groups/{ws_id}/reports/{report_id}"
print("\nGOTOWE!")
print(f"Raport '{REPORT_NAME}' został zaktualizowany:\n{report_url}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
