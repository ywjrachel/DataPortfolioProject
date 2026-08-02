# Databricks notebook source
# MAGIC %md 
# MAGIC # SeaRates Ship Schedule v2.0 - API
# MAGIC This notebook demonstrates how to interact with SeaRates Ship Schedule v2.0 API
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## A. Mandatory Setup

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Import necessary libraries
# MAGIC Import necessary libraries for API calls & data handling
# MAGIC

# COMMAND ----------

import requests
import json
import pandas as pd
import os
from datetime import datetime
from pyspark.sql import SparkSession

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Retrieve API Key from Databricks Secrets

# COMMAND ----------

# api_key = dbutils.secrets.get(scope="<your-scope-name>", key="<searates-api-key>")

# COMMAND ----------

# MAGIC %md
# MAGIC ## B. Schedules by Point

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Define API endpoint
# MAGIC Add API endpoint & headers

# COMMAND ----------

api_url = "https://schedules.searates.com/api/v2/schedules/by-points" 
headers = {
    'X-API-KEY': 'K-58F0B6F6-4B75-4666-A729-70A28D226AF0',
    'Content-Type' : 'application/json'
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Define API parameters
# MAGIC Define parameters based on the API documentation

# COMMAND ----------

# List of port pairings (origin, destination) for South America region as origin
#port_pairings = [
#('PRSJU', 'MXVER'),
#('PECLL', 'COCTG'),
#('PECLL', 'ECGYE'),
#('COCTG', 'ARBUE'),
#('COCTG', 'PECLL'),
#('COCTG', 'ECGYE'),
#('COCTG', 'CLSAI'),
#('COCTG', 'BRSSZ'),
#('COCTG', 'MXVER'),
#('CLVAP', 'PECLL'),
#('CLSAI', 'BEANR'),
#('CLSAI', 'PECLL'),
#('CLSAI', 'COCTG'),
#('CLSAI', 'DOCAU'),
#('CLSAI', 'ECGYE'),
#('BRSSZ', 'MXATM'),
#('BRSSZ', 'ESBCN'),
#('BRSSZ', 'ARBUE'),
#('BRSSZ', 'COCTG'),
#('BRSSZ', 'USCHS'),
#('BRSSZ', 'USHOU'),
#('BRSSZ', 'UYMVD'),
#('BRSSZ', 'MXVER'),
#('BRSSA', 'UYMVD'),
#('ARBUE', 'COCTG'),
#('ARBUE', 'BRSSZ'),
#('ARBUE', 'MXVER'),
#]

# COMMAND ----------

# 07-07-2025 - List of port pairings (origin, destination) for APAC region as origin
port_pairings = [
#('KRPUS', 'INNSA'), # Busan → Nhava Sheva (Jawaharlal Nehru) 
#('SGSIN', 'USMSY') # Singapore → New Orleans, LA [CMA - PEX3]

# 08-07-2025 - List of port pairings (origin, destination) for EMEA region as origin
#('DEHAM', 'BRSSZ'), # Hamburg → Santos
#('DEHAM', 'INNSA'), # Hamburg → Nhava Sheva (Jawaharlal Nehru)
#('DEHAM', 'USNYC'), # Hamburg → New York, NY
#('DEHAM', 'CNSHA') # Hanburg → Shanghai

# 09-07-2025 - List of port pairings (origin, destination) for NA region as origin
#('USSAV', 'BEANR'), # Savannah, GA → Antwerp
#('USHOU', 'INNSA'), # Houston, TX → Nhava Sheva (Jawaharlal Nehru)
#('USMSY', 'KRPUS'), # New Orleans, LA → Busan
#('USHOU', 'BEANR') # Houston, TX → Antwerp
#('USNYC', 'BEANR') # New York, NY → Antwerp

# 10-07-2025 - List of port pairings (origin, destination) for SA region as origin
('BRSSZ', 'ARBUE'), # Santos → Buenos Aires [SAS, ZGT]
('BRSSA', 'ARZAE'), # Salvador → Zarate, AR [UGA]
('BRSSA', 'ARBUE'), # Salvador → Buenos Aires [G1E ALCT2, ZGT]
('MXATM', 'PRSJU') # Altamira → San Juan
]

# COMMAND ----------

# Common parameters
#carriers = #'CMDU,EGLV,HLCU,MAEU,MSCU,MEDU,COSU,OOLU,ONEY,HDMU,YMLU' 
            #'CMDU,HLCU,HDMU,MAEU,MSCU,MEDU,ONEY' # Optional field
from_date = '2025-07-10'
weeks = 4
cargo_type = 'GC'
sort = 'DEP'

# Generate a list of parameter dictionaries
params_list = [
    {
        'origin': origin,
        'destination': destination,
        #'carriers': carriers,
        'from_date': from_date,
        'weeks': weeks,
        'cargo_type': cargo_type,
        'sort': sort
    }
    for origin, destination in port_pairings
]

# Example: print all parameter sets
for params in params_list:
    print(params)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Send Request & Get Response

# COMMAND ----------

all_schedules = []

for params in params_list:
    try:
        response = requests.get(api_url, headers=headers, params=params)
        response.raise_for_status()
        data = response.json()

        # Append schedules if found
        if data.get("success") and "schedules" in data.get("data", {}):
            all_schedules.extend(data["data"]["schedules"])

    except Exception as e:
        print(f"Failed for {params['origin']} → {params['destination']}: {e}")

schedule_data = {
    "data": {
        "schedules": all_schedules  # assuming you collected them in this list
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Save by point output JSON data to DBFS

# COMMAND ----------

# Save the by point data to a JSON file
import json
from datetime import datetime

current_datetime = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
json_path = f"/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_original/trial_searates_ship_schedule_point_{current_datetime}.json"

with open(json_path, "w") as f:
    json.dump({"data": {"schedules": all_schedules}}, f, indent=2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## C. Schedules by Port

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Define API endpoint
# MAGIC Add API endpoint & headers

# COMMAND ----------

api_url = "https://schedules.searates.com/api/v2/schedules/by-port" 
headers = {
    'X-API-KEY': 'K-58F0B6F6-4B75-4666-A729-70A28D226AF0',
    'Content-Type' : 'application/json'
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Define API parameters
# MAGIC Define parameters based on the API documentation

# COMMAND ----------

# List of ports for South America region as origin
#port_list = [
#'ARBUE','BRSSA','BRSSZ','CLSAI','CLVAP','COCTG','PECLL','PRSJU'
#]

# COMMAND ----------

# List of ports for APAC region as origin
port_list = [
'KRPUS','SGSIN'
]

# COMMAND ----------

# Common parameters
#carriers = 'CMDU,HLCU,HDMU,MAEU,MSCU,MEDU,ONEY'
from_date = '2025-05-19'
weeks = 2

# Generate a list of parameter dictionaries
params_list = [
    {
        'locode': locode,
        #'carriers': carriers,
        'from_date': from_date,
        'weeks': weeks
    }
    for locode in port_list
]

# Example: print all parameter sets
for params in params_list:
    print(params)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Send Request & Get Response

# COMMAND ----------

all_schedules = []

for params in params_list:
    try:
        response = requests.get(api_url, headers=headers, params=params)
        response.raise_for_status()
        data = response.json()

        if data.get("success") and "schedules" in data.get("data", {}):
            all_schedules.extend(data["data"]["schedules"])

    except Exception as e:
        print(f"Failed for {params['locode']}: {e}")

schedule_data = {
    "data": {
        "schedules": all_schedules  # assuming you collected them in this list
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Save by point output JSON data to DBFS

# COMMAND ----------

# Save the by point data to a JSON file
current_datetime = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
json_path = f"/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_original/trial_searates_ship_schedule_port_{current_datetime}.json"

with open(json_path, "w") as f:
    json.dump({"data": {"schedules": all_schedules}}, f, indent=2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## D. Schedules by Vessel

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Define API endpoint
# MAGIC Add API endpoint & headers

# COMMAND ----------

api_url = "https://schedules.searates.com/api/v2/schedules/by-vessel" 
headers = {
    'X-API-KEY': 'K-58F0B6F6-4B75-4666-A729-70A28D226AF0',
    'Content-Type' : 'application/json'
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Define API parameters
# MAGIC Define parameters based on the API documentation

# COMMAND ----------

# List of imo based on vessel detail
imo_list = ['9619426','9366500','9595436'
]


# COMMAND ----------

# Common parameters
#carriers = 'CMDU,HLCU,HDMU,MAEU,MSCU,MEDU,ONEY'
#voyages = 'XXXX,XXXX'

# Generate a list of parameter dictionaries
params_list = [
    {
        'imo': imo
        #'carriers': carriers,
        #'voyages': destination,
    }
    for imo in imo_list
]

# Example: print all parameter sets
for params in params_list:
    print(params)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Send Request & Get Response

# COMMAND ----------

all_schedules = []

for params in params_list:
    try:
        response = requests.get(api_url, headers=headers, params=params)
        response.raise_for_status()
        data = response.json()

        if data.get("success") and "schedules" in data.get("data", {}):
            all_schedules.extend(data["data"]["schedules"])

    except Exception as e:
        print(f"Failed for {params['imo']}: {e}")

schedule_data = {
    "data": {
        "schedules": all_schedules  # assuming you collected them in this list
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Save by vessel output JSON data to DBFS

# COMMAND ----------

# Save the by-vessel data to a JSON file
current_datetime = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
json_path = f"/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_original/trial_searates_ship_schedule_vessel_{current_datetime}.json"

with open(json_path, "w") as f:
    json.dump({"data": {"schedules": all_schedules}}, f, indent=2)