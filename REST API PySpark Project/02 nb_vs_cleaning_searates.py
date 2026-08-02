# Databricks notebook source
# MAGIC %md
# MAGIC # SeaRates Ship Schedule v2.0 - Data Cleaning
# MAGIC This notebook demonstrates data cleaning with SeaRates Ship Schedule v2.0
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## A. Mandatory Setup

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Import necessary libraries

# COMMAND ----------

import json
import os
import re
import pandas as pd
import numpy as np
from datetime import datetime
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import explode, col

# COMMAND ----------

# MAGIC %md
# MAGIC ## B. Schedules by Point

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Retrieve JSON file

# COMMAND ----------

# Define the directory and file pattern
# directory = '/dbfs/mnt/data/project/kl_lct/vessel_schedules_2.0/searates_trial/zip_files_original/'
directory = '/dbfs/mnt/data/project/kl_lct/vessel_schedule_2.0/searates_trial/zip_files_original/'
current_date = datetime.now().strftime("%Y-%m-%d")
#file_pattern = fr"trial_searates_ship_schedule_point_{current_date}*\.json"
#file_pattern = fr"trial_searates_ship_schedule_point_2025-07-10_04-27-55.json"

# COMMAND ----------

# List all files in the directory
files = os.listdir(directory)
file_pattern_regex = fr"^trial_searates_ship_schedule_point_{current_date}_.*\.json$"
matching_files = [f for f in files if re.match(file_pattern_regex, f)]

if not matching_files:
    print("No files found.")
else:
    all_schedules = []
    for fname in matching_files:
        file_path = os.path.join(directory, fname)
        with open(file_path, "r") as f:
            data = json.load(f)
            all_schedules.extend(data['data']['schedules'])
    # Now all_schedules contains schedules from all files
    data = {'data': {'schedules': all_schedules}}  # For compatibility with later code

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Data exploration
# MAGIC for legs & cut off dates field

# COMMAND ----------

# Flatten the 'schedules' section
df = pd.json_normalize(all_schedules, sep='.')

# COMMAND ----------

# Explode legs
legs_df = pd.json_normalize(df['legs'].explode(), sep='.')
legs_df['schedule_id'] = df['schedule_id'].repeat(df['legs'].str.len()).values

# COMMAND ----------

# Explode cut_off_dates so each row is a single cut-off date for a schedule
cut_off_df = df[['schedule_id', 'cut_off_dates']].explode('cut_off_dates').reset_index(drop=True)

# Expand the dict in 'cut_off_dates' into columns
cut_off_df = pd.concat([
    cut_off_df.drop(['cut_off_dates'], axis=1),
    cut_off_df['cut_off_dates'].apply(pd.Series)
], axis=1)

# Rename columns for clarity
cut_off_df = cut_off_df.rename(columns={'name': 'cut_off_name', 'date': 'cut_off_date'})

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Data cleaning
# MAGIC

# COMMAND ----------

# Print distinct field names in 'cut_off_name' 
distinct_names = cut_off_df['cut_off_name'].unique()
print(distinct_names)

# COMMAND ----------

# Standardize the cut_off_name using a mapping dictionary
standardized_fields = {
    # SI
    "Shipping Instruction Acceptance" : "SI cut-off",
    "Shipping Instruction Cut-off" : "SI cut-off",
    "Shipping Instructions Deadline" : "SI cut-off",
    "SI Cut-off" : "SI cut-off",
    # AMS Filling
    "Advance Filing Cut Off" : "AMS Filling cut-off",
    "Advance Filing Cut-off" : "AMS Filling cut-off",
    "US Doc Closing Date" : "AMS Filling cut-off",
    "Shipping Instructions Deadline for Advance Manifest Cargo" : "AMS Filling cut-off",
    "AMS Closing Date" : "AMS Filling cut-off",
    # VGM
    "Commercial Verified Gross Mass Deadline" : "VGM cut-off",
    "Verified Gross Mass" : "VGM cut-off",
    "VGM" : "VGM cut-off",
    "VGM Cut off" : "VGM cut-off",
    "VGM Cut-off" : "VGM cut-off",
    "VGM Cut-off Date" : "VGM cut-off",
    "VGM via EDI/WEB/APP" : "VGM cut-off",
    "VGM Closing Date" : "VGM cut-off",
    # BL/Documentation
    "Document Closure" : "BL/Documentation cut-off",
    "Document Cut-off Time" : "BL/Documentation cut-off",
    "Documentation Cut Off" : "BL/Documentation cut-off",
    "Docs Cut-Off" : "BL/Documentation cut-off",
    "Document Closing Date" : "BL/Documentation cut-off",
    "Shipping Instruction Filing Acceptance" : "BL/Documentation cut-off",
    "Shipping Instruction Filing Cut-off" : "BL/Documentation cut-off",
    # "Earliest Receiving Date" : "CY Earliest gate-in", #if require to include in the dashboard only add
    # CY Delivery cut-off
    "Cargo Cut-off" : "CY Delivery cut-off",
    "Cargo Cut-off Time" : "CY Delivery cut-off",
    "Commercial Cargo Cutoff" : "CY Delivery cut-off",
    "Cut-off Date" : "CY Delivery cut-off",
    "CY Cut-off" : "CY Delivery cut-off",
    "CY Cutoff" : "CY Delivery cut-off",
    "CY Cut-off (Dry)" : "CY Delivery cut-off",
    "FCL" : "CY Delivery cut-off",
    "Container Closing Date" : "CY Delivery cut-off",
    "Port Cut Off" : "CY Delivery cut-off",
    "Port Cut-off" : "CY Delivery cut-off",
    # DG Booking cut-off
    "Special Booking Acceptance" : "DG Booking cut-off",
    "Special Booking Cut-off" : "DG Booking cut-off",
    "Special Booking Cut-off Date" : "DG Booking cut-off",
    "DG Booking Closure" : "DG Booking cut-off",
    # DG Delivery cut-off 
    "Hazardous Docs Cut-Off" : "DG Delivery cut-off",
    "DG" : "DG Delivery cut-off",
    "DG Cut-off" : "DG Delivery cut-off",
    "Hazardous Cut-Off" : "DG Delivery cut-off"
    # Add more mappings as needed
}
cut_off_df['standardized_name'] = cut_off_df['cut_off_name'].map(standardized_fields).fillna(cut_off_df['cut_off_name'])

# 2. Pivot so each standardized_name is a column, filled with the date
pivot_df = cut_off_df.pivot_table(
    index='schedule_id',
    columns='standardized_name',
    values='cut_off_date',
    aggfunc='first'
).reset_index()

# print(pivot_df)

# COMMAND ----------

# Merge schedules, legs, and standardized cut-off fields
merged_df = pd.merge(legs_df, pivot_df, on='schedule_id', how='left')

# Merge with schedule-level info if needed
schedule_cols = [col for col in df.columns if col not in ['legs', 'cut_off_dates']]
schedules_info = df[schedule_cols]
final_df = pd.merge(merged_df, schedules_info, on='schedule_id', how='left')

# COMMAND ----------

# List of columns to drop
cols_to_drop = [
    'Inland Cut off', 'Inland Cut-off Time', 'LCL', 'OOG', 'Port Cut off',
    'Reefer', 'Reefer Cut-off', 'Standard Booking Acceptance', 'Transshipment Cut Off'
]

# Drop unwanted columns (ignore errors if column not present)
final_df = final_df.drop(columns=cols_to_drop, errors='ignore')

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Save cleaned data to CSV file

# COMMAND ----------

# Define the desired column order
desired_order = [
    'schedule_id', 'carrier_name', 'carrier_scac', 'cargo_type', 'origin.estimated_date', 'origin.port_name', 'origin.port_locode', 'origin.terminal_name', 'origin.terminal_code', 'destination.estimated_date', 'destination.port_name', 'destination.port_locode', 'destination.terminal_name', 'destination.terminal_code', 'order_id', 'mode', 'service_code', 'service_name', 'vessel_name', 'vessel_imo', 'voyage','departure.estimated_date', 'departure.port_name', 'departure.port_locode', 'departure.terminal_name', 'departure.terminal_code', 'arrival.estimated_date', 'arrival.port_name', 'arrival.port_locode', 'arrival.terminal_name', 'arrival.terminal_code', 'transit_time', 'direct', 'SI cut-off', 'AMS Filling cut-off', 'BL/Documentation cut-off', 'VGM cut-off', 'CY Earliest gate-in', 'CY Delivery cut-off', 'DG Booking cut-off', 'DG Delivery cut-off', 'updated_at'
]

# Reorder columns (keep only those that exist in the DataFrame)
final_df = final_df[[col for col in desired_order if col in final_df.columns]]

# COMMAND ----------

# Rename field name columns
final_df = final_df.rename(columns={
    'schedule_id': 'Schedule ID',
    'carrier_name': 'Carrier Name',
    'carrier_scac': 'Carrier SCAC',
    'cargo_type': 'Cargo Type',
    'origin.estimated_date': 'Origin ETD', 
    'origin.port_name': 'Origin Port Name', 
    'origin.port_locode': 'Origin Port LOCODE',
    'origin.terminal_name': 'Origin Terminal Name', 
    'origin.terminal_code': 'Origin Terminal Code',
    'destination.estimated_date': 'Destination ETA', 
    'destination.port_name': 'Destination Port Name', 
    'destination.port_locode': 'Destination Port LOCODE',
    'destination.terminal_name': 'Destination Terminal Name', 
    'destination.terminal_code': 'Destination Terminal Code',
    'order_id': 'Order ID', 
    'mode': 'Mode of Transport', 
    'service_code': 'Service Code',
    'service_name': 'Service Name', 
    'vessel_name': 'Vessel Name', 
    'vessel_imo': 'Vessel IMO', 
    'voyage': 'Voyage',
    'departure.estimated_date': 'Departure Estimated Date', 
    'departure.port_name': 'Departure Port Name', 
    'departure.port_locode': 'Departure Port LOCODE',
    'departure.terminal_name': 'Departure Terminal Name',
    'departure.terminal_code': 'Departure Terminal Code',
    'arrival.estimated_date': 'Arrival Estimated Date', 
    'arrival.port_name': 'Arrival Port Name', 
    'arrival.port_locode': 'Arrival Port LOCODE',
    'arrival.terminal_name': 'Arrival Terminal Name', 
    'arrival.terminal_code': 'Arrival Terminal Code',
    'transit_time': 'Transit Time', 
    'direct': 'Direct',
    'SI cut-off': 'SI cut-off', 
    'AMS Filling cut-off': 'AMS Filling cut-off', 
    'BL/Documentation cut-off': 'BL/Documentation cut-off',
    'VGM cut-off': 'VGM cut-off',
    'CY Earliest gate-in': 'CY Earliest gate-in', 
    'CY Delivery cut-off': 'CY Delivery cut-off', 
    'DG Booking cut-off': 'DG Booking cut-off', 
    'DG Delivery cut-off': 'DG Delivery cut-off',
    'updated_at': 'Updated At'
})

# COMMAND ----------

# Save to CSV
current_datetime = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
output_path = f"/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_final/trial_searates_ship_schedule_point_cleaned_{current_datetime}.csv"
final_df.to_csv(output_path, index=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## C. Schedules by Port

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Retrieve JSON file

# COMMAND ----------

# Define the directory and file pattern
directory = "/dbfs/mnt/data/project/kl_lct/vessel_schedule_2.0/searates_trial/zip_files_original/trial_searates_ship_schedule_port_"
current_date = datetime.now().strftime("%Y-%m-%d")
file_pattern = r"trial_searates_ship_schedule_port_{current_date}_*\.json"

# COMMAND ----------

# List all files in the directory and merge all matching files
files = os.listdir(directory)
file_pattern_regex = fr"^trial_searates_ship_schedule_port_{current_date}_.*\.json$"
matching_files = [f for f in files if re.match(file_pattern_regex, f)]

if not matching_files:
    print("No files found.")
else:
    all_schedules = []
    for fname in matching_files:
        file_path = os.path.join(directory, fname)
        with open(file_path, "r") as f:
            data = json.load(f)
            all_schedules.extend(data['data']['schedules'])
    # Now all_schedules contains schedules from all files
    data = {'data': {'schedules': all_schedules}}  # For compatibility with later code

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Data exploration

# COMMAND ----------

# Flatten the 'schedules' section
df = pd.json_normalize(all_schedules, sep='.')

# COMMAND ----------

# Drop 'all_voyages' column if present
if 'all_voyages' in df.columns:
    df = df.drop(columns=['all_voyages'])

# COMMAND ----------

# Explode calling vessels
calling_vessel_df = pd.json_normalize(df['calling_vessels'].explode(), sep='.')
calling_vessel_df['schedule_id'] = df['schedule_id'].repeat(df['calling_vessels'].str.len()).values

# COMMAND ----------

# Drop nested cut_off_dates if present
if 'cut_off_dates' in calling_vessel_df.columns:
    calling_vessel_df = calling_vessel_df.drop(columns=['cut_off_dates'])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Data cleaning

# COMMAND ----------

# Explode voyages inside calling vessels
voyages_exploded = calling_vessel_df.explode('voyages')

# Normalize the voyages dicts into columns
voyages_df = pd.json_normalize(voyages_exploded['voyages'])

# Show distinct voyage names
distinct_voyage_names = voyages_df['name'].dropna().unique()
print(distinct_voyage_names)

# COMMAND ----------

# Merge schedule info and calling vessels
schedule_cols = [col for col in df.columns if col not in ['calling_vessels']]
schedules_info = df[schedule_cols]
merged_df = pd.merge(calling_vessel_df, schedules_info, on='schedule_id', how='left')

# COMMAND ----------

# Standardize the voyage name using a mapping dictionary
standardized_fields = {
'Inbound Carrier Voyage' : 'Arrival Voyage No.',
'Outbound Carrier Voyage' : 'Departure Voyage No.',
'Arrival Voyage' : 'Arrival Voyage No.',
'Departure Voyage' : 'Departure Voyage No.',
'Consortium Voyage' : 'Departure Voyage No.',
'ZIM Voyage' : 'Arrival Voyage No.',
'Carrier Import Voyage' : 'Arrival Voyage No.'
    # Add more mappings as needed
}

# COMMAND ----------

# Add order_id and schedule_id to voyages_df for grouping
voyages_df['order_id'] = voyages_exploded['order_id'].values
voyages_df['schedule_id'] = voyages_exploded['schedule_id'].values
voyages_df['name_lower'] = voyages_df['name'].str.lower()

# Count total occurrences per group for 'voyage' and 'comn voyage'
voyages_df['name_count'] = voyages_df.groupby(['schedule_id', 'order_id', 'name_lower'])['name_lower'].transform('count')
voyages_df['seq'] = voyages_df.groupby(['schedule_id', 'order_id', 'name_lower']).cumcount() + 1

def standardize(row):
    if row['name_lower'] in ['voyage', 'comn voyage']:
        if row['name_count'] == 1:
            return 'Arrival Voyage No.'
        elif row['seq'] == 1:
            return 'Arrival Voyage No.'
        elif row['seq'] == 2:
            return 'Departure Voyage No.'
    return standardized_fields.get(row['name'], row['name'])

voyages_df['name_standardized'] = voyages_df.apply(standardize, axis=1)

# Pivot so each standardized voyage name is a column, filled with the voyage number
voyages_pivot = voyages_df.pivot_table(
    index=['schedule_id', 'order_id'],
    columns='name_standardized',
    values='voyage',
    aggfunc='first'
).reset_index()

# 3. Merge the voyages_pivot into merged_df
final_df = pd.merge(
    merged_df,
    voyages_pivot,
    on=['schedule_id', 'order_id'],
    how='left'
)

# Drop unwanted voyage columns if present
final_df = final_df.drop(columns=['Local Voyage', 'Partner Voyage', 'voyages'], errors='ignore')

# COMMAND ----------

print(final_df.columns.tolist())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Save cleaned data to CSV file

# COMMAND ----------

# Define the desired column order
desired_order = [
'schedule_id', 'carrier_name', 'carrier_scac', 'port_locode', 'port_name', 'order_id', 'skip', 'vessel_imo', 'vessel_name', 'terminal_code', 'terminal_name', 'service_code', 'service_name', 'Arrival Voyage No.', 'estimated_dates.arrival_date', 'actual_dates.arrival_date', 'estimated_dates.berth_date','actual_dates.berth_date', 'Departure Voyage No.', 'estimated_dates.departure_date', 'actual_dates.departure_date', 'updated_at'
]

# Reorder columns (keep only those that exist in the DataFrame)
final_df = final_df[[col for col in desired_order if col in final_df.columns]]

# COMMAND ----------

# Rename field name columns
final_df = final_df.rename(columns={
    'schedule_id': 'Schedule ID',
    'carrier_name': 'Carrier Name',
    'carrier_scac': 'Carrier SCAC',
    'port_locode': 'Port LOCODE',
    'port_name': 'Port Name',
    'order_id': 'Order ID',
    'voyages': 'Voyages',
    'skip': 'Vessel Status',
    'vessel_name': 'Vessel Name',
    'vessel_imo': 'Vessel IMO',
    'terminal_code': 'Terminal Code',
    'terminal_name': 'Terminal Name',
    'service_code': 'Service Code',
    'service_name': 'Service Name', 
    'Arrival Voyage No.': 'Arrival Voyage No.',
    'estimated_dates.arrival_date': 'ETA',
    'actual_dates.arrival_date': 'ATA', 
    'estimated_dates.berth_date': 'ETB',
    'actual_dates.berth_date': 'ATB', 
    'Departure Voyage No.': 'Departure Voyage No.',
    'estimated_dates.departure_date': 'ETD',
    'actual_dates.departure_date': 'ATD',
    'updated_at': 'Updated At'
})

# COMMAND ----------

# Save to CSV
current_datetime = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
output_path = f"/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_final/trial_searates_ship_schedule_port_cleaned_{current_datetime}.csv"
final_df.to_csv(output_path, index=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## D. Schedules by Vessel

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Retrieve JSON file

# COMMAND ----------

# Define the directory and file pattern
directory = "/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_original/"
current_date = datetime.now().strftime("%Y-%m-%d")
file_pattern = r"trial_searates_ship_schedule_vessel_{current_date}_*\.json"

# COMMAND ----------

# List all files in the directory
files = os.listdir(directory)
file_pattern_regex = fr"^trial_searates_ship_schedule_vessel_{current_date}_.*\.json$"
matching_files = [f for f in files if re.match(file_pattern_regex, f)]

if not matching_files:
    print("No files found.")
else:
    all_schedules = []
    for fname in matching_files:
        file_path = os.path.join(directory, fname)
        with open(file_path, "r") as f:
            data = json.load(f)
            # Adjust this line if your JSON structure is different
            all_schedules.extend(data['data']['schedules'])
    # Now all_schedules contains schedules from all files
    df = pd.json_normalize(all_schedules, sep='.')

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Data exploration
# MAGIC for legs & cut off dates field

# COMMAND ----------

# Flatten the 'schedules' section
df = pd.json_normalize(all_schedules, sep='.')

# COMMAND ----------

# Explode calling ports
calling_ports_df = pd.json_normalize(df['calling_ports'].explode(), sep='.')
calling_ports_df['schedule_id'] = df['schedule_id'].repeat(df['calling_ports'].str.len()).values

# COMMAND ----------

# Explode voyages inside each calling_port 
voyages_exploded = calling_ports_df.explode('voyages').reset_index(drop=True)

# If voyages is a dict, expand it to columns
voyages_details = pd.json_normalize(voyages_exploded['voyages'])
voyages_exploded = pd.concat([voyages_exploded.drop(columns=['voyages']), voyages_details], axis=1)

# Pivot so each voyage type (arrival/departure) is a column
voyages_pivot = voyages_exploded.pivot_table(
    index=['schedule_id', 'order_id'],
    columns='name',
    values='voyage',
    aggfunc='first'
).reset_index()

# Merge back with calling_ports_df (one row per port call)
final_ports_df = pd.merge(
    calling_ports_df,
    voyages_pivot,
    on=['schedule_id', 'order_id'],
    how='left'
)

# COMMAND ----------

# print(final_ports_df.columns.tolist())

# COMMAND ----------

# Explode cut_off_dates from calling_ports_df
cut_off_df = calling_ports_df[['schedule_id', 'order_id', 'cut_off_dates']].explode('cut_off_dates').reset_index(drop=True)
cut_off_df = pd.concat([
    cut_off_df.drop(['cut_off_dates'], axis=1),
    cut_off_df['cut_off_dates'].apply(pd.Series)
], axis=1)
cut_off_df = cut_off_df.rename(columns={'name': 'cut_off_name', 'date': 'cut_off_date'})

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Data cleaning
# MAGIC

# COMMAND ----------

# Print distinct field names in 'cut_off_name' 
distinct_names = cut_off_df['cut_off_name'].unique()
print(distinct_names)

# COMMAND ----------

# Standardize the cut_off_name using a mapping dictionary
standardized_fields = {
    "Shipping Instruction Acceptance" : "SI cut-off",
    "Shipping Instruction Cut-off" : "SI cut-off",
    "Shipping Instructions Deadline" : "SI cut-off",
    "SI Cut-off" : "SI cut-off",
    "Advance Filing Cut Off" : "AMS Filling cut-off",
    "Advance Filing Cut-off" : "AMS Filling cut-off",
    "Shipping Instructions Deadline for Advance Manifest Cargo" : "AMS Filling cut-off",
    'Commercial Verified Gross Mass Deadline' : "VGM cut-off",
    'Verified Gross Mass' : 'VGM cut-off',
    'VGM' : 'VGM cut-off',
    'VGM Cut off' : "VGM cut-off",
    "VGM Cut-off" : "VGM cut-off",
    "VGM Cut-off Date" : "VGM cut-off",
    "Doc Cut off" : "BL/Documentation cut-off",
    "Document Closure" : "BL/Documentation cut-off",
    "Document Cut-off Time" : "BL/Documentation cut-off",
    "Documentation Cut Off" : "BL/Documentation cut-off",
    "Shipping Instruction Filing Acceptance" : "BL/Documentation cut-off",
    "Shipping Instruction Filing Cut-off" : "BL/Documentation cut-off",
    # "Earliest Receiving Date" : "CY Earliest gate-in", #if require to include in the dashboard only add
    "Cargo Cut-off" : "CY Delivery cut-off",
    "Cargo Cut-off Time" : "CY Delivery cut-off",
    "Commercial Cargo Cutoff" : "CY Delivery cut-off",
    "Cut-off Date" : "CY Delivery cut-off",
    "CY Cut-off" : "CY Delivery cut-off",
    "FCL" : "CY Delivery cut-off",
    "Port Cut Off" : "CY Delivery cut-off",
    "Port Cut-off" : "CY Delivery cut-off",
    "Special Booking Acceptance" : "DG Booking cut-off",
    "Special Booking Cut-off" : "DG Booking cut-off",
    "Special Booking Cut-off Date" : "DG Booking cut-off",
    "DG": "DG Delivery cut-off",
    "DG Cut-off": "DG Delivery cut-off"
    # Add more mappings as needed
}

# Standardize the cut_off_name using your mapping dictionary (as before)
cut_off_df['standardized_name'] = cut_off_df['cut_off_name'].map(standardized_fields).fillna(cut_off_df['cut_off_name'])

# Pivot so each standardized_name is a column, filled with the date
pivot_df = cut_off_df.pivot_table(
    index=['schedule_id', 'order_id'],
    columns='standardized_name',
    values='cut_off_date',
    aggfunc='first'
).reset_index()

# COMMAND ----------

# Merge calling_ports_df and pivot_df on schedule_id and order_id
merged_df = pd.merge(final_ports_df, pivot_df, on=['schedule_id', 'order_id'], how='left')

# Merge with schedule-level info if needed
schedule_cols = [col for col in df.columns if col not in ['calling_ports']]
schedules_info = df[schedule_cols]
final_df = pd.merge(merged_df, schedules_info, on='schedule_id', how='left')

# COMMAND ----------

# print(final_df.columns.tolist())

# COMMAND ----------

# List of columns to drop
cols_to_drop = [
'voyages', 'cut_off_dates', 'arrival local', 'departure local', 'Cargo Operation Commence',	'Cargo Operation Complete',	'Custom Cut-off', 'Standard Booking Cut-off', 'all_voyages'
]

# Drop unwanted columns (ignore errors if column not present)
final_df = final_df.drop(columns=cols_to_drop, errors='ignore')

# COMMAND ----------

print(final_df.columns.tolist())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Save cleaned data to CSV file

# COMMAND ----------

# Define the desired column order
desired_order = [
'schedule_id', 'carrier_name', 'carrier_scac', 'vessel_imo', 'vessel_name', 'service_code', 'service_name', 'order_id', 'port_locode', 'port_name', 'terminal_code', 'terminal_name', 'skip','arrival', 'estimated_dates.arrival_date', 'actual_dates.arrival_date', 'estimated_dates.berth_date', 'actual_dates.berth_date', 'departure', 'estimated_dates.departure_date', 'actual_dates.departure_date', 'SI cut-off', 'AMS Filling cut-off','BL/Documentation cut-off', 'VGM cut-off','CY Delivery cut-off', 'DG Booking cut-off','updated_at'
]

# Reorder columns (keep only those that exist in the DataFrame)
final_df = final_df[[col for col in desired_order if col in final_df.columns]]

# COMMAND ----------

# Rename field name columns
final_df = final_df.rename(columns={
'schedule_id' : 'Schedule ID',
'carrier_name' : 'Carrier Name', 
'carrier_scac' : 'Carrier SCAC', 
'vessel_imo' : 'Vessel IMO', 
'vessel_name' : 'Vessel Name',  
'service_code' : 'Service Code', 
'service_name' : 'Service Name', 
'order_id' : 'Vessel Sequence',
'port_locode' : 'Port LOCODE', 
'port_name' : 'Port Name', 
'terminal_code' : 'Terminal Code', 
'terminal_name' : 'Terminal Name', 
'skip' : 'Vessel Status',
'arrival' : 'Arrival Voyage No.', 
'estimated_dates.arrival_date' : 'ETA', 
'actual_dates.arrival_date' : 'ATA', 
'estimated_dates.berth_date' : 'ETB', 
'actual_dates.berth_date' : 'ATB', 
'departure' : 'Departure Voyage No.', 
'estimated_dates.departure_date' : 'ETD', 
'actual_dates.departure_date' : 'ATD', 
'SI cut-off' : 'SI cut-off', 
'AMS Filling cut-off' : 'AMS Filling cut-off',
'BL/Documentation cut-off' : 'BL/Documentation cut-off', 
'VGM cut-off' : 'VGM cut-off',
'CY Delivery cut-off' : 'CY Delivery cut-off', 
'DG Booking cut-off' : 'DG Booking cut-off',
'updated_at' : 'Update at'
})

# COMMAND ----------

# Save to CSV
current_datetime = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
output_path = f"/dbfs/mnt/data/project/kl_lct/vessel_schedules/searates/zip_files_final/trial_searates_ship_schedule_vessel_cleaned_{current_datetime}.csv"
final_df.to_csv(output_path, index=False)