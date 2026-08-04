#!/usr/bin/env python3
"""
BigQuery Dataset Migration Utility

This script automates the migration of a BigQuery dataset (including tables, views,
machine learning models, and routines) from one GCP project to another.
"""

import argparse
import logging
import re
import sys
from typing import List, Dict, Any

try:
    from google.cloud import bigquery
except ImportError:
    print("Error: The 'google-cloud-bigquery' package is not installed.", file=sys.stderr)
    print("Please install it with: pip install google-cloud-bigquery", file=sys.stderr)
    sys.exit(1)

# Configure Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)


def rewrite_sql(query: str, src_proj: str, tgt_proj: str, src_ds: str, tgt_ds: str) -> str:
    """
    Rewrites a SQL query by replacing occurrences of source project and dataset IDs
    with the target values. Uses lookahead/lookbehind patterns to match exact identifiers.
    """
    if not query:
        return query
    new_query = query
    
    # Replace project ID
    pattern_proj = r'(?<![a-zA-Z0-9_-])' + re.escape(src_proj) + r'(?![a-zA-Z0-9_-])'
    new_query = re.sub(pattern_proj, tgt_proj, new_query)
    
    # Replace dataset ID
    pattern_ds = r'(?<![a-zA-Z0-9_-])' + re.escape(src_ds) + r'(?![a-zA-Z0-9_-])'
    new_query = re.sub(pattern_ds, tgt_ds, new_query)
    
    return new_query


def migrate_dataset(
    src_proj: str,
    src_ds: str,
    tgt_proj: str,
    tgt_ds: str,
    location: str = None,
    replace_in_views: bool = False
) -> None:
    """
    Main function to migrate BigQuery dataset assets (tables, views, models, routines).
    """
    logging.info(f"Starting dataset migration: {src_proj}.{src_ds} -> {tgt_proj}.{tgt_ds}")
    
    client = bigquery.Client()
    
    # 1. Inspect source dataset
    src_dataset_ref = bigquery.DatasetReference(src_proj, src_ds)
    try:
        src_dataset = client.get_dataset(src_dataset_ref)
        logging.info(f"Found source dataset. Location: {src_dataset.location}")
    except Exception as e:
        logging.error(f"Failed to access source dataset: {e}")
        sys.exit(1)
        
    # Resolve target dataset location
    target_location = location or src_dataset.location
    
    # 2. Provision target dataset
    tgt_dataset_ref = bigquery.DatasetReference(tgt_proj, tgt_ds)
    try:
        client.get_dataset(tgt_dataset_ref)
        logging.info(f"Target dataset '{tgt_proj}.{tgt_ds}' already exists.")
    except Exception:
        logging.info(f"Creating target dataset '{tgt_proj}.{tgt_ds}' in location '{target_location}'...")
        target_dataset = bigquery.Dataset(tgt_dataset_ref)
        target_dataset.location = target_location
        # Copy basic settings from source if matching
        if src_dataset.description:
            target_dataset.description = src_dataset.description
        if src_dataset.labels:
            target_dataset.labels = src_dataset.labels
            
        try:
            client.create_dataset(target_dataset)
            logging.info("Target dataset successfully created.")
        except Exception as e:
            logging.error(f"Failed to create target dataset: {e}")
            sys.exit(1)

    # 3. Retrieve all objects in the source dataset
    logging.info("Scanning source dataset for resources...")
    try:
        tables = list(client.list_tables(src_dataset_ref))
        models = list(client.list_models(src_dataset_ref))
        routines = list(client.list_routines(src_dataset_ref))
    except Exception as e:
        logging.error(f"Failed to scan source dataset: {e}")
        sys.exit(1)

    logging.info(f"Found {len(tables)} tables/views, {len(models)} models, and {len(routines)} routines.")

    # 4. Filter tables and views
    tables_to_copy = []
    views_to_recreate = []
    mviews_to_recreate = []
    
    for table_item in tables:
        try:
            full_table = client.get_table(table_item.reference)
            if full_table.table_type == "VIEW":
                views_to_recreate.append(full_table)
            elif full_table.table_type == "MATERIALIZED_VIEW":
                mviews_to_recreate.append(full_table)
            else:
                # "TABLE", "EXTERNAL", etc. are copied via copy_table jobs
                tables_to_copy.append(full_table)
        except Exception as e:
            logging.error(f"Failed to inspect table '{table_item.table_id}': {e}")

    # Track migration results
    success_count = {"TABLE": 0, "VIEW": 0, "MATERIALIZED_VIEW": 0, "MODEL": 0, "ROUTINE": 0}
    failed_count = {"TABLE": 0, "VIEW": 0, "MATERIALIZED_VIEW": 0, "MODEL": 0, "ROUTINE": 0}

    # 5. Submit async copy jobs for Tables and Models
    copy_jobs = {}
    
    # Copy Tables
    for table in tables_to_copy:
        dest_table_ref = bigquery.TableReference(tgt_dataset_ref, table.table_id)
        job_config = bigquery.CopyJobConfig()
        job_config.write_disposition = "WRITE_TRUNCATE"
        
        try:
            job = client.copy_table(table.reference, dest_table_ref, job_config=job_config)
            copy_jobs[table.table_id] = ("TABLE", job)
            logging.info(f"Submitted copy job for table '{table.table_id}' (Job ID: {job.job_id})")
        except Exception as e:
            logging.error(f"Failed to start copy job for table '{table.table_id}': {e}")
            failed_count["TABLE"] += 1
            
    # Copy Models
    for model in models:
        dest_model_ref = bigquery.ModelReference(tgt_dataset_ref, model.model_id)
        try:
            job = client.copy_table(model.reference, dest_model_ref)
            copy_jobs[f"model_{model.model_id}"] = ("MODEL", job)
            logging.info(f"Submitted copy job for model '{model.model_id}' (Job ID: {job.job_id})")
        except Exception as e:
            logging.error(f"Failed to start copy job for model '{model.model_id}': {e}")
            failed_count["MODEL"] += 1

    # Wait for all copy jobs to finish
    for name, (resource_type, job) in copy_jobs.items():
        logging.info(f"Waiting for copy job for {resource_type.lower()} '{name}' to complete...")
        try:
            job.result()
            logging.info(f"Successfully migrated {resource_type.lower()} '{name}'.")
            success_count[resource_type] += 1
        except Exception as e:
            logging.error(f"Job failed for {resource_type.lower()} '{name}': {e}")
            failed_count[resource_type] += 1

    # 6. Recreate Views
    for view in views_to_recreate:
        dest_table_ref = bigquery.TableReference(tgt_dataset_ref, view.table_id)
        new_view = bigquery.Table(dest_table_ref)
        
        # Apply SQL query rewrite if flag set
        sql = view.view_query
        if replace_in_views:
            sql = rewrite_sql(sql, src_proj, tgt_proj, src_ds, tgt_ds)
            
        new_view.view_query = sql
        if view.description:
            new_view.description = view.description
        if view.labels:
            new_view.labels = view.labels
            
        try:
            logging.info(f"Creating view '{view.table_id}'...")
            client.create_table(new_view, exists_ok=True)
            logging.info(f"Successfully recreated view '{view.table_id}'.")
            success_count["VIEW"] += 1
        except Exception as e:
            logging.error(f"Failed to recreate view '{view.table_id}': {e}")
            failed_count["VIEW"] += 1

    # 7. Recreate Materialized Views
    for mview in mviews_to_recreate:
        dest_table_ref = bigquery.TableReference(tgt_dataset_ref, mview.table_id)
        new_mview = bigquery.Table(dest_table_ref)
        
        sql = mview.mview_query
        if replace_in_views:
            sql = rewrite_sql(sql, src_proj, tgt_proj, src_ds, tgt_ds)
            
        new_mview.mview_query = sql
        if mview.description:
            new_mview.description = mview.description
        if mview.labels:
            new_mview.labels = mview.labels
            
        try:
            logging.info(f"Creating materialized view '{mview.table_id}'...")
            client.create_table(new_mview, exists_ok=True)
            logging.info(f"Successfully recreated materialized view '{mview.table_id}'.")
            success_count["MATERIALIZED_VIEW"] += 1
        except Exception as e:
            logging.error(f"Failed to recreate materialized view '{mview.table_id}': {e}")
            failed_count["MATERIALIZED_VIEW"] += 1

    # 8. Recreate Routines (Stored Procedures / User Defined Functions)
    for routine_item in routines:
        try:
            routine = client.get_routine(routine_item.reference)
            dest_routine_ref = bigquery.RoutineReference(tgt_dataset_ref, routine.routine_id)
            
            new_routine = bigquery.Routine(dest_routine_ref)
            new_routine.type_ = routine.type_
            new_routine.language = routine.language
            new_routine.arguments = routine.arguments
            new_routine.return_type = routine.return_type
            
            # Apply SQL query rewrite if flag set
            body = routine.body
            if replace_in_views:
                body = rewrite_sql(body, src_proj, tgt_proj, src_ds, tgt_ds)
                
            new_routine.body = body
            if routine.description:
                new_routine.description = routine.description
            if hasattr(routine, "imported_libraries"):
                new_routine.imported_libraries = routine.imported_libraries
                
            logging.info(f"Creating routine '{routine.routine_id}'...")
            client.create_routine(new_routine, exists_ok=True)
            logging.info(f"Successfully recreated routine '{routine.routine_id}'.")
            success_count["ROUTINE"] += 1
        except Exception as e:
            logging.error(f"Failed to recreate routine '{routine_item.routine_id}': {e}")
            failed_count["ROUTINE"] += 1

    # Print Summary Report
    logging.info("=" * 40)
    logging.info("Dataset Migration Summary Report:")
    logging.info(f"Source: {src_proj}.{src_ds}")
    logging.info(f"Target: {tgt_proj}.{tgt_ds}")
    logging.info("-" * 40)
    for r_type in ["TABLE", "VIEW", "MATERIALIZED_VIEW", "MODEL", "ROUTINE"]:
        total = success_count[r_type] + failed_count[r_type]
        if total > 0:
            logging.info(
                f"{r_type}s: {success_count[r_type]} successfully migrated, "
                f"{failed_count[r_type]} failed out of {total} total."
            )
    logging.info("=" * 40)


def main():
    parser = argparse.ArgumentParser(
        description="Migrate BigQuery datasets across projects and locations."
    )
    parser.add_argument("--source-project", required=True, help="Source GCP Project ID")
    parser.add_argument("--source-dataset", required=True, help="Source BigQuery Dataset ID")
    parser.add_argument("--target-project", required=True, help="Target GCP Project ID")
    parser.add_argument("--target-dataset", required=True, help="Target BigQuery Dataset ID")
    parser.add_argument("--location", default=None, help="Target location (e.g. US, EU, us-central1). Matches source location if omitted.")
    parser.add_argument("--replace-in-views", action="store_true", help="Rewrite SQL query references in views and routines to use target identifiers.")

    args = parser.parse_args()

    migrate_dataset(
        src_proj=args.source_project,
        src_ds=args.source_dataset,
        tgt_proj=args.target_project,
        tgt_ds=args.target_dataset,
        location=args.location,
        replace_in_views=args.replace_in_views
    )


if __name__ == "__main__":
    main()
