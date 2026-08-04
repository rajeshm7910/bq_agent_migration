import pytest
from unittest.mock import MagicMock, patch
from google.cloud import bigquery
from bq_dataset_migration import rewrite_sql, migrate_dataset


def test_rewrite_sql():
    src_proj = "source-project"
    tgt_proj = "target-project"
    src_ds = "source_ds"
    tgt_ds = "target_ds"
    
    # Standard view query
    sql = "SELECT * FROM `source-project.source_ds.table_a` WHERE id = 1"
    expected = "SELECT * FROM `target-project.target_ds.table_a` WHERE id = 1"
    assert rewrite_sql(sql, src_proj, tgt_proj, src_ds, tgt_ds) == expected
    
    # Substring matching (should not replace partial matches)
    sql_suffix = "SELECT * FROM `source-project-suffix.source_ds_suffix.table`"
    assert rewrite_sql(sql_suffix, src_proj, tgt_proj, src_ds, tgt_ds) == sql_suffix


@patch("bq_dataset_migration.bigquery.Client")
def test_migrate_dataset(mock_client_class):
    mock_client = MagicMock()
    mock_client_class.return_value = mock_client
    
    # Set up source dataset mock
    mock_src_dataset = MagicMock()
    mock_src_dataset.location = "US"
    mock_src_dataset.description = "Source Description"
    mock_src_dataset.labels = {"env": "prod"}
    mock_client.get_dataset.side_effect = [
        mock_src_dataset,          # First call: get_dataset(source) -> success
        Exception("Not found"),    # Second call: get_dataset(target) -> raises error (triggers create)
    ]
    
    # Set up tables mock (1 table, 1 view)
    mock_table = MagicMock(spec=bigquery.Table)
    mock_table.table_id = "my_table"
    mock_table.table_type = "TABLE"
    mock_table.reference = bigquery.TableReference.from_string("source-project.source_ds.my_table")
    
    mock_view = MagicMock(spec=bigquery.Table)
    mock_view.table_id = "my_view"
    mock_view.table_type = "VIEW"
    mock_view.view_query = "SELECT * FROM `source-project.source_ds.my_table`"
    mock_view.description = "View Description"
    mock_view.labels = {"type": "view"}
    mock_view.reference = bigquery.TableReference.from_string("source-project.source_ds.my_view")
    
    mock_client.list_tables.return_value = [mock_table, mock_view]
    mock_client.get_table.side_effect = [mock_table, mock_view]
    
    # Set up models mock (empty)
    mock_client.list_models.return_value = []
    
    # Set up routines mock (1 routine)
    mock_routine_item = MagicMock()
    mock_routine_item.reference = bigquery.RoutineReference.from_string("source-project.source_ds.my_routine")
    
    mock_routine = MagicMock(spec=bigquery.Routine)
    mock_routine.routine_id = "my_routine"
    mock_routine.type_ = "SCALAR_FUNCTION"
    mock_routine.language = "SQL"
    mock_routine.arguments = []
    mock_routine.return_type = None
    mock_routine.body = "SELECT 42"
    mock_routine.description = "Routine Description"
    
    mock_client.list_routines.return_value = [mock_routine_item]
    mock_client.get_routine.return_value = mock_routine
    
    # Set up mock copy job response
    mock_copy_job = MagicMock()
    mock_client.copy_table.return_value = mock_copy_job
    
    # Run the migration
    migrate_dataset(
        src_proj="source-project",
        src_ds="source_ds",
        tgt_proj="target-project",
        tgt_ds="target_ds",
        location="US",
        replace_in_views=True
    )
    
    # Assertions
    mock_client.create_dataset.assert_called_once()
    mock_client.copy_table.assert_called_once()
    mock_client.create_table.assert_called_once() # Should recreate the view
    mock_client.create_routine.assert_called_once() # Should recreate the routine
    mock_copy_job.result.assert_called_once() # Blocks on copy job completion
