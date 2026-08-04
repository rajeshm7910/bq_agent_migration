import pytest
from bq_agent_migration import (
    replace_identifiers,
    map_dictionary,
    clean_read_only_fields,
    parse_map_arg,
    parse_agent_name
)

def test_parse_agent_name():
    proj, loc, agent = parse_agent_name("projects/source-p/locations/global/dataAgents/my-agent")
    assert proj == "source-p"
    assert loc == "global"
    assert agent == "my-agent"
    
    with pytest.raises(ValueError):
        parse_agent_name("invalid/format/here")


def test_parse_map_arg():
    # Comma separated
    mapping = parse_map_arg(["p1:p2,p3:p4"])
    assert mapping == {"p1": "p2", "p3": "p4"}
    
    # Multiple arguments
    mapping_mult = parse_map_arg(["p1:p2", "p3:p4"])
    assert mapping_mult == {"p1": "p2", "p3": "p4"}
    
    # Empty
    assert parse_map_arg([]) == {}
    
    # Invalid format raises error
    with pytest.raises(Exception):
        parse_map_arg(["invalid_format"])


def test_replace_identifiers():
    mapping = {"project-a": "project-b", "ds-a": "ds-b"}
    
    # Simple replacement
    sql = "SELECT * FROM `project-a`.ds-a.table_x"
    expected = "SELECT * FROM `project-b`.ds-b.table_x"
    assert replace_identifiers(sql, mapping) == expected
    
    # Hyphenated substring matches (should not replace partial words)
    sql_suffix = "SELECT * FROM `project-a-suffix`.ds-a-suffix"
    assert replace_identifiers(sql_suffix, mapping) == "SELECT * FROM `project-a-suffix`.ds-a-suffix"


def test_map_dictionary():
    agent_dict = {
        "name": "projects/project-a/locations/global/dataAgents/my-agent",
        "data_analytics_agent": {
            "published_context": {
                "system_instruction": "Use project-a data.",
                "datasource_references": {
                    "bq": {
                        "table_references": [
                            {
                                "project_id": "project-a",
                                "dataset_id": "dataset-a",
                                "table_id": "table-a"
                            }
                        ]
                    }
                },
                "verified_queries": [
                    {
                        "query": "What is our revenue?",
                        "sql": "SELECT sum(rev) FROM `project-a`.dataset-a.table-a"
                    }
                ]
            }
        }
    }
    
    project_map = {"project-a": "project-b"}
    dataset_map = {"dataset-a": "dataset-b"}
    table_map = {"table-a": "table-b"}
    
    # Run mapping with replace_in_sql=True
    map_dictionary(
        agent_dict,
        project_map,
        dataset_map,
        table_map,
        replace_in_sql=True
    )
    
    bq_ref = agent_dict["data_analytics_agent"]["published_context"]["datasource_references"]["bq"]["table_references"][0]
    assert bq_ref["project_id"] == "project-b"
    assert bq_ref["dataset_id"] == "dataset-b"
    assert bq_ref["table_id"] == "table-b"
    
    sql_val = agent_dict["data_analytics_agent"]["published_context"]["verified_queries"][0]["sql"]
    assert sql_val == "SELECT sum(rev) FROM `project-b`.dataset-b.table-b"
    
    instr = agent_dict["data_analytics_agent"]["published_context"]["system_instruction"]
    assert instr == "Use project-b data."


def test_clean_read_only_fields():
    d = {
        "name": "projects/p/locations/l/dataAgents/a",
        "create_time": "2026-07-20T00:00:00Z",
        "update_time": "2026-07-20T00:00:00Z",
        "other_field": "val"
    }
    clean_read_only_fields(d)
    assert "name" not in d
    assert "create_time" not in d
    assert "update_time" not in d
    assert d["other_field"] == "val"
