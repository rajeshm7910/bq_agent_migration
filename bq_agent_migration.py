#!/usr/bin/env python3
"""
BigQuery Data Agent Migration Utility

This script automates the process of exporting, importing, and cloning BigQuery Data Agents
(Conversational Analytics Agents) across Google Cloud projects. It handles API authentication,
datasource reference mapping, and rewriting SQL queries within verified (golden) queries.
"""

import argparse
import json
import logging
import re
import sys
from typing import Dict, Any, Tuple

from google.api_core import client_options
from google.protobuf import json_format

# Import geminidataanalytics library
try:
    from google.cloud import geminidataanalytics_v1 as geminidataanalytics
except ImportError:
    print("Error: The 'google-cloud-geminidataanalytics' package is not installed.", file=sys.stderr)
    print("Please install it with: pip install google-cloud-geminidataanalytics", file=sys.stderr)
    sys.exit(1)

# Configure Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)


def parse_agent_name(name: str) -> Tuple[str, str, str]:
    """
    Parses a full agent resource name into project, location, and agent ID.
    Expected format: projects/{project}/locations/{location}/dataAgents/{agent}
    """
    pattern = r"^projects/([^/]+)/locations/([^/]+)/dataAgents/([^/]+)$"
    match = re.match(pattern, name.strip())
    if not match:
        raise ValueError(
            f"Invalid agent resource name: '{name}'. "
            f"Must match 'projects/{{project}}/locations/{{location}}/dataAgents/{{agent_id}}'"
        )
    return match.group(1), match.group(2), match.group(3)


def get_client(location: str) -> geminidataanalytics.DataAgentServiceClient:
    """
    Returns an initialized client pointing to the correct regional or global endpoint.
    """
    if location == "global":
        endpoint = "geminidataanalytics.googleapis.com"
    else:
        endpoint = f"{location}-geminidataanalytics.googleapis.com"
    
    logging.info(f"Initializing DataAgentServiceClient with endpoint: {endpoint}")
    opts = client_options.ClientOptions(api_endpoint=endpoint)
    return geminidataanalytics.DataAgentServiceClient(client_options=opts)


def parse_map_arg(map_arg) -> Dict[str, str]:
    """
    Parses a mapping list of 'source:target' strings into a dictionary.
    Supports comma-separated inputs and multiple occurrences of the flag.
    """
    mapping = {}
    if not map_arg:
        return mapping
    
    for arg in map_arg:
        for pair in arg.split(','):
            if not pair.strip():
                continue
            parts = pair.split(':')
            if len(parts) == 2:
                mapping[parts[0].strip()] = parts[1].strip()
            else:
                raise argparse.ArgumentTypeError(
                    f"Mapping must be in the format 'source:target', got '{pair}'"
                )
    return mapping


def replace_identifiers(text: str, mapping: Dict[str, str]) -> str:
    """
    Replaces mapped identifiers in text (e.g., SQL queries).
    Uses lookahead/lookbehind to ensure we match full identifiers only
    (not parts of longer names containing dashes/underscores/letters/digits).
    """
    if not text or not mapping:
        return text
    new_text = text
    # Sort mapping by length of keys descending to avoid partial replacement of similar prefix keys
    for src, tgt in sorted(mapping.items(), key=lambda x: len(x[0]), reverse=True):
        pattern = r'(?<![a-zA-Z0-9_-])' + re.escape(src) + r'(?![a-zA-Z0-9_-])'
        new_text = re.sub(pattern, tgt, new_text)
    return new_text


def map_dictionary(
    data: Any,
    project_map: Dict[str, str],
    dataset_map: Dict[str, str],
    table_map: Dict[str, str],
    replace_in_sql: bool = False
) -> None:
    """
    Recursively updates BQ table references and string values in the agent dictionary
    based on the provided mappings.
    """
    if isinstance(data, dict):
        # 1. Update BQ table reference structures
        if "project_id" in data and data["project_id"] in project_map:
            old_proj = data["project_id"]
            data["project_id"] = project_map[old_proj]
            logging.info(f"Mapped BigQuery project_id: {old_proj} -> {data['project_id']}")
            
        if "dataset_id" in data and data["dataset_id"] in dataset_map:
            old_ds = data["dataset_id"]
            data["dataset_id"] = dataset_map[old_ds]
            logging.info(f"Mapped BigQuery dataset_id: {old_ds} -> {data['dataset_id']}")
            
        if "table_id" in data and data["table_id"] in table_map:
            old_tbl = data["table_id"]
            data["table_id"] = table_map[old_tbl]
            logging.info(f"Mapped BigQuery table_id: {old_tbl} -> {data['table_id']}")

        # 2. Recurse into all items and handle strings
        for k, v in list(data.items()):
            if isinstance(v, (dict, list)):
                map_dictionary(v, project_map, dataset_map, table_map, replace_in_sql)
            elif isinstance(v, str):
                if replace_in_sql:
                    # Apply regex mapping to all string values (SQL, instructions, options, etc.)
                    new_val = v
                    new_val = replace_identifiers(new_val, project_map)
                    new_val = replace_identifiers(new_val, dataset_map)
                    new_val = replace_identifiers(new_val, table_map)
                    if new_val != v:
                        data[k] = new_val
                        logging.info(
                            f"Updated SQL/text field '{k}': "
                            f"{repr(v[:50])}... -> {repr(new_val[:50])}..."
                        )
                        
    elif isinstance(data, list):
        for item in data:
            if isinstance(item, (dict, list)):
                map_dictionary(item, project_map, dataset_map, table_map, replace_in_sql)


def clean_read_only_fields(agent_dict: Dict[str, Any]) -> None:
    """
    Removes read-only resource-specific fields from the agent dict
    to prepare it for creation/import in a target location/project.
    """
    fields_to_remove = ["name", "create_time", "update_time"]
    for field in fields_to_remove:
        if field in agent_dict:
            logging.debug(f"Removing read-only field: {field}")
            agent_dict.pop(field)


def run_export(args: argparse.Namespace) -> None:
    """Executes the export subcommand."""
    logging.info(f"Starting export for agent: {args.name}")
    try:
        project, location, agent_id = parse_agent_name(args.name)
    except ValueError as e:
        logging.error(str(e))
        sys.exit(1)
        
    client = get_client(location)
    try:
        agent = client.get_data_agent(name=args.name)
        # Convert to dictionary using json_format. Handles proto-plus wrappers.
        data_agent_class = geminidataanalytics.DataAgent
        if hasattr(data_agent_class, "pb"):
            pb_message = data_agent_class.pb(agent)
        else:
            pb_message = agent
        agent_dict = json_format.MessageToDict(pb_message, preserving_proto_field_name=True)
        
        # Save to output file
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(agent_dict, f, indent=2, ensure_ascii=False)
        logging.info(f"Successfully exported agent metadata to {args.output}")
    except Exception as e:
        logging.error(f"Failed to export agent: {e}")
        sys.exit(1)


def run_import(args: argparse.Namespace) -> None:
    """Executes the import subcommand."""
    logging.info(f"Starting import from {args.input}")
    
    # Parse target parent name
    # Expected: projects/{project}/locations/{location}
    parent_pattern = r"^projects/([^/]+)/locations/([^/]+)$"
    parent_match = re.match(parent_pattern, args.parent.strip())
    if not parent_match:
        logging.error(f"Invalid target parent: '{args.parent}'. Must match 'projects/{{project}}/locations/{{location}}'")
        sys.exit(1)
    
    target_project, target_location = parent_match.group(1), parent_match.group(2)
    
    # Load agent configuration
    try:
        with open(args.input, "r", encoding="utf-8") as f:
            agent_dict = json.load(f)
    except Exception as e:
        logging.error(f"Failed to read input file: {e}")
        sys.exit(1)
        
    # Extract source project name from agent name if present (for auto-mapping)
    src_project = None
    if "name" in agent_dict:
        try:
            src_project, _, _ = parse_agent_name(agent_dict["name"])
        except ValueError:
            pass

    # Clean read-only fields
    clean_read_only_fields(agent_dict)
    
    # Parse maps
    try:
        project_map = parse_map_arg(args.project_map)
        dataset_map = parse_map_arg(args.dataset_map)
        table_map = parse_map_arg(args.table_map)
    except argparse.ArgumentTypeError as e:
        logging.error(str(e))
        sys.exit(1)
        
    # Auto-map source project to target project if different and not explicitly mapped
    if src_project and src_project != target_project and src_project not in project_map:
        logging.info(f"Auto-mapping project: '{src_project}' -> '{target_project}'")
        project_map[src_project] = target_project
        
    # Perform translation mapping
    logging.info("Applying mapping translations...")
    map_dictionary(
        agent_dict,
        project_map,
        dataset_map,
        table_map,
        replace_in_sql=args.replace_in_sql
    )
    
    # Reconstruct the DataAgent proto object
    try:
        data_agent_class = geminidataanalytics.DataAgent
        if hasattr(data_agent_class, "pb"):
            raw_pb_class = data_agent_class.pb()
        else:
            raw_pb_class = data_agent_class
        raw_pb = json_format.ParseDict(agent_dict, raw_pb_class())
        new_agent = data_agent_class.wrap(raw_pb) if hasattr(data_agent_class, "wrap") else raw_pb
    except Exception as e:
        logging.error(f"Failed to parse agent dictionary to Protobuf schema: {e}")
        sys.exit(1)
        
    # Execute create call
    client = get_client(target_location)
    try:
        logging.info(f"Creating new agent '{args.agent_id}' under parent '{args.parent}'...")
        operation = client.create_data_agent(
            parent=args.parent,
            data_agent_id=args.agent_id,
            data_agent=new_agent
        )
        logging.info("Waiting for agent creation operation to complete...")
        response = operation.result()
        logging.info(f"Successfully created agent: {response.name}")
    except Exception as e:
        logging.error(f"Failed to import/create agent: {e}")
        sys.exit(1)


def run_clone(args: argparse.Namespace) -> None:
    """Executes the clone subcommand."""
    logging.info(f"Starting direct clone from {args.source} to {args.target_parent}...")
    
    try:
        src_project, src_location, src_agent_id = parse_agent_name(args.source)
    except ValueError as e:
        logging.error(str(e))
        sys.exit(1)
        
    parent_pattern = r"^projects/([^/]+)/locations/([^/]+)$"
    parent_match = re.match(parent_pattern, args.target_parent.strip())
    if not parent_match:
        logging.error(f"Invalid target parent: '{args.target_parent}'. Must match 'projects/{{project}}/locations/{{location}}'")
        sys.exit(1)
        
    target_project, target_location = parent_match.group(1), parent_match.group(2)
    
    # 1. Export
    src_client = get_client(src_location)
    try:
        logging.info("Fetching source agent config...")
        source_agent = src_client.get_data_agent(name=args.source)
        data_agent_class = geminidataanalytics.DataAgent
        if hasattr(data_agent_class, "pb"):
            pb_message = data_agent_class.pb(source_agent)
        else:
            pb_message = source_agent
        agent_dict = json_format.MessageToDict(pb_message, preserving_proto_field_name=True)
    except Exception as e:
        logging.error(f"Failed to fetch source agent: {e}")
        sys.exit(1)
        
    # 2. Map & Clean
    clean_read_only_fields(agent_dict)
    
    try:
        project_map = parse_map_arg(args.project_map)
        dataset_map = parse_map_arg(args.dataset_map)
        table_map = parse_map_arg(args.table_map)
    except argparse.ArgumentTypeError as e:
        logging.error(str(e))
        sys.exit(1)
        
    # If source and target projects are different, and no explicit project map is set,
    # auto-map source project to target project.
    if src_project != target_project and src_project not in project_map:
        logging.info(f"Auto-mapping project: '{src_project}' -> '{target_project}'")
        project_map[src_project] = target_project
        
    logging.info("Applying mapping translations...")
    map_dictionary(
        agent_dict,
        project_map,
        dataset_map,
        table_map,
        replace_in_sql=args.replace_in_sql
    )
    
    # 3. Create
    try:
        data_agent_class = geminidataanalytics.DataAgent
        if hasattr(data_agent_class, "pb"):
            raw_pb_class = data_agent_class.pb()
        else:
            raw_pb_class = data_agent_class
        raw_pb = json_format.ParseDict(agent_dict, raw_pb_class())
        new_agent = data_agent_class.wrap(raw_pb) if hasattr(data_agent_class, "wrap") else raw_pb
    except Exception as e:
        logging.error(f"Failed to parse agent configuration: {e}")
        sys.exit(1)
        
    target_client = get_client(target_location)
    try:
        logging.info(f"Creating cloned agent '{args.target_agent_id}'...")
        operation = target_client.create_data_agent(
            parent=args.target_parent,
            data_agent_id=args.target_agent_id,
            data_agent=new_agent
        )
        logging.info("Waiting for agent creation operation to complete...")
        response = operation.result()
        logging.info(f"Successfully cloned agent! New agent: {response.name}")
    except Exception as e:
        logging.error(f"Failed to create cloned agent: {e}")
        sys.exit(1)


def run_list(args: argparse.Namespace) -> None:
    """Executes the list subcommand."""
    logging.info(f"Listing agents under parent: {args.parent}")
    
    parent_pattern = r"^projects/([^/]+)/locations/([^/]+)$"
    parent_match = re.match(parent_pattern, args.parent.strip())
    if not parent_match:
        logging.error(f"Invalid parent: '{args.parent}'. Must match 'projects/{{project}}/locations/{{location}}'")
        sys.exit(1)
        
    _, location = parent_match.group(1), parent_match.group(2)
    client = get_client(location)
    try:
        response = client.list_data_agents(parent=args.parent)
        agents = list(response)
        if not agents:
            logging.info("No data agents found in this location.")
            return
        
        logging.info(f"Found {len(agents)} data agent(s):")
        for agent in agents:
            print(f"- {agent.name}")
    except Exception as e:
        logging.error(f"Failed to list agents: {e}")
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        description="CLI tool to migrate BigQuery Data Agents across GCP environments."
    )
    subparsers = parser.add_subparsers(dest="command", required=True, help="Migration Command")
    
    # Subcommand: export
    export_parser = subparsers.add_parser("export", help="Export an agent definition to a local JSON file")
    export_parser.add_name = export_parser.add_argument(
        "--name", required=True,
        help="Full resource name of the source agent, e.g., projects/source-proj/locations/global/dataAgents/my-agent"
    )
    export_parser.add_argument(
        "--output", "-o", required=True,
        help="Path to save the exported JSON configuration"
    )
    
    # Subcommand: import
    import_parser = subparsers.add_parser("import", help="Import an agent from a local JSON file to a target project")
    import_parser.add_argument(
        "--input", "-i", required=True,
        help="Path to the agent JSON configuration file"
    )
    import_parser.add_argument(
        "--parent", required=True,
        help="Target GCP parent path, e.g., projects/target-proj/locations/global"
    )
    import_parser.add_argument(
        "--agent-id", required=True,
        help="Agent ID for the imported agent"
    )
    import_parser.add_argument(
        "--project-map", action="append", default=[],
        help="Project mapping in 'source:target' format. Can be specified multiple times or comma-separated."
    )
    import_parser.add_argument(
        "--dataset-map", action="append", default=[],
        help="Dataset mapping in 'source:target' format. Can be specified multiple times or comma-separated."
    )
    import_parser.add_argument(
        "--table-map", action="append", default=[],
        help="Table mapping in 'source:target' format. Can be specified multiple times or comma-separated."
    )
    import_parser.add_argument(
        "--replace-in-sql", action="store_true",
        help="If set, rewrites SQL query references matching mapped projects, datasets, and tables."
    )
    
    # Subcommand: clone
    clone_parser = subparsers.add_parser("clone", help="Clone an agent directly from source to target project in-memory")
    clone_parser.add_argument(
        "--source", required=True,
        help="Full resource name of the source agent, e.g., projects/source-proj/locations/global/dataAgents/my-agent"
    )
    clone_parser.add_argument(
        "--target-parent", required=True,
        help="Target GCP parent path, e.g., projects/target-proj/locations/global"
    )
    clone_parser.add_argument(
        "--target-agent-id", required=True,
        help="Agent ID for the target cloned agent"
    )
    clone_parser.add_argument(
        "--project-map", action="append", default=[],
        help="Project mapping in 'source:target' format. Can be specified multiple times or comma-separated."
    )
    clone_parser.add_argument(
        "--dataset-map", action="append", default=[],
        help="Dataset mapping in 'source:target' format. Can be specified multiple times or comma-separated."
    )
    clone_parser.add_argument(
        "--table-map", action="append", default=[],
        help="Table mapping in 'source:target' format. Can be specified multiple times or comma-separated."
    )
    clone_parser.add_argument(
        "--replace-in-sql", action="store_true",
        help="If set, rewrites SQL query references matching mapped projects, datasets, and tables."
    )
    
    # Subcommand: list
    list_parser = subparsers.add_parser("list", help="List data agents under a given project and location parent path")
    list_parser.add_argument(
        "--parent", required=True,
        help="GCP parent path to list agents, e.g., projects/my-project/locations/global"
    )
    
    args = parser.parse_args()
    
    if args.command == "export":
        run_export(args)
    elif args.command == "import":
        run_import(args)
    elif args.command == "clone":
        run_clone(args)
    elif args.command == "list":
        run_list(args)


if __name__ == "__main__":
    main()
