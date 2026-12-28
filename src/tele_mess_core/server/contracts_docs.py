from __future__ import annotations

import json
from typing import Any

from tele_mess_core.server.contracts_schemas import SCHEMAS


def _contracts_mod() -> Any:
    import tele_mess_core.server.contracts as contracts_mod
    return contracts_mod


def _to_openapi_31_schema(node: Any) -> Any:
    """Convert internal OpenAPI-3.0-style nullable markers to OpenAPI 3.1 / JSON Schema Draft 2020-12."""
    if isinstance(node, list):
        return [_to_openapi_31_schema(item) for item in node]
    if not isinstance(node, dict):
        return node
    converted = {
        key: _to_openapi_31_schema(value)
        for key, value in node.items()
        if key != "nullable"
    }
    if node.get("nullable") is not True:
        return converted
    if "$ref" in converted:
        ref_value = converted.pop("$ref")
        result: dict[str, Any] = {"anyOf": [{"$ref": ref_value}, {"type": "null"}]}
        result.update(converted)
        return result
    if "type" in converted:
        value_type = converted["type"]
        if isinstance(value_type, str):
            converted["type"] = [value_type, "null"]
        elif isinstance(value_type, list) and "null" not in value_type:
            converted["type"] = [*value_type, "null"]
        if "enum" in converted and None not in converted["enum"]:
            converted["enum"] = [*converted["enum"], None]
        return converted
    return {"anyOf": [converted, {"type": "null"}]}


def openapi_document() -> dict[str, Any]:
    paths: dict[str, Any] = {}
    for endpoint in _contracts_mod().API_ENDPOINTS:
        path_item = paths.setdefault(endpoint.path, {})
        path_item[endpoint.method.lower()] = _openapi_operation(endpoint)
    return {
        "openapi": "3.1.0",
        "info": {
            "title": "tele-mess-core API",
            "version": _contracts_mod().API_CONTRACT_VERSION,
            "x-contract-hash": _contracts_mod().API_CONTRACT_HASH,
        },
        "servers": [{"url": "http://127.0.0.1:8765"}],
        "paths": paths,
        "components": {
            "securitySchemes": {
                "BearerAuth": {"type": "http", "scheme": "bearer"},
                "ApiTokenAuth": {"type": "apiKey", "in": "header", "name": "X-Api-Token"},
            },
            "schemas": {name: _to_openapi_31_schema(schema) for name, schema in SCHEMAS.items()},
        },
    }


def _openapi_operation(endpoint: ApiEndpoint) -> dict[str, Any]:
    operation: dict[str, Any] = {
        "operationId": endpoint.id(),
        "summary": endpoint.summary,
        "tags": [endpoint.tag],
        "responses": _openapi_responses(endpoint),
    }
    if endpoint.auth:
        operation["security"] = [{"BearerAuth": []}, {"ApiTokenAuth": []}]
    if endpoint.query:
        operation["parameters"] = [_openapi_param(param) for param in endpoint.query]
    if endpoint.body_schema:
        operation["requestBody"] = {
            "required": True,
            "content": {
                "application/json": {
                    "schema": {"$ref": f"#/components/schemas/{endpoint.body_schema}"}
                }
            },
        }
    if endpoint.notes:
        operation["description"] = endpoint.notes
    return operation


def _openapi_param(param: ApiParam) -> dict[str, Any]:
    schema: dict[str, Any] = {"type": param.type}
    if param.default is not None:
        schema["default"] = param.default
    if param.enum:
        schema["enum"] = list(param.enum)
    return {
        "name": param.name,
        "in": "query",
        "required": param.required,
        "description": param.description,
        "schema": schema,
    }


def _openapi_responses(endpoint: ApiEndpoint) -> dict[str, Any]:
    responses: dict[str, Any] = {
        str(endpoint.status): {
            "description": "OK",
        },
        "400": {
            "description": "Bad request",
            "content": {
                "application/json": {"schema": {"$ref": "#/components/schemas/ErrorResponse"}}
            },
        },
        "500": {
            "description": "Internal error",
            "content": {
                "application/json": {"schema": {"$ref": "#/components/schemas/ErrorResponse"}}
            },
        },
    }
    success = responses[str(endpoint.status)]
    if endpoint.response_schema:
        success["content"] = {
            endpoint.response_content_type: {
                "schema": {"$ref": f"#/components/schemas/{endpoint.response_schema}"}
            }
        }
    elif endpoint.response_content_type == "application/json":
        success["content"] = {
            "application/json": {"schema": {"type": "object"}}
        }
    else:
        success["content"] = {
            endpoint.response_content_type: {
                "schema": {"type": "string", "format": "binary"}
            }
        }
    if endpoint.auth:
        responses["401"] = {
            "description": "Unauthorized",
            "content": {
                "application/json": {"schema": {"$ref": "#/components/schemas/ErrorResponse"}}
            },
        }
    return responses


def markdown_document() -> str:
    lines = [
        "# tele-mess-core API",
        "",
        "This file is generated from `tele_mess_core.server.contracts`.",
        "",
        f"- Contract version: `{_contracts_mod().API_CONTRACT_VERSION}`",
        f"- Contract hash: `{_contracts_mod().API_CONTRACT_HASH}`",
        f"- Runtime manifest: `{_contracts_mod().API_MANIFEST_PATH}`",
        f"- OpenAPI: `{_contracts_mod().OPENAPI_PATH}`",
        "",
        "## Authentication",
        "",
        "Token-protected endpoints accept either `Authorization: Bearer <token>` or `X-Api-Token: <token>`.",
        "The built-in console and generated documentation endpoints are public on the local server.",
        f"`POST {_contracts_mod().MCP_PATH}` also accepts the optional read-only `server.mcp_token`; no other endpoint does.",
        "",
        "## Endpoint Index",
        "",
    ]
    for endpoint in _contracts_mod().API_ENDPOINTS:
        auth = "token" if endpoint.auth else "public"
        lines.append(f"- `{endpoint.method} {endpoint.path}` ({endpoint.tag}, {auth}) - {endpoint.summary}")
    lines.extend(["", "## Endpoints", ""])
    for endpoint in _contracts_mod().API_ENDPOINTS:
        lines.extend(_markdown_endpoint(endpoint))
    lines.extend(["## Schemas", ""])
    for name in sorted(SCHEMAS):
        schema = SCHEMAS[name]
        lines.append(f"### {name}")
        if schema.get("description"):
            lines.extend(["", str(schema["description"])])
        properties = schema.get("properties", {})
        if properties:
            lines.extend(["", "| Field | Type | Required |", "| --- | --- | --- |"])
            required = set(schema.get("required", []))
            for field_name, field_schema in properties.items():
                lines.append(f"| `{field_name}` | `{_schema_type(field_schema)}` | {'yes' if field_name in required else 'no'} |")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _markdown_endpoint(endpoint: ApiEndpoint) -> list[str]:
    lines = [
        f"### {endpoint.method} {endpoint.path}",
        "",
        endpoint.summary,
        "",
        f"- Tag: `{endpoint.tag}`",
        f"- Auth: `{'required' if endpoint.auth else 'public'}`",
        f"- Success: `{endpoint.status}`",
    ]
    if endpoint.query:
        lines.extend(["", "Query parameters:", ""])
        for param in endpoint.query:
            default = f", default `{param.default}`" if param.default is not None else ""
            required = "required" if param.required else "optional"
            description = f" - {param.description}" if param.description else ""
            lines.append(f"- `{param.name}` (`{param.type}`, {required}{default}){description}")
    if endpoint.body_schema:
        lines.extend(["", f"Request body: `{endpoint.body_schema}`"])
    else:
        lines.extend(["", "Request body: none"])
    response = endpoint.response_schema or endpoint.response_content_type
    lines.extend(["", f"Response: `{response}`", ""])
    return lines


def _schema_type(schema: dict[str, Any]) -> str:
    if "$ref" in schema:
        return str(schema["$ref"]).removeprefix("#/components/schemas/")
    if schema.get("type") == "array":
        item = schema.get("items", {})
        if isinstance(item, dict) and "$ref" in item:
            return f"array<{str(item['$ref']).removeprefix('#/components/schemas/')}>"
        return "array"
    schema_type = schema.get("type", "object")
    return " | ".join(schema_type) if isinstance(schema_type, list) else str(schema_type)


def agent_markdown_document() -> str:
    write_endpoints = [endpoint for endpoint in _contracts_mod().API_ENDPOINTS if endpoint.method in {"POST", "PATCH", "DELETE"}]
    lines = [
        "# tele-mess-core Agent API Notes",
        "",
        "This file is generated from `tele_mess_core.server.contracts` for quick agent lookup.",
        "",
        f"- Contract version: `{_contracts_mod().API_CONTRACT_VERSION}`",
        f"- Contract hash: `{_contracts_mod().API_CONTRACT_HASH}`",
        f"- Full reference: `docs/api.md`",
        f"- OpenAPI snapshot: `docs/openapi.json`",
        f"- Runtime manifest: `{_contracts_mod().API_MANIFEST_PATH}`",
        "",
        "## Agent Rules",
        "",
        "- Treat `contracts.py` as the source of truth for endpoint shape.",
        "- When changing an API handler, update the contract and regenerate docs in the same change.",
        "- Do not read or commit local secrets such as `config.yml`, Telegram `.session` files, SQLite archives, media files, tokens, phone numbers, login codes, or 2FA passwords unless the user explicitly asks and the data is needed.",
        "- Token-protected endpoints accept `Authorization: Bearer <token>` or `X-Api-Token: <token>`.",
        f"- `POST {_contracts_mod().MCP_PATH}` is the read-only MCP endpoint; it also accepts `server.mcp_token`, which no other endpoint accepts. Tools live in `server/mcp.py` and are documented in `docs/mcp.md`.",
        "",
        "## Write Endpoints",
        "",
    ]
    for endpoint in write_endpoints:
        body = endpoint.body_schema or "none"
        lines.append(f"- `{endpoint.method} {endpoint.path}` body `{body}` - {endpoint.summary}")
    lines.extend(
        [
            "",
            "## Required Checks",
            "",
            "```bash",
            "tele-mess-core generate-api-docs --check",
            "python -m unittest discover -s tests -v",
            "```",
            "",
        ]
    )
    return "\n".join(lines)


def openapi_json() -> str:
    return json.dumps(openapi_document(), ensure_ascii=False, indent=2, sort_keys=True) + "\n"
