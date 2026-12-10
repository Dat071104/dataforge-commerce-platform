"""Schema Registry Protobuf compatibility probe for the Week 8 lab."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import requests

PROTOBUF_V1 = """syntax = "proto3";
package dataforge.streaming;

message CustomerEvent {
  string customer_id = 1;
}
"""

PROTOBUF_V2_COMPATIBLE = """syntax = "proto3";
package dataforge.streaming;

message CustomerEvent {
  string customer_id = 1;
  optional string region = 2;
}
"""

PROTOBUF_V3_INCOMPATIBLE = """syntax = "proto3";
package dataforge.streaming;

message CustomerEvent {
  int32 customer_id = 1;
}
"""

_SAFE_SUBJECT = re.compile(r"^[a-zA-Z0-9._-]{1,180}$")
_CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


def _request(session: Any, method: str, url: str, **kwargs: Any) -> dict[str, Any]:
    response = session.request(method, url, timeout=10, **kwargs)
    try:
        body = response.json()
    except ValueError:
        body = {"text": response.text[:1000]}
    return {"status_code": int(response.status_code), "body": body}


def run_protobuf_compatibility(
    *,
    registry_url: str,
    subject: str | None = None,
    receipt_path: Path | None = None,
    session: Any | None = None,
) -> dict[str, Any]:
    """Register a Protobuf subject with BACKWARD compatibility and test both directions."""
    if not subject:
        subject = f"m7-protobuf-{uuid4().hex[:12]}-value"
    if not _SAFE_SUBJECT.fullmatch(subject):
        raise ValueError("subject contains characters that are not safe for a local lab")
    client = requests.Session() if session is None else session
    base = registry_url.rstrip("/")
    encoded = quote(subject, safe="")
    headers = {"Content-Type": _CONTENT_TYPE}
    steps: list[dict[str, Any]] = []

    compatibility = _request(
        client,
        "PUT",
        f"{base}/config/{encoded}",
        json={"compatibility": "BACKWARD"},
        headers=headers,
    )
    steps.append(
        {
            "label": "Protobuf emulator subject compatibility",
            "request": {
                "method": "PUT",
                "path": f"/config/{encoded}",
                "body": {"compatibility": "BACKWARD"},
            },
            "response": compatibility,
        }
    )
    if compatibility["status_code"] not in {200, 201}:
        raise RuntimeError(
            "Schema Registry did not accept BACKWARD compatibility for the Protobuf subject"
        )

    base_request = {"schemaType": "PROTOBUF", "schema": PROTOBUF_V1}
    base_registration = _request(
        client,
        "POST",
        f"{base}/subjects/{encoded}/versions",
        json=base_request,
        headers=headers,
    )
    steps.append(
        {
            "label": "Protobuf emulator base registration",
            "request": {
                "method": "POST",
                "path": f"/subjects/{encoded}/versions",
                "body": base_request,
            },
            "response": base_registration,
        }
    )
    if base_registration["status_code"] not in {200, 201}:
        raise RuntimeError("Schema Registry rejected the Protobuf base schema")

    compatible_request = {"schemaType": "PROTOBUF", "schema": PROTOBUF_V2_COMPATIBLE}
    compatible_response = _request(
        client,
        "POST",
        f"{base}/subjects/{encoded}/versions",
        json=compatible_request,
        headers=headers,
    )
    steps.append(
        {
            "label": "Protobuf emulator compatible optional field",
            "request": {
                "method": "POST",
                "path": f"/subjects/{encoded}/versions",
                "body": compatible_request,
            },
            "response": compatible_response,
        }
    )
    if compatible_response["status_code"] not in {200, 201}:
        raise RuntimeError("BACKWARD-compatible Protobuf change was not accepted")

    incompatible_request = {"schemaType": "PROTOBUF", "schema": PROTOBUF_V3_INCOMPATIBLE}
    incompatible_response = _request(
        client,
        "POST",
        f"{base}/subjects/{encoded}/versions",
        json=incompatible_request,
        headers=headers,
    )
    steps.append(
        {
            "label": "Protobuf emulator incompatible field type",
            "request": {
                "method": "POST",
                "path": f"/subjects/{encoded}/versions",
                "body": incompatible_request,
            },
            "response": incompatible_response,
        }
    )
    if incompatible_response["status_code"] != 409:
        raise AssertionError(
            "incompatible Protobuf change must be rejected with HTTP 409; "
            f"got {incompatible_response['status_code']}"
        )

    receipt = {
        "schema_version": 1,
        "environment_label": "Schema Registry local emulator",
        "compatibility": "BACKWARD",
        "compatible_change_accepted": True,
        "incompatible_change_status": 409,
        "steps": steps,
    }
    if receipt_path is not None:
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8"
        )
    if session is None:
        client.close()
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-url", default="http://localhost:18081")
    parser.add_argument("--subject")
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    receipt = run_protobuf_compatibility(
        registry_url=args.registry_url,
        subject=args.subject,
        receipt_path=args.receipt,
    )
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
