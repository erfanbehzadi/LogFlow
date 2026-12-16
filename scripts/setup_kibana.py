from __future__ import annotations

import json
import os
import time

import requests

BASE_URL = os.getenv("KIBANA_URL", "http://kibana:5601").rstrip("/")
HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}


def wait_for_kibana() -> None:
    deadline = time.monotonic() + 180
    last_error = None
    while time.monotonic() < deadline:
        try:
            response = requests.get(f"{BASE_URL}/api/status", timeout=5)
            if response.ok:
                return
            last_error = response.status_code
        except requests.RequestException as exc:
            last_error = exc
        time.sleep(3)
    raise RuntimeError(f"Kibana did not become ready: {last_error}")


def request_saved_object(object_type: str, object_id: str, payload: dict) -> None:
    response = requests.post(
        f"{BASE_URL}/api/saved_objects/{object_type}/{object_id}",
        params={"overwrite": "true"},
        headers=HEADERS,
        json=payload,
        timeout=20,
    )
    response.raise_for_status()


def main() -> None:
    wait_for_kibana()

    existing = requests.get(f"{BASE_URL}/api/data_views", headers=HEADERS, timeout=10)
    existing.raise_for_status()
    views = existing.json().get("data_view", [])
    if not any(view.get("id") == "logflow-logs-view" for view in views):
        response = requests.post(
            f"{BASE_URL}/api/data_views/data_view",
            headers=HEADERS,
            json={
                "data_view": {
                    "id": "logflow-logs-view",
                    "name": "LogFlow Events",
                    "title": "logflow-logs-*",
                    "timeFieldName": "@timestamp",
                }
            },
            timeout=20,
        )
        response.raise_for_status()

    search_source = {
        "query": {"query": "", "language": "kuery"},
        "filter": [],
        "index": "logflow-logs-view",
    }
    search_payload = {
        "attributes": {
            "title": "LogFlow - All Events",
            "description": "All validated application and pipeline events.",
            "columns": [
                "@timestamp",
                "service",
                "level",
                "event_type",
                "message",
                "request_id",
            ],
            "sort": [["@timestamp", "desc"]],
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(search_source, separators=(",", ":"))
            },
        },
        "references": [
            {
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
                "id": "logflow-logs-view",
            }
        ],
    }
    request_saved_object("search", "logflow-all-events", search_payload)

    panel = {
        "panelIndex": "1",
        "gridData": {"x": 0, "y": 0, "w": 48, "h": 18, "i": "1"},
        "version": "9.0.0",
        "type": "search",
        "panelRefName": "panel_0",
        "embeddableConfig": {},
    }
    dashboard_payload = {
        "attributes": {
            "title": "LogFlow - Operations Overview",
            "description": "Recent application events collected through RabbitMQ and Vector.",
            "panelsJSON": json.dumps([panel], separators=(",", ":")),
            "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": False, "hidePanelTitles": False}
            ),
            "version": 1,
            "timeRestore": True,
            "timeFrom": "now-24h",
            "timeTo": "now",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []}
                )
            },
        },
        "references": [
            {"name": "panel_0", "type": "search", "id": "logflow-all-events"}
        ],
    }
    request_saved_object("dashboard", "logflow-overview", dashboard_payload)

    verify = requests.get(
        f"{BASE_URL}/api/saved_objects/dashboard/logflow-overview",
        headers=HEADERS,
        timeout=10,
    )
    verify.raise_for_status()
    print("Kibana initialized: data view, saved search, and dashboard are ready.", flush=True)


if __name__ == "__main__":
    main()
