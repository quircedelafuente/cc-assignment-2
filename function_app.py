"""Event-driven sales pipeline: a CSV lands in blob storage, Durable Functions fans the
records out to parallel activities, fans the partial results back in and writes a summary.

Every setting comes from application settings (local.settings.json locally, app settings in
Azure). Nothing here holds a connection string.
"""
import csv
import io
import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timezone

import azure.durable_functions as df
import azure.functions as func
from azure.storage.blob import BlobServiceClient

app = df.DFApp(http_auth_level=func.AuthLevel.FUNCTION)

INPUT_CONTAINER = os.environ.get("INPUT_CONTAINER", "uploads")
OUTPUT_CONTAINER = os.environ.get("OUTPUT_CONTAINER", "summaries")
CHUNK_SIZE = int(os.environ.get("CHUNK_SIZE", "500"))
REQUIRED = ("order_id", "date", "store", "category", "units", "unit_price")


def _blob_service() -> BlobServiceClient:
    # The same storage the host uses; the value is an app setting, never a literal here.
    return BlobServiceClient.from_connection_string(os.environ["AzureWebJobsStorage"])


def _read_rows(container: str, name: str) -> list[dict]:
    data = _blob_service().get_blob_client(container, name).download_blob().readall()
    return list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))


# ---------------------------------------------------------------- triggers (starters)

@app.blob_trigger(arg_name="blob", path="uploads/{name}",
                  connection="AzureWebJobsStorage", source=func.BlobSource.EVENT_GRID)
@app.durable_client_input(client_name="client")
async def on_upload(blob: func.InputStream, client: df.DurableOrchestrationClient):
    """Fires when a file is created in the uploads container (Event Grid source)."""
    name = blob.name.split("/", 1)[1]
    instance_id = await client.start_new(
        "sales_orchestrator", client_input={"container": INPUT_CONTAINER, "name": name})
    logging.info("Blob %s (%s bytes) started orchestration %s", name, blob.length, instance_id)


@app.route(route="start/{name}", methods=["POST"])
@app.durable_client_input(client_name="client")
async def http_start(req: func.HttpRequest, client: df.DurableOrchestrationClient):
    """HTTP starter for local development: Event Grid cannot reach a laptop."""
    name = req.route_params["name"]
    instance_id = await client.start_new(
        "sales_orchestrator", client_input={"container": INPUT_CONTAINER, "name": name})
    return client.create_check_status_response(req, instance_id)


@app.route(route="ping", methods=["GET"])
def ping(req: func.HttpRequest) -> func.HttpResponse:
    """Trivial endpoint used to measure cold and warm start latency."""
    return func.HttpResponse(json.dumps({"ok": True, "pid": os.getpid()}),
                             mimetype="application/json")


# ---------------------------------------------------------------- orchestrator

@app.orchestration_trigger(context_name="context")
def sales_orchestrator(context: df.DurableOrchestrationContext):
    """Deterministic: no I/O, no clock, no randomness. Activities do the work."""
    job = context.get_input()

    # 1. Read the file (I/O belongs in an activity) and split it into chunk descriptors.
    plan = yield context.call_activity("plan_chunks", job)

    # 2. Fan out: schedule every chunk first, then wait for all of them together.
    tasks = [context.call_activity("process_chunk", chunk) for chunk in plan["chunks"]]
    partials = yield context.task_all(tasks)

    # 3. Fan in: merge the partial aggregates.
    summary = merge(partials)
    summary.update({
        "source": f'{job["container"]}/{job["name"]}',
        "chunks": len(plan["chunks"]),
        "chunk_size": plan["chunk_size"],
        "rows_in_file": plan["rows"],
        "orchestration_id": context.instance_id,
        "started_utc": plan["planned_at"],
    })

    # 4. Write the summary (I/O again, so an activity).
    location = yield context.call_activity("write_summary", summary)
    return {"summary": location, "rows": summary["valid_rows"],
            "revenue": summary["revenue"], "chunks": summary["chunks"]}


def merge(partials: list[dict]) -> dict:
    by_cat, by_store = defaultdict(float), defaultdict(float)
    units, valid, invalid = 0, 0, 0
    first, last = None, None
    for p in partials:
        valid += p["valid"]
        invalid += p["invalid"]
        units += p["units"]
        for k, v in p["by_category"].items():
            by_cat[k] += v
        for k, v in p["by_store"].items():
            by_store[k] += v
        if p["first_date"] and (first is None or p["first_date"] < first):
            first = p["first_date"]
        if p["last_date"] and (last is None or p["last_date"] > last):
            last = p["last_date"]
    revenue = round(sum(by_cat.values()), 2)
    return {
        "valid_rows": valid, "invalid_rows": invalid, "units": units,
        "revenue": revenue,
        "revenue_by_category": {k: round(v, 2) for k, v in sorted(by_cat.items())},
        "top_stores": dict(sorted(((k, round(v, 2)) for k, v in by_store.items()),
                                  key=lambda kv: -kv[1])[:5]),
        "date_range": [first, last],
        "worker_pids": sorted({p["pid"] for p in partials}),
        "chunk_seconds": [p["seconds"] for p in partials],
    }


# ---------------------------------------------------------------- activities

@app.activity_trigger(input_name="job")
def plan_chunks(job: dict) -> dict:
    rows = _read_rows(job["container"], job["name"])
    chunks = [{"container": job["container"], "name": job["name"],
               "start": i, "end": min(i + CHUNK_SIZE, len(rows))}
              for i in range(0, len(rows), CHUNK_SIZE)]
    return {"rows": len(rows), "chunk_size": CHUNK_SIZE, "chunks": chunks,
            "planned_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}


@app.activity_trigger(input_name="chunk")
def process_chunk(chunk: dict) -> dict:
    """Validates and aggregates one slice of the file. Independent of every other chunk."""
    t0 = time.perf_counter()
    rows = _read_rows(chunk["container"], chunk["name"])[chunk["start"]:chunk["end"]]
    by_cat, by_store = defaultdict(float), defaultdict(float)
    units = valid = invalid = 0
    first = last = None
    for r in rows:
        try:
            if any(not (r.get(k) or "").strip() for k in REQUIRED):
                raise ValueError("missing field")
            u, price = int(r["units"]), float(r["unit_price"])
            if u <= 0 or price <= 0:
                raise ValueError("non-positive value")
        except ValueError:
            invalid += 1
            continue
        valid += 1
        units += u
        by_cat[r["category"]] += u * price
        by_store[r["store"]] += u * price
        d = r["date"]
        first = d if first is None or d < first else first
        last = d if last is None or d > last else last
    # A small, fixed amount of simulated per-record work, so the parallelism is visible
    # in the timings rather than lost in the noise of a few milliseconds.
    time.sleep(2)
    return {"valid": valid, "invalid": invalid, "units": units,
            "by_category": dict(by_cat), "by_store": dict(by_store),
            "first_date": first, "last_date": last, "pid": os.getpid(),
            "seconds": round(time.perf_counter() - t0, 2)}


@app.activity_trigger(input_name="summary")
def write_summary(summary: dict) -> str:
    """Idempotent: the blob name comes from the source file, so a retry overwrites it."""
    name = summary["source"].split("/", 1)[1].rsplit(".", 1)[0] + ".summary.json"
    svc = _blob_service()
    container = svc.get_container_client(OUTPUT_CONTAINER)
    if not container.exists():
        container.create_container()
    container.upload_blob(name, json.dumps(summary, indent=2), overwrite=True)
    return f"{OUTPUT_CONTAINER}/{name}"
