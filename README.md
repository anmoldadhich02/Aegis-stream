# AegisStream

A local synthetic payment simulator feeds an explainable risk rule. FastAPI records each decision in SQLite and serves the React dashboard. A payment of USD 1,000 or more goes to review. This threshold is a demonstration rule.

## Run locally

From the project root, create and activate a Python virtual environment, then run:

```sh
python -m pip install -r requirements.txt
(cd dashboard && npm ci && npm run build)
python -m pytest -q
python -m uvicorn api:app
```

Open http://127.0.0.1:8000/ and run `python simulate.py --count 20` in another terminal. Repeat the command to replay the same events. The dashboard reads the latest decisions every two seconds. Set AEGIS_DB to choose a different SQLite database.

## Delivery semantics

An immediate SQLite transaction serializes competing writes. A matching replay returns the saved decision. A changed payload with the same ID returns HTTP 409. A client can retry after a lost response. This local adapter uses no message broker. The rules operate exclusively on synthetic USD payments.
