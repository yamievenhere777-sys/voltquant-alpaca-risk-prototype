# Runbook

## Purpose

This runbook explains how to set up, run, troubleshoot, and safely hand off the VoltQuant Alpaca paper-trading research prototype.

## Project Layout

- `app/voltquant_scout.py`: main script
- `requirements.txt`: Python dependencies required by the script
- `.env.example`: environment-variable template
- `credentials/`: optional local-only folder for Google Sheets service-account credentials
- `logs/`: local runtime output directory if you choose to store logs there manually

## Local Setup

### 1. Clone And Enter The Project

```bash
git clone <your-repo-url>
cd voltquant-alpaca-risk-prototype
```

### 2. Create The Environment File

Copy the template:

```bash
cp .env.example .env
```

Then edit `.env` and set at minimum:

- `ALPACA_API_KEY`
- `ALPACA_SECRET_KEY`
- `ALPACA_BASE_URL=https://paper-api.alpaca.markets`

Recommended first-run setting:

```env
VQ_MODE=research
```

If you want Google Sheets logging, also set:

- `GOOGLE_CREDS_FILE`
- `GOOGLE_SHEET_NAME`

## Python Environment

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run Locally

Start the prototype:

```bash
python app/voltquant_scout.py
```

Stop it with `Ctrl+C`.

## Docker Build

Build the image from the repository root:

```bash
docker build -t voltquant-alpaca .
```

## Docker Run

Basic run:

```bash
docker run --env-file .env voltquant-alpaca
```

If Google Sheets logging is required in Docker, mount credentials into the container:

```bash
docker run --env-file .env -v "$(pwd)/credentials:/app/credentials:ro" voltquant-alpaca
```

## Common Errors And Fixes

### Alpaca Authentication Fails

Symptoms:

- `Alpaca connection failed`

Checks:

- Confirm the API key and secret are from an Alpaca paper account.
- Confirm the base URL is `https://paper-api.alpaca.markets`.
- Confirm the `.env` file is loaded correctly by your shell or Docker run command.

### Google Sheets Connection Fails

Symptoms:

- `Google Sheets connection failed`

Checks:

- Confirm the JSON file exists at the path in `GOOGLE_CREDS_FILE`.
- Confirm the service account has access to the target spreadsheet.
- Confirm the spreadsheet name in `GOOGLE_SHEET_NAME` is exact.
- In Docker, confirm you mounted `credentials/` into `/app/credentials`.

### No Candidates Are Found

Symptoms:

- Repeated scan cycles with no accepted trades

Checks:

- This can happen legitimately because the filters are strict.
- Confirm the watchlist tickers still have option chains and sufficient liquidity.
- Confirm Yahoo Finance requests and RSS/news requests are reachable from your environment.
- Start in `research` mode first so you can inspect behavior without paper order submission.

### Orders Fail Or Time Out

Symptoms:

- `FAILED_ENTRY`
- `TIMEOUT_CANCEL`
- partial long-only fallback behavior

Checks:

- Paper options availability and permissions can vary by account.
- Limit orders may not fill inside the configured timeout window.
- The code submits spread legs separately, so second-leg failure is a known operational limitation.

### Import Errors

Symptoms:

- `ModuleNotFoundError`

Checks:

- Confirm you activated the virtual environment.
- Re-run `pip install -r requirements.txt`.
- If using Docker, rebuild the image after dependency changes.

## Safe Handoff Checklist

- Remove or rotate any local credentials before sharing the project folder.
- Share `.env.example`, not `.env`.
- Do not send Google credential JSON files over email or commit them to Git.
- Tell the next owner that the project is paper-trading research only.
- Recommend `VQ_MODE=research` for their first run.
- Explain that Google Sheets logging is optional and requires separate setup.
- Point them to this runbook and the README before they edit trading behavior.

## Operational Warning

This project should stay on Alpaca's paper endpoint unless someone intentionally rewrites it. It is not a live-trading deployment and should not be represented as investment advice.
