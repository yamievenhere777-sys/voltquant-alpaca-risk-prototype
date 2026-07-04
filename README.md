# VoltQuant Alpaca Risk-Control Prototype

## Overview

VoltQuant Alpaca Risk-Control Prototype is a Python paper-trading research script that scans a fixed macro watchlist plus headline-driven news candidates, evaluates option setups with rule-based filters, and manages open paper positions with predefined exit rules. It is packaged here as a research prototype for GitHub review, not as a production trading system.

## What The Current Code Actually Does

The current implementation lives in `app/voltquant_scout.py` and does the following:

- Connects to an Alpaca account endpoint using the v2 API client.
- Connects to Google Sheets, when credentials are available, to log trades, candidates, rejections, and execution events.
- Builds a verified US-equity symbol universe from Alpaca assets.
- Scans a hardcoded watchlist and Google News RSS / Yahoo Finance-linked headlines for potential catalysts.
- Resolves tickers from headlines and article text with heuristic parsing plus Yahoo Finance search.
- Pulls price history and option chains from Yahoo Finance.
- Scores option candidates using filters such as price history, open interest, bid/ask spread, debit size, Yang-Zhang realized volatility, Black-Scholes fair-value checks, and a composite ranking score.
- In `research` mode, logs candidates without submitting orders.
- In `paper_top_n` and `paper_all` modes, submits limit orders to Alpaca's paper endpoint for long options or debit spreads.
- Monitors open option positions and applies take-profit, hard-stop, and trailing-stop exit logic.

## Why I Built It

I built this prototype to explore whether a single rules-based workflow could combine catalyst discovery, option screening, paper execution, and ongoing risk management in one place. It is intended to demonstrate research process and systems thinking, not to present a finished trading product.

## Tech Stack

- Python
- Alpaca API via `alpaca-trade-api`
- Yahoo Finance market data via `yfinance`
- Numerical analysis with `pandas`, `numpy`, and `scipy`
- Google Sheets logging via `gspread` and `oauth2client`
- Standard-library HTTP and RSS parsing via `urllib` and `xml.etree.ElementTree`
- Docker for repeatable local runs

`python-dotenv` is not used in the current code. Configuration is read directly from environment variables.

## Safety And Risk Controls

The script includes several built-in controls that are present in the current code:

- Paper endpoint configuration only in the documented setup.
- A `research` mode that logs opportunities without placing paper orders.
- Minimum price, open-interest, bid/ask, debit, and relative-spread filters before a candidate is accepted.
- Trade scoring based on option pricing inputs rather than headline matching alone.
- Take-profit, stop-loss, and trailing-stop logic for open option positions.
- Temporary cooldowns after rejections, executions, and closes to avoid immediate re-entry.
- A soft warning when total option premium exposure exceeds the configured threshold.
- Google Sheets logging is optional; the script continues running if Sheets credentials are missing or fail to connect.

## Setup

### 1. Clone The Repository

```bash
git clone <your-repo-url>
cd voltquant-alpaca-risk-prototype
```

### 2. Create Your Environment File

```bash
cp .env.example .env
```

Then edit `.env` and add:

- Alpaca paper API credentials
- The paper base URL
- Optional Google Sheets values if you want spreadsheet logging

For the safest first run, keep:

```env
VQ_MODE=research
```

### 3. Optional Google Sheets Credentials

If you want Sheets logging, place your Google service-account JSON file under `credentials/` and point `GOOGLE_CREDS_FILE` at that path. Do not commit this file.

### 4. Install Dependencies Locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 5. Run The Script

```bash
python app/voltquant_scout.py
```

## Docker

Build the image:

```bash
docker build -t voltquant-alpaca .
```

Run it with your environment file:

```bash
docker run --env-file .env voltquant-alpaca
```

If you also want Google Sheets logging inside the container, mount the credentials directory read-only:

```bash
docker run --env-file .env -v "$(pwd)/credentials:/app/credentials:ro" voltquant-alpaca
```

## Known Limitations

- The project is currently a single long script rather than a modular package.
- There are no automated tests in the repository yet.
- News parsing and company-name resolution are heuristic and may miss or misclassify symbols.
- The script depends on external services and network availability: Alpaca, Yahoo Finance, Google News RSS, and optionally Google Sheets.
- Spread legs are submitted separately, so a second-leg failure can leave a long-only fallback position.
- The default control loop runs indefinitely until interrupted.
- Google Sheets setup is not automatic; it requires separate service-account credentials and spreadsheet access.
- This repository packages the current prototype as-is; it does not claim production readiness.

## Future Improvements

- Split the script into smaller modules for data access, screening, execution, and risk management.
- Add configuration validation so missing credentials fail earlier and more clearly.
- Add automated tests around candidate filtering, symbol parsing, and exit logic.
- Add structured logging and cleaner operational metrics.
- Add a more explicit handoff path for optional integrations such as Google Sheets credentials.

## Disclaimer

This repository is a paper-trading research prototype. It is not financial advice, not an invitation to trade, and not a live-trading product.
