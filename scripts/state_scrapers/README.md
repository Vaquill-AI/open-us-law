# State statute scrapers (37 states)

Scrapers for the compiled statutory code of 37 US states. Each builds
structured `Node` objects and writes them as JSONL via the local sink in
`src/utils/utilityFunctions.py` - no database, no cloud storage, no credentials.

## Run one state

```bash
cd scripts/state_scrapers
OUT_DIR=./data python -m src.scrapers.us.states.ut.statutes.scrapeUT
# -> ./data/us_ut_statutes.jsonl  (one JSON object per statutory node)
```

Swap `ut` / `scrapeUT` for any state (e.g. `ca` / `scrapeCA`).

## Notes

- **Selenium package**: every scraper needs it installed, because
  `src/utils/scrapingHelpers.py` imports it. It is in `requirements.txt`.
- **Selenium states** (AZ, CA, DE, FL) also import it directly. No state
  scraper starts a browser at the moment, so Chrome and chromedriver are not
  needed.
- **US-only sources**: some state sites serve US traffic only. Run those
  scrapers from a US host.
- Output: one JSONL file per state at `$OUT_DIR/us_<state>_statutes.jsonl`,
  one normalized statutory node per line.
