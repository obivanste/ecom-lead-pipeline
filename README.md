# ecom-lead-pipeline

A single-script pipeline that finds and qualifies Serbian e-commerce businesses as sales leads — fully automated, resume-safe, and runnable with one command.

## The Idea

Most lead generation tools separate *discovery* from *qualification*. You collect a batch of domains, then run a scraper on them, then manually clean up the output. This project merges those two stages into a single streaming pipeline:

1. **Search** — queries DuckDuckGo (or SerpAPI) with 29 pre-built Serbian e-commerce search queries
2. **Validate** — for each domain found, immediately crawls 16+ pages of the site and scores it
3. **Write** — appends the result to a CSV the moment it's processed

Every domain that gets touched is recorded in `pipeline_state.txt`. If the script is interrupted and restarted, it picks up exactly where it left off — no duplicates, no re-processing.

## What It Targets

Serbian e-commerce websites specifically. The queries, keywords, and signals are tuned for:

- Serbian-language sites with shopping cart / checkout flows
- Sites showing prices in RSD (Serbian Dinar)
- Sites with PIB (Serbian tax ID) or matični broj in their legal pages
- WooCommerce and Shopify stores in the Serbian market
- Shops in Belgrade, Novi Sad, Niš, and other major cities

## Output

Each lead in `leads.csv` includes:

| Field | Description |
|-------|-------------|
| `domain` | Bare domain (e.g. `example.rs`) |
| `url` | Resolved URL (https or http) |
| `email` | Best business contact email found |
| `phone` | Serbian phone number (+381 format) |
| `ecom_score` | Count of e-commerce keyword matches (0–20+) |
| `serbia_score` | Count of Serbia-specific keyword matches (0–20+) |
| `status` | `VALID` / `REVIEW_NO_EMAIL` / `REVIEW_WEAK_SIGNALS` / `SKIP` |
| `instagram` | Instagram profile link if found |
| `facebook` | Facebook page link if found |
| `linkedin` | LinkedIn page link if found |

### Lead Classification

```
VALID               email found + ecom_score >= 2 + serbia_score >= 2
REVIEW_NO_EMAIL     strong signals but no email found
REVIEW_WEAK_SIGNALS email found but low keyword scores
SKIP                unreachable or insufficient signals
```

## Setup

```bash
git clone https://github.com/obivanste/ecom-lead-pipeline.git
cd ecom-lead-pipeline
pip install -r requirements.txt
```

## Usage

```bash
# Run the full pipeline (all 29 queries + directories)
python3 pipeline.py

# Custom output and state file locations
python3 pipeline.py --out my-leads.csv --state my-state.txt

# Skip Instagram and directory sources (faster)
python3 pipeline.py --no-instagram --no-directories

# Use Google results via SerpAPI instead of DuckDuckGo
python3 pipeline.py --serpapi-key YOUR_KEY

# Adjust rate limiting
python3 pipeline.py --delay-min 1.0 --delay-max 3.0

# Verbose logging (your own logs only, third-party TLS noise suppressed)
python3 pipeline.py --verbose

# Use a config file
cp config.example.yaml config.yaml
# Edit config.yaml, then:
python3 pipeline.py --config config.yaml
```

### Resume After Interruption

The pipeline is always resume-safe. Just re-run the same command:

```bash
python3 pipeline.py
# Already-seen domains are automatically skipped
# Output is appended to the existing leads.csv
```

To re-process a specific domain, remove its line from `pipeline_state.txt`.

To start completely fresh, delete both `leads.csv` and `pipeline_state.txt`.

## Search Sources

### E-commerce Queries (24)
Targets sites with Serbian checkout flows, pricing in RSD, delivery terms, and platform signals:

```
"uslovi kupovine" "PIB"          → Terms of purchase + tax ID
"korpa" "RSD"                    → Cart + currency
"plaćanje pouzećem" "korpa"      → Cash on delivery + cart
"woocommerce" site:.rs           → WooCommerce on .rs domains
"shopify" "Srbija" "dostava"     → Shopify stores in Serbia
site:.rs "politika privatnosti" "korpa"   → Legal pages + cart
... (18 more)
```

### Instagram Queries (5)
Finds Serbian Instagram shops and extracts their bio links.

### Business Directories (4)
Scrapes domain links from:
- privredni-imenik.com
- pfrserbia.com
- komora.net
- yell.rs

## Configuration

All CLI flags can be set in a YAML config file:

```yaml
# config.yaml
out: leads.csv
state: pipeline_state.txt
max_results: 30
delay_min: 2.0
delay_max: 5.0
timeout: 15
sleep_min: 0.5
sleep_max: 1.5
user_agent: "YourBot/1.0 (+contact: you@example.com)"
```

## CLI Reference

| Flag | Default | Description |
|------|---------|-------------|
| `--out / -o` | `leads.csv` | Output CSV path |
| `--state` | `pipeline_state.txt` | Seen-domains state file |
| `--config / -c` | — | YAML config file |
| `--serpapi-key` | — | Use SerpAPI (Google); defaults to DuckDuckGo |
| `--no-instagram` | false | Skip Instagram queries |
| `--no-directories` | false | Skip directory scraping |
| `--delay-min/max` | 2.0 / 5.0 | Seconds between search queries |
| `--sleep-min/max` | 0.5 / 1.5 | Seconds between page fetches per domain |
| `--timeout` | 15 | HTTP request timeout (seconds) |
| `--max-results` | 30 | Max domains per search query |
| `--log-file` | — | Also write logs to file |
| `--verbose / -v` | false | Debug logging |

## How It Works Internally

```
for each search query:
    domains = search_duckduckgo(query)      # DDGS library
    for each domain:
        if domain in pipeline_state.txt:
            skip                             # already processed
        mark_seen(domain)                    # write to state file NOW
        result = crawl_site(domain)          # visit 16+ pages
        append result to leads.csv           # flush immediately
        sleep(0.5–1.5s)                      # per-domain delay
    sleep(2–5s)                              # per-query delay

for each business directory:
    same inner loop
```

The state file is written **before** each crawl. This means if the process is killed mid-crawl, that domain is skipped on the next run rather than creating a duplicate CSV row.

## Dependencies

```
aiohttp>=3.8.0        # async HTTP client for site crawling
beautifulsoup4>=4.11.0 # HTML parsing
lxml>=4.9.0           # fast HTML parser backend
pyyaml>=6.0           # config file support
ddgs>=9.0.0           # DuckDuckGo search (no API key needed)
```

## Notes

- SSL certificate verification is disabled to handle Serbian `.rs` sites with self-signed certificates
- The scraper identifies itself with a user-agent string — edit `DEFAULT_USER_AGENT` in `pipeline.py` to add your contact details for responsible scraping
- DuckDuckGo rate limits are respected via configurable delays between queries
- Results include `.ba` (Bosnia) and `.me` (Montenegro) domains alongside `.rs` due to shared language and search results — filter by TLD in the CSV if needed
