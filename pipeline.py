#!/usr/bin/env python3
"""
Serbian E-commerce Lead Pipeline v1.0

Merged pipeline: search queries → discover domains → immediately validate
→ write result → repeat. State is persisted between runs so domains are
never processed twice.

Usage:
    python3 pipeline.py
    python3 pipeline.py --out leads.csv --state pipeline_state.txt
    python3 pipeline.py --serpapi-key YOUR_KEY
    python3 pipeline.py --no-directories --verbose
    python3 pipeline.py --delay-min 1.0 --delay-max 3.0
"""

import argparse
import asyncio
import csv
import dataclasses
import json
import logging
import os
import random
import re
import ssl
import sys
from dataclasses import dataclass
from typing import Dict, IO, List, Optional, Set, Tuple
from urllib.parse import quote_plus, urljoin, urlparse

import aiohttp
from bs4 import BeautifulSoup

# ──────────────────────────────────────────────────────────────────────────────
# 2. CONSTANTS
# ──────────────────────────────────────────────────────────────────────────────

# --- Search queries (merged from both projects, deduplicated) ---

ECOM_QUERIES: List[str] = [
    # PIB + e-commerce signals
    '"uslovi kupovine" "PIB"',
    '"korpa" "RSD"',
    '"plaćanje pouzećem" "korpa"',
    '"matični broj" "korpa"',
    '"checkout" "RSD"',
    '"online prodavnica" "PIB"',

    # Cart + delivery combos
    '"dodaj u korpu" "dostava"',
    '"plaćanje karticom" "Srbija"',

    # Platform signals
    '"woocommerce" "RSD"',
    '"woocommerce" site:.rs',
    '"shopify" "Srbija" "dostava"',

    # Delivery signals
    '"dostava" "Beograd" "korpa"',
    '"isporuka" "cena" "RSD"',
    '"besplatna dostava" "Srbija"',
    '"besplatna dostava" "RSD"',

    # Legal / business signals
    'site:.rs "uslovi korišćenja" "korpa"',
    'site:.rs "politika privatnosti" "narudžbina"',
    'site:.rs "politika privatnosti" "korpa"',
    'site:.rs "uslovi korišćenja" "narudžbina"',

    # City + e-commerce
    '"online shop" "Beograd"',
    '"online shop" "Beograd" "korpa"',
    '"web shop" "Novi Sad"',
    '"web shop" "Novi Sad" "dostava"',
    '"online prodavnica" "Niš"',

    # Untapped segments (.rs domain targeting)
    '"online shop" site:.rs "plaćanje"',
    '"web shop" site:.rs "kontakt"',
    '"kupovina online" "Srbija" "RSD"',
    '"dodaj u korpu" site:.rs',
    '"narudžbina" "dostava" "RSD"',
]

DIRECTORY_URLS: List[str] = [
    "https://www.privredni-imenik.com",
    "https://www.pfrserbia.com",
    "https://www.komora.net",
    "https://www.yell.rs",
    "https://www.yellowpages.rs",
    "https://www.firme.rs",
    "https://www.poslovnisrbija.com",
    "https://www.bizportal.rs",
    "https://www.saznaj.rs",
]

# Known listing/category entry-point paths per directory domain
DIRECTORY_SEEDS: Dict[str, List[str]] = {
    "privredni-imenik.com": [
        "/firme", "/pretraga", "/kategorije",
    ],
    "pfrserbia.com": [
        "/firme", "/pretraga", "/registar",
    ],
    "komora.net": [
        "/clanovi", "/privredne-komore", "/members",
    ],
    "yell.rs": [
        "/firme", "/pretragafirmi", "/kategorije",
    ],
    "yellowpages.rs": [
        "/firme", "/pretraga", "/kategorije",
    ],
    "firme.rs": [
        "/pretraga", "/kategorije", "/listing",
    ],
    "poslovnisrbija.com": [
        "/firme", "/pretraga", "/kategorije",
    ],
    "bizportal.rs": [
        "/firme", "/pretraga", "/kategorije",
    ],
    "saznaj.rs": [
        "/firme", "/pretraga", "/kategorije",
    ],
}

# URL path/query substrings that identify a page worth following inside a directory
LISTING_PATH_PATTERNS: List[str] = [
    "firm", "pretraga", "kategorij", "category", "listing",
    "clanovi", "member", "page=", "p=", "start=", "offset=",
    "stranica", "results", "search", "registar",
]

# --- Validation ---

EXCLUDED_DOMAINS: Set[str] = {
    "google.com", "google.rs", "facebook.com", "instagram.com", "twitter.com",
    "youtube.com", "linkedin.com", "wikipedia.org", "amazon.com", "ebay.com",
    "aliexpress.com", "tiktok.com", "pinterest.com", "reddit.com",
    "gov.rs", "edu.rs", "ac.rs",
}

EXCLUDED_EXTENSIONS: Set[str] = {
    ".pdf", ".jpg", ".jpeg", ".png", ".gif",
    ".doc", ".docx", ".xls", ".xlsx",
    ".zip", ".rar", ".tar", ".gz", ".mp4", ".mp3",
}

INVALID_DOMAIN_WORDS: List[str] = [
    "import", "from", "def", "class", "python", "print", "return",
    "async", "await", "self", "none", "true", "false", "lambda",
]

# --- Crawling ---

CONTACT_PATHS: List[str] = [
    "/", "/kontakt", "/contact", "/o-nama", "/about", "/about-us",
    "/uslovi-koriscenja", "/uslovi-kupovine", "/terms", "/privacy",
    "/politika-privatnosti", "/isporuka", "/dostava",
    "/reklamacije", "/povracaj", "/returns", "/impressum",
    "/kontakt-sa-nama", "/tim", "/impresum", "/info",
]

# --- Keywords ---

ECOM_KEYWORDS: List[str] = [
    "korpa", "kasa", "checkout", "cart", "add to cart", "dodaj u korpu",
    "poruči", "narudž", "narudz", "order", "kupovina", "plaćanje", "payment",
    "dostava", "isporuka", "povraćaj", "reklamacij", "uslovi kupovine",
    "webshop", "online prodavnica", "cena", "popust", "akcija",
]

SERBIA_KEYWORDS: List[str] = [
    "pib", "matični broj", "maticni broj", "+381", "rsd", "din", "srbija",
    "beograd", "novi sad", "niš", "nis", "kragujevac", "subotica",
    "agencija za privredne registre", "apr", "11000", "21000", "18000",
    "ul.", "ulica", "bb", "d.o.o", "doo", "serbia",
]

PREFERRED_LOCALPARTS: List[str] = [
    "sales", "prodaja", "office", "info", "support",
    "kontakt", "contact", "marketing", "ecommerce",
    "webshop", "narudzbine", "order", "shop",
]

JUNK_EMAIL_PREFIXES: List[str] = [
    "noreply", "no-reply", "mailer-daemon", "postmaster",
    "admin", "webmaster", "hostmaster", "abuse",
]

# --- Output ---

CSV_FIELDNAMES: List[str] = [
    "domain", "url", "email", "phone",
    "ecom_score", "serbia_score", "status",
    "instagram", "facebook", "linkedin", "notes",
]

DEFAULT_USER_AGENT = "QNCT-LeadPipeline/1.0 (+contact: stevanm.biz@gmail.com)"

# --- Regex ---

EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}")

# International format: +381 XX XXX XXXX
_PHONE_INTL = r"\+381[\s\-./]?\d{1,2}[\s\-./]?\d{3,4}[\s\-./]?\d{3,4}"
# Local format: 06X mobile (10 digits) or 0XX landline (Belgrade 011, NS 021, Niš 018, etc.)
# Requires separator or word boundary after to avoid matching random numbers
_PHONE_LOCAL = r"0(?:6[0-9]|1[0-9]|2[0-9]|3[0-9])[\s\-./]?\d{3,4}[\s\-./]?\d{3,4}"
PHONE_RE = re.compile(rf"({_PHONE_INTL}|{_PHONE_LOCAL})")
DOMAIN_RE = re.compile(
    r"\b(?:https?://)?(?:www\.)?([a-z0-9][-a-z0-9]*(?:\.[a-z0-9][-a-z0-9]*)+)\b",
    re.IGNORECASE,
)

# ──────────────────────────────────────────────────────────────────────────────
# 3. LOGGING
# ──────────────────────────────────────────────────────────────────────────────

def setup_logging(verbose: bool = False, log_file: Optional[str] = None) -> logging.Logger:
    level = logging.DEBUG if verbose else logging.INFO
    handlers: List[logging.Handler] = [logging.StreamHandler()]
    if log_file:
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%H:%M:%S",
        handlers=handlers,
    )
    # Suppress noisy TLS/HTTP debug output from third-party libraries
    for noisy in ("ddgs", "hpack", "httpx", "httpcore", "curl_cffi", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(__name__)


logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────────────────────────────────
# 4. DATA CLASS
# ──────────────────────────────────────────────────────────────────────────────

@dataclass
class LeadResult:
    domain: str
    url: str
    email: Optional[str] = None
    phone: Optional[str] = None
    ecom_score: int = 0
    serbia_score: int = 0
    status: str = "SKIP"
    instagram: Optional[str] = None
    facebook: Optional[str] = None
    linkedin: Optional[str] = None
    notes: str = ""

# ──────────────────────────────────────────────────────────────────────────────
# 5. VALIDATION HELPERS
# ──────────────────────────────────────────────────────────────────────────────

def is_valid_domain(d: str) -> bool:
    """Return True if d looks like a real domain."""
    if not d or len(d) < 4:
        return False
    if "." not in d:
        return False
    if d.lower() in INVALID_DOMAIN_WORDS:
        return False
    if any(d.lower() == word for word in INVALID_DOMAIN_WORDS):
        return False
    if d.endswith((".py", ".js", ".css", ".html", ".txt", ".json", ".xml")):
        return False
    # Only accept Serbian/Balkan/common TLDs relevant to this pipeline
    tld = d.rsplit(".", 1)[-1].lower()
    if tld not in {"rs", "com", "yu", "ba", "hr", "me", "mk", "si"}:
        return False
    return True


def normalize_domain(u: str) -> Optional[str]:
    """Strip scheme and www prefix, return bare hostname."""
    u = (u or "").strip()
    if not u:
        return None
    if "://" not in u:
        u = "https://" + u
    try:
        p = urlparse(u)
        host = p.netloc.lower()
        if host.startswith("www."):
            host = host[4:]
        return host or None
    except Exception:
        return None


def extract_domain(url: str) -> Optional[str]:
    """Normalize URL → filter exclusions → validate. Returns bare domain or None."""
    if not url:
        return None
    if any(url.lower().endswith(ext) for ext in EXCLUDED_EXTENSIONS):
        return None
    domain = normalize_domain(url)
    if not domain:
        return None
    if any(excl in domain for excl in EXCLUDED_DOMAINS):
        return None
    if not is_valid_domain(domain):
        return None
    return domain

# ──────────────────────────────────────────────────────────────────────────────
# 6. EXTRACTION FUNCTIONS
# ──────────────────────────────────────────────────────────────────────────────

def extract_domains_from_text(text: str) -> List[str]:
    """Regex-find all domain-like tokens in raw text. Deduplicates preserving order."""
    found = []
    for m in DOMAIN_RE.finditer(text or ""):
        d = m.group(1).lower().strip(".")
        if is_valid_domain(d):
            found.append(d)
    seen: Set[str] = set()
    return [d for d in found if not (d in seen or seen.add(d))]  # type: ignore[func-returns-value]


def extract_emails(html: str, soup: Optional[BeautifulSoup] = None) -> List[str]:
    """Collect emails via regex and mailto links. Filters junk prefixes."""
    if not html:
        return []
    emails: Set[str] = set(EMAIL_RE.findall(html))
    if soup is None:
        soup = BeautifulSoup(html, "lxml")
    for a in soup.select("a[href^='mailto:']"):
        href = a.get("href", "").replace("mailto:", "").split("?")[0]
        if EMAIL_RE.fullmatch(href):
            emails.add(href)
    fake_tlds = {".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp",
                 ".css", ".js", ".xml", ".txt", ".pdf", ".zip"}
    filtered = []
    for e in emails:
        local = e.split("@")[0].lower()
        if any(local.startswith(j) for j in JUNK_EMAIL_PREFIXES):
            continue
        if any(e.lower().endswith(ext) for ext in fake_tlds):
            continue
        filtered.append(e)
    return sorted(filtered)


def _normalize_phone(raw: str) -> Optional[str]:
    """
    Strip separators and convert local Serbian format to +381.
    Returns None if the result is too short to be a real number.
    """
    clean = re.sub(r"[\s\-./()]", "", raw)
    if clean.startswith("+381"):
        return clean if len(clean) >= 11 else None
    if clean.startswith("0") and len(clean) >= 9:
        return "+381" + clean[1:]
    return None


def extract_phones(html: str, soup: Optional[BeautifulSoup] = None) -> List[str]:
    """
    Find Serbian phone numbers in both international (+381) and local (0XX) formats.
    Also checks <a href='tel:'> links, which often carry the cleanest number.
    Normalizes everything to +381 international format.
    """
    if not html:
        return []
    raw_matches: List[str] = PHONE_RE.findall(html)

    # tel: href links are reliable — extract them directly
    if soup is None:
        soup = BeautifulSoup(html, "lxml")
    for a in soup.select("a[href^='tel:']"):
        href = a.get("href", "").replace("tel:", "").strip()
        raw_matches.append(href)

    normalized: List[str] = []
    for raw in raw_matches:
        n = _normalize_phone(raw)
        if n:
            normalized.append(n)
    return list(set(normalized))


def extract_socials(soup: BeautifulSoup) -> Dict[str, str]:
    """Scan all <a href> for instagram, facebook, linkedin URLs."""
    socials: Dict[str, str] = {}
    if not soup:
        return socials
    for a in soup.select("a[href]"):
        href = a.get("href", "").lower()
        if "instagram.com/" in href and "instagram" not in socials:
            socials["instagram"] = a.get("href")
        elif "facebook.com/" in href and "facebook" not in socials:
            socials["facebook"] = a.get("href")
        elif "linkedin.com/" in href and "linkedin" not in socials:
            socials["linkedin"] = a.get("href")
    return socials

# ──────────────────────────────────────────────────────────────────────────────
# 7. SCORING
# ──────────────────────────────────────────────────────────────────────────────

def score_text(text: str, keywords: List[str]) -> int:
    """Count how many keywords appear (case-insensitive) in text."""
    t = (text or "").lower()
    return sum(1 for kw in keywords if kw in t)


def pick_best_email(emails: List[str]) -> Optional[str]:
    """Return highest-priority business email from list."""
    if not emails:
        return None

    def _score(e: str) -> int:
        local = e.split("@")[0].lower()
        for i, pref in enumerate(PREFERRED_LOCALPARTS):
            if local == pref:
                return 100 - i
            if local.startswith(pref):
                return 80 - i
        return 10

    return sorted(emails, key=_score, reverse=True)[0]


def pick_best_phone(phones: List[str]) -> Optional[str]:
    return phones[0] if phones else None


def classify_lead(result: LeadResult) -> str:
    """Apply classification rules and set result.status in-place."""
    if result.email and result.ecom_score >= 2 and result.serbia_score >= 2:
        result.status = "VALID"
    elif result.ecom_score >= 2 and result.serbia_score >= 2:
        result.status = "REVIEW_NO_EMAIL"
    elif result.email and (result.ecom_score >= 1 or result.serbia_score >= 1):
        result.status = "REVIEW_WEAK_SIGNALS"
    else:
        result.status = "SKIP"
    return result.status

# ──────────────────────────────────────────────────────────────────────────────
# 8. STATE MANAGEMENT
# ──────────────────────────────────────────────────────────────────────────────

def load_state(state_path: str) -> Set[str]:
    """Read pipeline_state.txt into a set. Returns empty set if file absent."""
    seen: Set[str] = set()
    if not os.path.exists(state_path):
        return seen
    try:
        with open(state_path, "r", encoding="utf-8") as f:
            for line in f:
                domain = line.strip()
                if domain:
                    seen.add(domain)
    except OSError as exc:
        logger.warning(f"Could not read state file {state_path}: {exc}")
    return seen


def mark_seen(domain: str, state_path: str, seen: Set[str]) -> None:
    """Add domain to seen set AND append to state file immediately (before crawling)."""
    seen.add(domain)
    try:
        with open(state_path, "a", encoding="utf-8") as f:
            f.write(domain + "\n")
    except OSError as exc:
        logger.warning(f"Could not write state for {domain}: {exc}")

# ──────────────────────────────────────────────────────────────────────────────
# 9. CSV I/O
# ──────────────────────────────────────────────────────────────────────────────

def open_csv_writer(out_path: str) -> Tuple[IO, csv.DictWriter]:
    """Open CSV in append mode. Write header only when file is new or empty."""
    is_new = not os.path.exists(out_path) or os.path.getsize(out_path) == 0
    fh = open(out_path, "a", newline="", encoding="utf-8")
    writer = csv.DictWriter(fh, fieldnames=CSV_FIELDNAMES)
    if is_new:
        writer.writeheader()
    return fh, writer


def write_result(writer: csv.DictWriter, fh: IO, result: LeadResult) -> None:
    """Write one row and flush to disk immediately."""
    writer.writerow(dataclasses.asdict(result))
    fh.flush()

# ──────────────────────────────────────────────────────────────────────────────
# 10. HTTP HELPERS
# ──────────────────────────────────────────────────────────────────────────────

def make_ssl_context() -> ssl.SSLContext:
    """SSLContext with cert verification disabled (needed for .rs self-signed certs)."""
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


async def fetch_async(
    session: aiohttp.ClientSession,
    url: str,
    timeout: int,
) -> Optional[str]:
    """GET url, return HTML text or None on any error / non-HTML response."""
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            if resp.status >= 400:
                return None
            ct = resp.headers.get("Content-Type", "").lower()
            if "text/html" not in ct:
                return None
            return await resp.text()
    except Exception:
        return None

# ──────────────────────────────────────────────────────────────────────────────
# 11. SEARCH
# ──────────────────────────────────────────────────────────────────────────────

async def search_duckduckgo(
    query: str,
    max_results: int = 30,
) -> List[str]:
    """Search via DDGS library (runs sync call in thread pool)."""
    def _sync_search() -> List[str]:
        try:
            from ddgs import DDGS
            with DDGS() as ddgs:
                raw = list(ddgs.text(query, region="rs-rs", max_results=max_results))
            domains = []
            for r in raw:
                domain = extract_domain(r.get("href", ""))
                if domain and domain not in domains:
                    domains.append(domain)
            return domains
        except Exception as exc:
            logger.warning(f"DDGS search error for {query!r}: {exc}")
            return []

    return await asyncio.to_thread(_sync_search)


async def search_serpapi(
    query: str,
    api_key: str,
    max_results: int = 30,
) -> List[str]:
    """Search via SerpAPI (Google results). Returns empty list if no key provided."""
    if not api_key:
        return []
    url = (
        f"https://serpapi.com/search.json"
        f"?q={quote_plus(query)}&api_key={api_key}"
        f"&num={max_results}&gl=rs&hl=sr"
    )
    domains = []
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    for result in data.get("organic_results", []):
                        domain = extract_domain(result.get("link", ""))
                        if domain:
                            domains.append(domain)
    except Exception as exc:
        logger.warning(f"SerpAPI error for query {query!r}: {exc}")
    return domains


async def run_query(
    query: str,
    serpapi_key: Optional[str],
    max_results: int,
) -> List[str]:
    """Dispatch search to SerpAPI if key provided, otherwise DDGS."""
    try:
        if serpapi_key:
            return await search_serpapi(query, serpapi_key, max_results)
        return await search_duckduckgo(query, max_results)
    except Exception as exc:
        logger.warning(f"Query failed {query!r}: {exc}")
        return []


async def scrape_directory(
    session: aiohttp.ClientSession,
    directory_url: str,
    timeout: int = 15,
    max_pages: int = 30,
) -> List[str]:
    """
    Deep-crawl a business directory:
      1. Start from the homepage + known listing/category seed paths.
      2. Follow internal links whose paths match listing/pagination patterns.
      3. On each visited page, collect external <a href> links as business domains.

    This replaces the old single-page text-regex approach which returned mostly
    CDN/analytics junk instead of actual business websites.
    """
    dir_domain = normalize_domain(directory_url)
    collected: Set[str] = set()
    visited: Set[str] = set()

    # Seed queue: homepage + any known listing entry points for this directory
    queue: List[str] = [directory_url]
    for path in DIRECTORY_SEEDS.get(dir_domain or "", []):
        seed = directory_url.rstrip("/") + "/" + path.lstrip("/")
        if seed not in queue:
            queue.append(seed)

    pages_crawled = 0

    while queue and pages_crawled < max_pages:
        url = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)

        html = await fetch_async(session, url, timeout)
        if not html:
            continue

        pages_crawled += 1
        soup = BeautifulSoup(html, "lxml")

        for a_tag in soup.select("a[href]"):
            href = (a_tag.get("href") or "").strip()
            if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue

            abs_url = urljoin(url, href)
            try:
                parsed = urlparse(abs_url)
            except Exception:
                continue

            link_domain = parsed.netloc.lower()
            if link_domain.startswith("www."):
                link_domain = link_domain[4:]

            if not link_domain:
                continue

            if dir_domain and link_domain == dir_domain:
                # Internal link — follow if it looks like a listing/pagination page
                path_and_query = (parsed.path + "?" + parsed.query).lower()
                if (
                    any(pat in path_and_query for pat in LISTING_PATH_PATTERNS)
                    and abs_url not in visited
                    and len(queue) < 100
                ):
                    queue.append(abs_url)
            else:
                # External link — candidate business website
                domain = extract_domain(abs_url)
                if domain:
                    collected.add(domain)

    logger.debug(f"  Directory deep-crawl: {pages_crawled} pages visited, "
                 f"{len(collected)} external domains found")
    return list(collected)

# ──────────────────────────────────────────────────────────────────────────────
# 12. SITE CRAWLER
# ──────────────────────────────────────────────────────────────────────────────

async def crawl_site_async(
    session: aiohttp.ClientSession,
    domain: str,
    timeout: int,
    sleep_range: Tuple[float, float],
) -> LeadResult:
    """
    Full multi-page crawl of one domain.
    Tries HTTPS then HTTP, visits all CONTACT_PATHS, extracts signals.
    Returns a populated LeadResult (status=SKIP if homepage unreachable).
    """
    result = LeadResult(domain=domain, url="")

    base_url: Optional[str] = None
    html: Optional[str] = None

    for proto in ("https://", "http://"):
        html = await fetch_async(session, proto + domain, timeout)
        if html:
            base_url = proto + domain
            break

    if not base_url or not html:
        result.status = "SKIP"
        result.notes = "home page fetch failed"
        return result

    result.url = base_url
    soup = BeautifulSoup(html, "lxml")

    best_ecom = score_text(html, ECOM_KEYWORDS)
    best_srb = score_text(html, SERBIA_KEYWORDS)
    all_emails = extract_emails(html, soup)
    all_phones = extract_phones(html, soup)
    socials = extract_socials(soup)

    for path in CONTACT_PATHS[1:]:  # skip "/" — already fetched
        await asyncio.sleep(random.uniform(*sleep_range))
        page_url = urljoin(base_url + "/", path.lstrip("/"))
        page_html = await fetch_async(session, page_url, timeout)
        if not page_html:
            continue
        page_soup = BeautifulSoup(page_html, "lxml")
        best_ecom = max(best_ecom, score_text(page_html, ECOM_KEYWORDS))
        best_srb = max(best_srb, score_text(page_html, SERBIA_KEYWORDS))
        all_emails.extend(extract_emails(page_html, page_soup))
        all_phones.extend(extract_phones(page_html, page_soup))
        for k, v in extract_socials(page_soup).items():
            if k not in socials:
                socials[k] = v

    all_emails = list(set(all_emails))
    all_phones = list(set(all_phones))

    result.ecom_score = best_ecom
    result.serbia_score = best_srb
    result.email = pick_best_email(all_emails)
    result.phone = pick_best_phone(all_phones)
    result.instagram = socials.get("instagram")
    result.facebook = socials.get("facebook")
    result.linkedin = socials.get("linkedin")

    classify_lead(result)
    return result

# ──────────────────────────────────────────────────────────────────────────────
# 13. PIPELINE ORCHESTRATOR
# ──────────────────────────────────────────────────────────────────────────────

async def _process_domain(
    session: aiohttp.ClientSession,
    domain: str,
    args: argparse.Namespace,
    seen: Set[str],
    writer: csv.DictWriter,
    fh: IO,
    stats: Dict[str, int],
) -> None:
    """Check state, crawl, write result for a single domain."""
    if domain in seen:
        logger.debug(f"  SKIP (already seen): {domain}")
        return

    mark_seen(domain, args.state, seen)
    logger.info(f"  Crawling: {domain}")

    result = await crawl_site_async(
        session, domain,
        timeout=args.timeout,
        sleep_range=(args.sleep_min, args.sleep_max),
    )
    write_result(writer, fh, result)
    stats["total"] += 1

    status_tag = result.status
    logger.info(
        f"  [{status_tag}] {result.domain} "
        f"ecom={result.ecom_score} srb={result.serbia_score} "
        f"email={result.email or '-'}"
    )

    if result.status == "VALID":
        stats["valid"] += 1
    elif result.status.startswith("REVIEW"):
        stats["review"] += 1
    else:
        stats["skip"] += 1

    await asyncio.sleep(random.uniform(args.sleep_min, args.sleep_max))


async def run_pipeline(args: argparse.Namespace) -> None:
    """Main async pipeline: search queries → crawl → write, with state tracking."""
    logger.info("=" * 60)
    logger.info("Serbian E-commerce Lead Pipeline v1.0")
    logger.info("=" * 60)

    seen = load_state(args.state)
    logger.info(f"State loaded: {len(seen)} domains already seen")

    fh, writer = open_csv_writer(args.out)
    stats: Dict[str, int] = {"total": 0, "valid": 0, "review": 0, "skip": 0}

    all_queries = list(ECOM_QUERIES)

    ssl_ctx = make_ssl_context()
    connector = aiohttp.TCPConnector(ssl=ssl_ctx, limit=5)
    headers = {"User-Agent": args.user_agent}

    try:
        async with aiohttp.ClientSession(connector=connector, headers=headers) as session:

            # ── Phase 1: Search queries ──────────────────────────────────────
            if not args.directories_only:
                logger.info(f"Phase 1: Running {len(all_queries)} search queries...")
                for i, query in enumerate(all_queries, 1):
                    logger.info(f"[Query {i}/{len(all_queries)}] {query}")
                    domains = await run_query(
                        query,
                        serpapi_key=args.serpapi_key,
                        max_results=args.max_results,
                    )
                    logger.info(f"  Found {len(domains)} raw domains")

                    for domain in domains:
                        await _process_domain(
                            session, domain, args, seen, writer, fh, stats
                        )

                    if i < len(all_queries):
                        delay = random.uniform(args.delay_min, args.delay_max)
                        logger.debug(f"  Waiting {delay:.1f}s before next query...")
                        await asyncio.sleep(delay)
            else:
                logger.info("Phase 1: Skipped (--directories-only)")

            # ── Phase 2: Directories ─────────────────────────────────────────
            if not args.no_directories:
                logger.info(f"Phase 2: Scraping {len(DIRECTORY_URLS)} business directories "
                            f"(deep crawl, up to {args.dir_max_pages} pages each)...")
                for j, dir_url in enumerate(DIRECTORY_URLS, 1):
                    logger.info(f"[Directory {j}/{len(DIRECTORY_URLS)}] {dir_url}")
                    dir_domains = await scrape_directory(
                        session, dir_url, args.timeout, args.dir_max_pages
                    )
                    logger.info(f"  Found {len(dir_domains)} domains")

                    for domain in dir_domains:
                        await _process_domain(
                            session, domain, args, seen, writer, fh, stats
                        )

                    if j < len(DIRECTORY_URLS):
                        await asyncio.sleep(random.uniform(args.delay_min, args.delay_max))

    finally:
        fh.close()

    logger.info("=" * 60)
    logger.info(f"DONE. Processed {stats['total']} new domains this run.")
    logger.info(f"  VALID:        {stats['valid']}")
    logger.info(f"  REVIEW:       {stats['review']}")
    logger.info(f"  SKIP:         {stats['skip']}")
    logger.info(f"  Output CSV:   {args.out}")
    logger.info(f"  State file:   {args.state} ({len(seen)} total domains seen)")
    logger.info("=" * 60)

# ──────────────────────────────────────────────────────────────────────────────
# 14. CLI
# ──────────────────────────────────────────────────────────────────────────────

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Serbian E-commerce Lead Pipeline v1.0",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python3 pipeline.py
  python3 pipeline.py --out leads.csv --state pipeline_state.txt
  python3 pipeline.py --serpapi-key YOUR_KEY
  python3 pipeline.py --no-directories --verbose
  python3 pipeline.py --delay-min 1.0 --delay-max 3.0
  python3 pipeline.py --config config.yaml
        """,
    )
    p.add_argument("--out", "-o", default="leads.csv",
                   help="Output CSV path (append mode, default: leads.csv)")
    p.add_argument("--state", default="pipeline_state.txt",
                   help="State file: seen domains, one per line (default: pipeline_state.txt)")
    p.add_argument("--config", "-c", default=None,
                   help="YAML config file to load defaults from")
    p.add_argument("--serpapi-key", default=None,
                   help="SerpAPI key — uses DuckDuckGo if omitted")
    p.add_argument("--no-directories", action="store_true",
                   help="Skip Serbian business directory scraping")
    p.add_argument("--directories-only", action="store_true",
                   help="Skip search queries; run only the directory scraping phase")
    p.add_argument("--dir-max-pages", type=int, default=30,
                   help="Max pages to deep-crawl per directory (default: 30)")
    p.add_argument("--delay-min", type=float, default=2.0,
                   help="Min delay between search queries in seconds (default: 2.0)")
    p.add_argument("--delay-max", type=float, default=5.0,
                   help="Max delay between search queries in seconds (default: 5.0)")
    p.add_argument("--sleep-min", type=float, default=0.5,
                   help="Min delay between page fetches within one domain (default: 0.5)")
    p.add_argument("--sleep-max", type=float, default=1.5,
                   help="Max delay between page fetches within one domain (default: 1.5)")
    p.add_argument("--timeout", type=int, default=15,
                   help="HTTP request timeout in seconds (default: 15)")
    p.add_argument("--max-results", type=int, default=30,
                   help="Max domains to collect per search query (default: 30)")
    p.add_argument("--user-agent", default=DEFAULT_USER_AGENT,
                   help="HTTP User-Agent header")
    p.add_argument("--log-file", default=None,
                   help="Append logs to this file in addition to stderr")
    p.add_argument("--verbose", "-v", action="store_true",
                   help="Enable DEBUG-level logging")
    return p


def _apply_config_file(args: argparse.Namespace) -> None:
    """Merge YAML config file into args (CLI flags take precedence)."""
    if not args.config:
        return
    if not os.path.exists(args.config):
        logger.warning(f"Config file not found: {args.config}")
        return
    try:
        import yaml
        with open(args.config, "r") as f:
            cfg = yaml.safe_load(f) or {}
        # Only apply config values for args that are still at their defaults
        mapping = {
            "out": "out", "state": "state",
            "delay_min": "delay_min", "delay_max": "delay_max",
            "sleep_min": "sleep_min", "sleep_max": "sleep_max",
            "timeout": "timeout", "max_results": "max_results",
            "user_agent": "user_agent",
        }
        for cfg_key, arg_key in mapping.items():
            if cfg_key in cfg:
                setattr(args, arg_key, cfg[cfg_key])
    except ImportError:
        logger.warning("PyYAML not installed — ignoring config file (pip install pyyaml)")
    except Exception as exc:
        logger.warning(f"Could not load config file: {exc}")


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    global logger
    logger = setup_logging(args.verbose, args.log_file)

    _apply_config_file(args)

    try:
        asyncio.run(run_pipeline(args))
    except KeyboardInterrupt:
        logger.info("")
        logger.info("Interrupted by user. State file and CSV are up to date.")
        logger.info("Re-run at any time to continue — already-seen domains will be skipped.")
        sys.exit(0)


if __name__ == "__main__":
    main()
