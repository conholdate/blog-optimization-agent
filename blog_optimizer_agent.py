#!/usr/bin/env python3
"""Detect a repo's Hugo version and validate a Hugo build."""

# ================================================
# blog_optimizer_agent.py — Blog Optimizer with Tracking
# ================================================

import sys
import os
import re
import warnings
import argparse
from bs4 import XMLParsedAsHTMLWarning
from datetime import date, datetime, timedelta, timezone
import csv
from pathlib import Path
import time
import json
import random
from urllib.parse import urlsplit, urlunsplit

# For API call
import requests

from optimization_events import append_optimization_event

# Suppress the XML warning
warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

print(f"Python: {sys.executable}")

# Import packages
from openai import AsyncOpenAI
from dotenv import load_dotenv
import yaml
import asyncio

print("All imports successful")

# ----------------------------------------------------
# 1. Load environment
# ----------------------------------------------------
load_dotenv()

# Use only the agent's service key so its usage stays separate from personal keys.
llmToken = os.getenv("PROFESSIONALIZE_API_KEY_OPTIMIZER")
llmBase = os.getenv("PROFESSIONALIZE_BASE_URL", "https://llm.professionalize.com/v1")

if not llmToken:
    print("ERROR: PROFESSIONALIZE_API_KEY_OPTIMIZER not found in environment (.env or secrets).")
    exit(1)

print(f"LLM Endpoint: {llmBase}")

# ----------------------------------------------------
# 2. Initialize client
# ----------------------------------------------------
client = AsyncOpenAI(api_key=llmToken, base_url=llmBase)
MODEL_NAME = os.getenv("PROFESSIONALIZE_LLM_MODEL", "gpt-oss")
EMBEDDING_MODEL = os.getenv("PROFESSIONALIZE_EMBEDDING_MODEL", "qwen3-embedding-8b")
print(f"Using model: {MODEL_NAME}")

# Configuration
try:
    MIN_DAYS_BETWEEN_OPTIMIZATIONS = int(os.getenv("MIN_DAYS_BETWEEN_OPTIMIZATIONS", "300"))
except ValueError:
    print("ERROR: MIN_DAYS_BETWEEN_OPTIMIZATIONS must be a whole number.")
    exit(1)
MIN_DAYS_SINCE_PUBLISH = 180  # 6 months (approximately 180 days)
LOG_DIR = "logs"
LOG_FILE_COMBINED = "all_domains_log.csv"

# Metrics API Configuration
METRICS_API_ENDPOINT = "https://metrics-api.aspose.app/agents"
METRICS_API_KEY = os.getenv("AGENT_METRICS_API_KEY")

# Blogs Team Metrics Configuration
BLOGS_TEAM_ENDPOINT = os.getenv("BLOGS_TEAM_WEB_APP_URL")
BLOGS_TEAM_TOKEN = os.getenv("BLOGS_TEAM_TOKEN")

# Optimization log sheet configuration
OPTIMIZATION_LOG_ENDPOINT = os.getenv("BLOG_OPTIMIZATION_LOG_WEB_APP_URL")
OPTIMIZATION_LOG_SHARED_SECRET = os.getenv("BLOG_OPTIMIZATION_LOG_WEB_APP_SECRET") or os.getenv("APPS_SCRIPT_SHARED_SECRET")

# Brand configuration
BRAND_CONFIG = {
    # Aspose brands
    'aspose': {
        'csv_file': 'csv/aspose.csv',
        'content_folder': 'Aspose.Blog',
        'domains': ['blog.aspose.com']
    },
    'aspose-cloud': {
        'csv_file': 'csv/aspose-cloud.csv',
        'content_folder': 'Aspose.Cloud',
        'domains': ['blog.aspose.cloud']
    },

    # Conholdate brands
    'conholdate': {
        'csv_file': 'csv/conholdate.csv',
        'content_folder': 'Conholdate.Total',
        'domains': ['blog.conholdate.com']
    },
    'conholdate-cloud': {
        'csv_file': 'csv/conholdate-cloud.csv',
        'content_folder': 'Conholdate.Cloud',
        'domains': ['blog.conholdate.cloud']
    },

    # GroupDocs brands
    'groupdocs': {
        'csv_file': 'csv/groupdocs.csv',
        'content_folder': 'GroupDocs.Blog',
        'domains': ['blog.groupdocs.com']
    },
    'groupdocs-cloud': {
        'csv_file': 'csv/groupdocs-cloud.csv',
        'content_folder': 'GroupDocs.Cloud',
        'domains': ['blog.groupdocs.cloud']
    }
}


def get_website_for_brand(brand: str) -> str:
    """Map brand key to website used by metrics endpoint."""
    brand_to_website = {
        "aspose": "aspose.com",
        "aspose-cloud": "aspose.cloud",
        "conholdate": "conholdate.com",
        "conholdate-cloud": "conholdate.cloud",
        "groupdocs": "groupdocs.com",
        "groupdocs-cloud": "groupdocs.cloud",
    }
    return brand_to_website.get(brand, "unknown")


def extract_url_first_segment(url: str) -> str:
    """Extract first path segment from URL in lowercase."""
    try:
        path = ""
        if "://" in url:
            right = url.split("://", 1)[1]
            path = right.split("/", 1)[1] if "/" in right else ""
        else:
            path = url.split("/", 1)[1] if "/" in url else ""
        if not path:
            return ""
        return path.split("/", 1)[0].strip().lower()
    except Exception:
        return ""


def derive_family_name_from_md(md_file_path: Path) -> str:
    """
    Derive product family from markdown front matter categories.
    Expected category examples:
      "Aspose.PDF Product Family"
      "Conholdate.Total Product Family"
    """
    try:
        with open(md_file_path, "r", encoding="utf-8") as f:
            content = f.read()

        match = re.match(r'^---\s*\n(.*?)\n---\s*\n', content, re.DOTALL)
        if not match:
            return None

        metadata = yaml.safe_load(match.group(1)) or {}
        categories = metadata.get("categories", [])
        if isinstance(categories, str):
            categories = [categories]
        if not isinstance(categories, list):
            return None

        for cat in categories:
            if not isinstance(cat, str):
                continue
            normalized = " ".join(cat.strip().split())
            fam_match = re.search(r'([A-Za-z][A-Za-z0-9]*(?:\.[A-Za-z0-9]+)+)\s+Product\s+Family$', normalized, re.IGNORECASE)
            if fam_match:
                return fam_match.group(1)
        return None
    except Exception as e:
        print(f"Warning: Unable to derive family from {md_file_path}: {e}")
        return None


def extract_front_matter_metadata(md_file_path: Path) -> dict:
    """Read YAML front matter from a markdown file."""
    try:
        with open(md_file_path, "r", encoding="utf-8") as f:
            content = f.read()

        match = re.match(r"^---\s*\n(.*?)\n---\s*\n", content, re.DOTALL)
        if not match:
            return {}

        return yaml.safe_load(match.group(1)) or {}
    except Exception as e:
        print(f"Warning: Unable to read metadata from {md_file_path}: {e}")
        return {}


def normalize_title_for_duplicate_check(title: str) -> str:
    """Normalize titles so near-identical spacing/case compares cleanly."""
    return re.sub(r"\s+", " ", str(title or "").strip()).casefold()


def audit_duplicate_titles(source_path: str, brand_config: dict | None = None) -> list[dict]:
    """
    Find duplicate article titles within the target content tree.
    Returns grouped duplicate records for reporting.
    """
    source_dir = Path(source_path)
    if not source_dir.exists():
        return []

    content_root = None
    if brand_config and brand_config.get("content_folder"):
        content_root = source_dir / "content" / brand_config["content_folder"]

    search_root = content_root if content_root and content_root.exists() else source_dir / "content"
    if not search_root.exists():
        search_root = source_dir

    title_map: dict[str, list[dict]] = {}
    for md_file in search_root.rglob("index.md"):
        metadata = extract_front_matter_metadata(md_file)
        title = metadata.get("title")
        if not title:
            continue

        key = normalize_title_for_duplicate_check(title)
        if not key:
            continue

        title_map.setdefault(key, []).append(
            {
                "title": str(title).strip(),
                "path": str(md_file),
                "url": str(metadata.get("url", "")).strip(),
                "date": str(metadata.get("date", "")).strip(),
            }
        )

    duplicates = []
    for records in title_map.values():
        if len(records) > 1:
            duplicates.append(
                {
                    "title": records[0]["title"],
                    "count": len(records),
                    "records": records,
                }
            )

    return duplicates


PLATFORM_OPTIONS = [".NET", "Java", "Python", "Node.js", "C++", "PHP", "Android", "Go", "Ruby", "All"]
_platform_detection_cache = {}


async def identify_platform_with_llm(md_file_path: Path) -> str:
    """
    Identify platform from markdown content using LLM
    Returns one platform token
    """
    cache_key = str(md_file_path)
    if cache_key in _platform_detection_cache:
        return _platform_detection_cache[cache_key]

    try:
        with open(md_file_path, "r", encoding="utf-8") as f:
            content = f.read()
    except Exception as e:
        print(f"Warning: Unable to read file for platform detection {md_file_path}: {e}")
        return "All"

    # Limit content sent for classification to control cost/latency.
    snippet = content[:12000]
    platforms_list = ", ".join(PLATFORM_OPTIONS)
    prompt = f"""Analyze the following blog post content (markdown) and identify the primary platform.

Available platforms: {platforms_list}

Rules:
- If content clearly matches ONE platform, return that ONE platform exactly.
- If content matches multiple platforms, return "All".
- If no platform is identifiable, return "All".
- Return only the platform token, nothing else.

Blog content:
{snippet}
"""

    try:
        response = await client.chat.completions.create(
            model=MODEL_NAME,
            messages=[
                {
                    "role": "system",
                    "content": "You are an expert classifier for programming platforms in technical blog content."
                },
                {"role": "user", "content": prompt},
            ],
            temperature=0.1,
            max_tokens=20,
            timeout=20.0,
        )
        raw_value = (response.choices[0].message.content or "").strip()
        normalized = raw_value.strip().strip('"').strip("'")
        # Normalize to canonical platform labels.
        normalized_map = {
            ".net": ".NET",
            "dotnet": ".NET",
            "java": "Java",
            "python": "Python",
            "node.js": "Node.js",
            "nodejs": "Node.js",
            "c++": "C++",
            "cpp": "C++",
            "php": "PHP",
            "android": "Android",
            "go": "Go",
            "ruby": "Ruby",
            "all": "All",
            "unknown": "All",
        }
        normalized = normalized_map.get(normalized.lower(), normalized)
        if normalized not in PLATFORM_OPTIONS:
            normalized = "All"

        # Never emit UNKNOWN in metrics payloads; use All for ambiguous/unknown.
        if normalized == "All":
            normalized = "All"

        _platform_detection_cache[cache_key] = normalized
        return normalized
    except Exception as e:
        print(f"Warning: Platform identification failed for {md_file_path}: {e}")
        return "All"


def get_family_platform_key(family_name: str, platform_name: str) -> str:
    return f"{family_name}||{platform_name}"


def ensure_family_metrics_bucket(metrics: dict, family_name: str, platform_name: str) -> tuple[str, dict]:
    """Get or initialize per-family-per-platform metrics bucket."""
    if "family_metrics" not in metrics:
        metrics["family_metrics"] = {}
    key = get_family_platform_key(family_name, platform_name)
    if key not in metrics["family_metrics"]:
        metrics["family_metrics"][key] = {
            "product": family_name,
            "platform": platform_name,
            "items_discovered": 0,
            "items_succeeded": 0,
            "items_failed": 0,
            "token_usage": 0,
            "api_call_count": 0,
            "limit_reached": 0,
        }
    return key, metrics["family_metrics"][key]

# ----------------------------------------------------
# 3. Domain Detection & Logging Functions
# ----------------------------------------------------
def extract_domain_info(url: str, brand: str = None):
    """Extract domain information from URL."""
    try:
        # Remove protocol and get domain
        domain = url.split('://')[1].split('/')[0] if '://' in url else url.split('/')[0]

        # If brand is specified, use it directly
        if brand and brand in BRAND_CONFIG:
            company = brand
        else:
            # Determine company from domain
            if 'aspose' in domain:
                company = 'aspose'
            elif 'groupdocs' in domain:
                company = 'groupdocs'
            elif 'conholdate' in domain:
                company = 'conholdate'
            else:
                company = 'other'

        # Create sanitized filename
        sanitized_domain = domain.replace('.', '_')
        log_filename = f"{sanitized_domain}.csv"

        return {
            'full_domain': domain,
            'company': company,
            'log_filename': log_filename,
            'sanitized_domain': sanitized_domain
        }
    except:
        return {
            'full_domain': 'unknown',
            'company': 'other' if not brand else brand,
            'log_filename': 'unknown.csv',
            'sanitized_domain': 'unknown'
        }

def get_log_file_path(domain_info: dict):
    """Get the log file path for a specific domain."""
    company = domain_info['company']
    log_filename = domain_info['log_filename']

    # Create directory path
    log_dir = Path(LOG_DIR) / company
    log_dir.mkdir(parents=True, exist_ok=True)

    return log_dir / log_filename, log_dir

def load_optimization_log_for_domain(domain_info: dict):
    """Load the optimization log for a specific domain from CSV file."""
    log_file_path, _ = get_log_file_path(domain_info)
    log_data = {}

    if not log_file_path.exists():
        return log_data

    try:
        with open(log_file_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                slug = row.get('slug', '').strip()
                last_optimized = row.get('last_optimized', '').strip()
                url = row.get('url', '').strip()
                if slug and last_optimized:
                    log_data[slug] = {
                        'last_optimized': last_optimized,
                        'url': url
                    }
    except Exception as e:
        print(f"Error loading optimization log {log_file_path}: {e}")

    return log_data

def load_all_domains_log():
    """Load the combined log file with all domains."""
    log_file_path = Path(LOG_DIR) / LOG_FILE_COMBINED
    log_data = {}

    if not log_file_path.exists():
        return log_data

    try:
        with open(log_file_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                slug = row.get('slug', '').strip()
                last_optimized = row.get('last_optimized', '').strip()
                url = row.get('url', '').strip()
                domain = row.get('domain', '').strip()
                if slug and last_optimized:
                    log_data[slug] = {
                        'last_optimized': last_optimized,
                        'url': url,
                        'domain': domain
                    }
    except Exception as e:
        print(f"Error loading combined log: {e}")

    return log_data

def save_optimization_log_for_domain(domain_info: dict, log_data: dict):
    """Save the optimization log for a specific domain to CSV file."""
    log_file_path, _ = get_log_file_path(domain_info)

    try:
        with open(log_file_path, 'w', encoding='utf-8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=['slug', 'url', 'domain', 'last_optimized'])
            writer.writeheader()
            for slug, data in sorted(log_data.items()):
                writer.writerow({
                    'slug': slug,
                    'url': data.get('url', ''),
                    'domain': domain_info['full_domain'],
                    'last_optimized': data.get('last_optimized', '')
                })
    except Exception as e:
        print(f"Error saving optimization log {log_file_path}: {e}")

def save_to_combined_log(domain_info: dict, slug: str, url: str, last_optimized: str):
    """Save an entry to the combined log file."""
    log_file_path = Path(LOG_DIR) / LOG_FILE_COMBINED
    normalized_url = normalize_optimization_url(url)

    # Ensure directory exists
    log_file_path.parent.mkdir(parents=True, exist_ok=True)

    # Read existing data
    existing_data = []
    if log_file_path.exists():
        try:
            with open(log_file_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                existing_data = list(reader)
        except:
            existing_data = []

    # Update or add entry
    updated = False
    for row in existing_data:
        row_domain = row.get('domain', '')
        row_url = normalize_optimization_url(row.get('url', ''))
        same_domain = row_domain == domain_info['full_domain']
        same_url = bool(normalized_url and row_url and row_url == normalized_url)
        same_slug = bool(slug and row.get('slug') == slug and not row_url)

        if same_domain and (same_url or same_slug):
            row['last_optimized'] = last_optimized
            row['url'] = url
            row['slug'] = slug
            updated = True
            break

    if not updated:
        existing_data.append({
            'slug': slug,
            'url': url,
            'domain': domain_info['full_domain'],
            'last_optimized': last_optimized
        })

    # Write back
    try:
        with open(log_file_path, 'w', encoding='utf-8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=['slug', 'url', 'domain', 'last_optimized'])
            writer.writeheader()
            writer.writerows(existing_data)
    except Exception as e:
        print(f"Error saving to combined log: {e}")

    send_to_google_sheet(domain_info, slug, url, last_optimized)

def normalize_optimization_url(value: str) -> str:
    """Normalize a URL for safe comparisons in optimization logs."""
    if not value:
        return ""

    text = str(value).strip()
    if not text:
        return ""

    try:
        parsed = urlsplit(text)
        if parsed.scheme and parsed.netloc:
            return urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path.rstrip("/"), "", ""))
    except Exception:
        pass

    return text.rstrip("/")

def parse_strict_date(value):
    """Parse supported date formats or return None."""
    if not value:
        return None

    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None

    date_formats = (
        '%Y-%m-%d',
        '%a, %d %b %Y %H:%M:%S %z',
        '%a, %d %b %Y %H:%M:%S GMT',
        '%a, %d %b %Y %H:%M:%S %Z',
        '%d %b %Y',
        '%b %d, %Y',
        '%m/%d/%Y',
        '%Y/%m/%d',
        '%Y-%m-%dT%H:%M:%S%z',
        '%Y-%m-%dT%H:%M:%S',
    )

    for date_format in date_formats:
        try:
            parsed = datetime.strptime(text, date_format)
            return parsed.date()
        except ValueError:
            continue

    if text.endswith(" GMT"):
        try:
            normalized = text[:-4] + " +0000"
            return datetime.strptime(normalized, '%a, %d %b %Y %H:%M:%S %z').date()
        except ValueError:
            pass

    return None

def find_matching_log_entries(log_data: dict, slug: str, target_url: str = None):
    """Return all log rows matching a slug or canonical URL."""
    matches = []
    target_url_norm = normalize_optimization_url(target_url) if target_url else ""

    for record_slug, record in log_data.items():
        record_url_norm = normalize_optimization_url(record.get('url', ''))
        if target_url_norm and record_url_norm and record_url_norm == target_url_norm:
            matches.append((record_slug, record))
        elif not target_url_norm and slug and record_slug == slug:
            matches.append((record_slug, record))

    return matches

def evaluate_log_history(matches: list, source_label: str):
    """Evaluate log matches and fail closed on recent or invalid dates."""
    if not matches:
        return True, ""

    parsed_dates = []
    for record_slug, record in matches:
        parsed = parse_strict_date(record.get('last_optimized', ''))
        if not parsed:
            return False, f"Invalid date in {source_label} for '{record_slug}'. Skipping for safety."
        parsed_dates.append(parsed)

    latest_date = max(parsed_dates)
    today = date.today()
    days_since_last_opt = (today - latest_date).days

    if days_since_last_opt < 0:
        return False, f"Optimization date is in the future ({latest_date}). Skipping for safety."

    if days_since_last_opt < MIN_DAYS_BETWEEN_OPTIMIZATIONS:
        remaining_days = MIN_DAYS_BETWEEN_OPTIMIZATIONS - days_since_last_opt
        return False, (
            f"Optimized {days_since_last_opt} days ago. "
            f"Can optimize again in {remaining_days} days. ({source_label})"
        )

    return True, f"Last optimized {days_since_last_opt} days ago ({source_label})"

def update_optimization_log(domain_info: dict, slug: str, url: str, recommended_action: str = ""):
    """Update the optimization log for a specific slug and domain."""
    # Update domain-specific log
    log_data = load_optimization_log_for_domain(domain_info)
    today_str = str(date.today())
    log_data[slug] = {
        'last_optimized': today_str,
        'url': url
    }
    save_optimization_log_for_domain(domain_info, log_data)

    # Update combined log
    save_to_combined_log(domain_info, slug, url, today_str)

    # Keep every optimization as its own event for before/after metrics
    log_file_path, _ = get_log_file_path(domain_info)
    append_optimization_event(
        log_file_path,
        url=url,
        slug=slug,
        domain=domain_info['full_domain'],
        optimized_on=today_str,
        recommended_action=recommended_action,
    )

    print(f"Updated log for '{slug}' from {domain_info['full_domain']}: {today_str}")

def can_optimize_slug(domain_info: dict, slug: str, publish_date=None, target_url: str = None):
    """Check if a slug can be optimized based on publish date and optimization history."""

    # Rule 1: The publish date must be known and at least MIN_DAYS_SINCE_PUBLISH days old.
    post_date = parse_strict_date(publish_date)
    if not post_date:
        return False, "Publish date is missing or unparseable. Skipping for safety."

    today = date.today()
    days_since_publish = (today - post_date).days

    if days_since_publish < 0:
        return False, f"Publish date is in the future ({post_date}). Skipping for safety."

    if days_since_publish < MIN_DAYS_SINCE_PUBLISH:
        remaining_days = MIN_DAYS_SINCE_PUBLISH - days_since_publish
        return False, f"Post is only {days_since_publish} days old. Wait {remaining_days} more days."

    # Rule 2: First check domain-specific log.
    domain_log_data = load_optimization_log_for_domain(domain_info)
    domain_matches = find_matching_log_entries(domain_log_data, slug, target_url)
    if domain_matches:
        return evaluate_log_history(domain_matches, "domain log")

    # Rule 3: If not found in domain log, check combined log.
    combined_log_data = load_all_domains_log()
    combined_matches = find_matching_log_entries(combined_log_data, slug, target_url)
    if combined_matches:
        return evaluate_log_history(combined_matches, "combined log")

    # Rule 4: If not found in any log, allow the first optimization.
    return True, "Never optimized before"

def send_to_google_sheet(domain_info: dict, slug: str, url: str, last_optimized: str):
    """
    Send log data to Google Sheet via Apps Script web app.
    """
    try:
        if not OPTIMIZATION_LOG_ENDPOINT:
            print("Error sending to Google Sheet: BLOG_OPTIMIZATION_LOG_WEB_APP_URL is not set")
            return False
        if not OPTIMIZATION_LOG_SHARED_SECRET:
            print("Error sending to Google Sheet: BLOG_OPTIMIZATION_LOG_WEB_APP_SECRET (or APPS_SCRIPT_SHARED_SECRET) is not set")
            return False

        payload = {
            "slug": slug,
            "url": url,
            "domain": domain_info['full_domain'],
            "last_optimized": last_optimized,
            "shared_secret": OPTIMIZATION_LOG_SHARED_SECRET,
            "token": OPTIMIZATION_LOG_SHARED_SECRET,
        }

        response = requests.post(
            OPTIMIZATION_LOG_ENDPOINT,
            headers={"Content-Type": "application/json"},
            data=json.dumps(payload),
            timeout=10
        )

        if response.status_code == 200:
            print(f"✓ Data sent to Google Sheet successfully!")
            return True
        else:
            print(f"✗ Google Sheet API error: {response.status_code} - {response.text[:100]}")
            return False

    except Exception as e:
        print(f"Error sending to Google Sheet: {e}")
        return False

def count_optimizations_today_for_domain(domain_info: dict, limit_settings: dict):
    """Count how many URLs have been optimized today for this domain."""
    today_str = str(date.today())
    domain_key = domain_info['full_domain']

    # Check if we have a cached count
    if domain_key in limit_settings.get('today_counts', {}):
        if limit_settings['today_counts'][domain_key]['date'] == today_str:
            return limit_settings['today_counts'][domain_key]['count']

    # If not cached, count from logs
    log_data = load_optimization_log_for_domain(domain_info)

    today_count = 0
    for slug, data in log_data.items():
        if data.get('last_optimized') == today_str:
            today_count += 1

    # Update cache
    if 'today_counts' not in limit_settings:
        limit_settings['today_counts'] = {}
    limit_settings['today_counts'][domain_key] = {
        'date': today_str,
        'count': today_count
    }

    return today_count

def check_daily_limit(domain_info: dict, limit_settings: dict):
    """Check if the daily limit for this domain has been reached."""
    limit_per_domain = limit_settings.get('limit_per_domain', 10)
    domain_key = domain_info['full_domain']

    # Get today's count for this domain
    today_count = count_optimizations_today_for_domain(domain_info, limit_settings)

    # If limit is 0, it means unlimited - always return True
    if limit_per_domain == 0:
        return True, f"No limit set (0 = unlimited). Already optimized today: {today_count}"

    # Check if we've reached the limit (only if limit > 0)
    if today_count >= limit_per_domain:
        return False, f"Daily limit ({limit_per_domain}) reached for domain {domain_key}. {today_count} URLs already optimized today."

    return True, f"{today_count} out of {limit_per_domain} URLs optimized today for {domain_key}."

def has_language_code_prefix(url: str):
    """
    Check if URL has a language code prefix using smart regex.
    Only filters actual language codes, not product categories.
    """
    try:
        # Extract the first path segment
        if '://' in url:
            path = url.split('://')[1].split('/', 1)[1] if '/' in url.split('://')[1] else ''
        else:
            path = url.split('/', 1)[1] if '/' in url else ''

        if not path:
            return False

        first_segment = path.split('/')[0].lower()

        # Product categories that should NEVER be filtered
        product_categories = {
            # Aspose
            'cad', 'pdf', 'words', 'cells', 'slides', 'email', 'note', 'diagram',
            'html', 'image', 'barcode', 'ocr', 'psd', 'tasks', 'three', 'gis',
            'omr', 'page', 'pub', 'svg', 'tex', 'visio', 'web', 'finance',
            # Conholdate
            'total',
            # GroupDocs
            'comparison', 'merger', 'annotation', 'conversion', 'signature',
            'viewer', 'parser', 'assembly', 'editor', 'metadata',
        }

        if first_segment in product_categories:
            return False

        # Special segments to always filter
        special_filter = {'tag', 'tags', 'category', 'categories', 'author',
                         'feed', 'rss', 'atom', 'sitemap', 'search', 'archive'}

        if first_segment in special_filter:
            return True

        import re

        # Pattern 1: 2-letter codes (most language codes)
        if len(first_segment) == 2:
            # Exclude common English words
            english_words = {'as', 'at', 'by', 'in', 'of', 'on', 'to', 'up',
                           'us', 'we', 'is', 'be', 'or', 'an'}
            if first_segment in english_words:
                return False
            # Most 2-letter segments are language codes
            return bool(re.match(r'^[a-z]{2}$', first_segment))

        # Pattern 2: 3-letter codes
        if len(first_segment) == 3:
            # Common 3-letter language codes
            language_codes_3 = {'ara', 'chi', 'eng', 'fra', 'ger', 'ita', 'jpn',
                              'kor', 'por', 'rus', 'spa', 'vie', 'zho', 'pol',
                              'ind', 'tur', 'ukr', 'ces', 'dan', 'nld', 'fin',
                              'ell', 'heb', 'hin', 'hun', 'isl', 'lav', 'lit',
                              'nor', 'ron', 'slk', 'slv', 'swe', 'tha'}
            return first_segment in language_codes_3

        # Pattern 3: Language-region codes (en-us, pt-br, etc.)
        if re.match(r'^[a-z]{2,3}-[a-z]{2,10}$', first_segment):
            return True

        return False

    except:
        return False

# ----------------------------------------------------
# 4. Metrics Reporting Functions
# ----------------------------------------------------
def post_json_with_shared_secret(
    endpoint: str,
    payload: dict,
    shared_secret: str,
    secret_field: str = "shared_secret",
    timeout: int = 10,
):
    """Send a JSON POST request with the shared secret in the body."""
    request_payload = payload.copy()
    request_payload[secret_field] = shared_secret
    request_payload.setdefault("token", shared_secret)
    return requests.post(
        endpoint,
        headers={"Content-Type": "application/json"},
        data=json.dumps(request_payload),
        timeout=timeout,
    )


def build_metrics_report_payload(
    status: str,
    metrics: dict,
    website: str = "conholdate.com",
    product_override: str = None,
    platform_override: str = None,
):
    """Build the canonical payload shared by both reporting destinations."""
    gmt5 = timezone(timedelta(hours=5))
    current_time = datetime.now(gmt5)
    timestamp = current_time.isoformat(timespec="milliseconds")

    product = product_override or "Conholdate"
    if not product_override:
        if website == "aspose.com":
            product = "Aspose"
        elif website == "groupdocs.com":
            product = "GroupDocs"

    random_suffix = random.randint(10000, 99999)
    run_id = f"blog_optimizer_{random_suffix}"

    payload = {
        "timestamp": timestamp,
        "agent_name": "Blog Optimizer",
        "agent_owner": "Farhan Raza",
        "job_type": "Blog Optimization",
        "run_id": run_id,
        "status": status,
        "product": product,
        "platform": platform_override or "All",
        "website": website,
        "website_section": "Blog",
        "item_name": "Blog Posts",
        "items_discovered": metrics.get("items_discovered", 0),
        "items_failed": metrics.get("items_failed", 0),
        "items_succeeded": metrics.get("items_succeeded", 0),
        "run_duration_ms": metrics.get("run_duration_ms", 0),
        "token_usage": metrics.get("token_usage", 0),
        "api_calls_count": metrics.get("api_call_count", 0),
    }
    return payload, timestamp, product, run_id


def response_has_logical_error(response_text: str) -> bool:
    """Detect success responses that still encode an application-level error."""
    if not response_text:
        return False

    try:
        parsed = json.loads(response_text)
        if isinstance(parsed, dict):
            if parsed.get("error"):
                return True
            parsed_status = parsed.get("status")
            if parsed_status is not None:
                try:
                    if int(parsed_status) >= 400:
                        return True
                except (TypeError, ValueError):
                    pass
            if parsed.get("success") is False:
                return True
    except json.JSONDecodeError:
        lower_body = response_text.lower()
        if "error" in lower_body or "invalid" in lower_body:
            return True

    return False


def send_metrics_api_report(
    payload: dict,
    timestamp: str,
    product: str,
    website: str,
    status: str,
    env: str,
    run_id: str,
    metrics: dict,
) -> bool:
    """Send the primary metrics API report."""
    print(f"\nSending to Metrics API: {METRICS_API_ENDPOINT}")
    print(f"Metrics payload keys: {list(payload.keys())}")
    response = requests.put(
        METRICS_API_ENDPOINT,
        headers={
            "Content-Type": "application/json",
            "X-Api-Key": METRICS_API_KEY,
        },
        json=payload,
        timeout=10,
    )

    response_text = (response.text or "").strip()
    print(f"Metrics API Status: {response.status_code}")
    if response_text:
        print(f"Metrics API response: {response_text[:500]}")

    if 200 <= response.status_code < 300:
        logical_error = response_has_logical_error(response_text)
        print("\n" + "=" * 60)
        print("METRICS API REPORT SUMMARY")
        print("=" * 60)
        print(f"Timestamp (GMT+5): {timestamp}")
        print(f"Product: {product}")
        print(f"Website: {website}")
        print(f"Platform: {payload.get('platform')}")
        print(f"Status: {status}")
        print(f"Environment: {env}")
        print(f"Run ID: {run_id}")
        print(f"Discovered: {metrics.get('items_discovered', 0)}")
        print(f"Succeeded: {metrics.get('items_succeeded', 0)}")
        print(f"Failed: {metrics.get('items_failed', 0)}")
        print(f"Duration: {metrics.get('run_duration_ms', 0)}ms")
        print(f"Token Usage: {metrics.get('token_usage', 0)}")
        print(f"API Call Count: {metrics.get('api_call_count', 0)}")
        print("=" * 60)

        if logical_error:
            print("✗ Metrics API returned an application-level error despite HTTP success.")
            return False

        print("✓ Metrics API report sent successfully!")
        return True

    print(f"✗ Metrics API failed: {response_text[:500]}")
    return False


def send_blogs_team_report(
    payload: dict,
    env: str,
) -> bool:
    """Send the legacy Blogs Team metrics report."""
    has_blogs_team_token = bool(BLOGS_TEAM_TOKEN)
    print(f"Token check: BLOGS_TEAM_TOKEN set={has_blogs_team_token}")

    if not has_blogs_team_token:
        print("\nSkipping Blogs Team Metrics because BLOGS_TEAM_TOKEN is not set.")
        return False
    if not BLOGS_TEAM_ENDPOINT:
        print("\nSkipping Blogs Team Metrics because BLOGS_TEAM_WEB_APP_URL is not set.")
        return False

    blog_team_payload = payload.copy()
    blog_team_payload["run_env"] = env

    print(f"\nSending to Blogs Team Metrics Endpoint: {BLOGS_TEAM_ENDPOINT}")
    print(f"Blogs Team payload keys: {list(blog_team_payload.keys())}")
    response = post_json_with_shared_secret(
        BLOGS_TEAM_ENDPOINT,
        blog_team_payload,
        BLOGS_TEAM_TOKEN,
    )

    print(f"Blogs Team Status: {response.status_code}")
    if response.status_code == 200:
        response_text = (response.text or "").strip()
        if response_text:
            print(f"Blogs Team endpoint response: {response_text[:500]}")
        if response_has_logical_error(response_text):
            print("✗ Blogs Team endpoint returned an application-level error despite HTTP 200.")
            return False

        print("✓ Blogs Team Metrics report sent successfully!")
        print(f"  run_env: {blog_team_payload['run_env']}")
        return True

    print(f"✗ Blogs Team Metrics failed: {response.text[:500]}")
    return False


def send_api_report(
    status: str,
    metrics: dict,
    website: str = "conholdate.com",
    env: str = "DEV",
    product_override: str = None,
    platform_override: str = None
):
    """
    Orchestrate the metrics API and blogs-team reports.
    """
    try:
        print("\n" + "=" * 60)
        print("METRICS API REPORTING TRACE")
        print("=" * 60)
        print(f"Incoming status: {status}")
        print(f"Incoming website: {website}")
        print(f"Incoming env: {env}")
        print(f"Incoming metrics: {json.dumps(metrics, default=str)}")

        if status != "success":
            print("Skipping metrics because of status.")
            return False

        if not METRICS_API_KEY and not BLOGS_TEAM_TOKEN:
            print("Skipping metrics report because no reporting secrets are set.")
            return False

        payload, timestamp, product, run_id = build_metrics_report_payload(
            status=status,
            metrics=metrics,
            website=website,
            product_override=product_override,
            platform_override=platform_override,
        )

        print(f"Token check: AGENT_METRICS_API_KEY set={bool(METRICS_API_KEY)}")
        metrics_api_ok = None
        if METRICS_API_KEY:
            metrics_api_ok = send_metrics_api_report(
                payload=payload,
                timestamp=timestamp,
                product=product,
                website=website,
                status=status,
                env=env,
                run_id=run_id,
                metrics=metrics,
            )
        else:
            print("Skipping metrics report because AGENT_METRICS_API_KEY is not set.")

        blogs_team_ok = None
        if BLOGS_TEAM_TOKEN:
            blogs_team_ok = send_blogs_team_report(payload, env)

        print("\n" + "=" * 60)
        print("API REPORTS SUMMARY")
        print("=" * 60)
        print(f"Timestamp (GMT+5): {timestamp}")
        print(f"Product: {product}")
        print(f"Website: {website}")
        print(f"Platform: {payload.get('platform')}")
        print(f"Status: {status}")
        print(f"Environment: {env}")
        print(f"Run ID: {run_id}")
        print(f"Discovered: {metrics.get('items_discovered', 0)}")
        print(f"Succeeded: {metrics.get('items_succeeded', 0)}")
        print(f"Failed: {metrics.get('items_failed', 0)}")
        print(f"Duration: {metrics.get('run_duration_ms', 0)}ms")
        print(f"Token Usage: {metrics.get('token_usage', 0)}")
        print(f"API Call Count: {metrics.get('api_call_count', 0)}")
        print("=" * 60)

        configured_results = [r for r in [metrics_api_ok, blogs_team_ok] if r is not None]
        if not configured_results:
            print("No API endpoint was configured with a token; nothing was sent.")
            return False

        all_ok = all(configured_results)
        print(f"Metrics reporting result: success={all_ok}, endpoint_results={configured_results}")
        return all_ok

    except Exception as e:
        print(f"Error sending API reports: {type(e).__name__}: {e}")
        return False


def send_api_reports_by_family(status: str, metrics: dict, website: str, env: str = "DEV") -> bool:
    """
    Send one metrics payload per family for family-level reporting.
    Falls back to single payload when no family buckets are available.
    """
    family_metrics = metrics.get("family_metrics") or {}
    if not family_metrics:
        return send_api_report(status, metrics, website, env)

    print("\n" + "="*60)
    print("SENDING FAMILY-LEVEL API REPORTS")
    print("="*60)

    active_metric_keys = []
    for metric_key, fam in family_metrics.items():
        if (fam.get("api_call_count", 0) > 0) or (fam.get("token_usage", 0) > 0):
            active_metric_keys.append(metric_key)

    if not active_metric_keys:
        print("No active family metrics found (no LLM/API activity by family).")
        return True

    skipped_inactive = len(family_metrics) - len(active_metric_keys)
    if skipped_inactive > 0:
        print(f"Skipping {skipped_inactive} inactive family-platform metrics with zero API usage.")

    all_ok = True
    for metric_key in sorted(active_metric_keys):
        fam = family_metrics[metric_key]
        family_name = fam.get("product", "Unknown")
        platform_name = fam.get("platform", "All")
        if str(platform_name).strip().upper() == "UNKNOWN":
            platform_name = "All"
        family_payload_metrics = {
            "items_discovered": fam.get("items_discovered", 0),
            "items_succeeded": fam.get("items_succeeded", 0),
            "items_failed": fam.get("items_failed", 0),
            "run_duration_ms": metrics.get("run_duration_ms", 0),
            "token_usage": fam.get("token_usage", 0),
            "api_call_count": fam.get("api_call_count", 0),
            "status": status,
        }
        print(
            f"\nFamily: {family_name} | Platform: {platform_name} | "
            f"discovered={family_payload_metrics['items_discovered']}, "
            f"succeeded={family_payload_metrics['items_succeeded']}, "
            f"failed={family_payload_metrics['items_failed']}, "
            f"token_usage={family_payload_metrics['token_usage']}, "
            f"api_call_count={family_payload_metrics['api_call_count']}"
        )
        ok = send_api_report(
            status,
            family_payload_metrics,
            website,
            env,
            product_override=family_name,
            platform_override=platform_name
        )
        all_ok = all_ok and bool(ok)

    print(f"\nFamily-level metrics reporting result: success={all_ok}")
    return all_ok

# ----------------------------------------------------
# 5. Cleanup Functions
# ----------------------------------------------------
def normalize_hugo_shortcodes(content: str) -> str:
    """
    Normalize common Hugo shortcode mistakes produced by the LLM.

    Supports:
    - HTML-escaped shortcode delimiters: {{&lt; ... &gt;}}
    - Bare shortcode calls without angle delimiters: {{ figure ... }}
    - Smart quotes and escaped underscores inside shortcode arguments
    """
    if not content:
        return content

    # First, repair HTML-escaped shortcode delimiters.
    content = re.sub(r"\{\{\s*&lt;\s*", "{{< ", content)
    content = re.sub(r"\s*&gt;\s*\}\}", " >}}", content)
    content = re.sub(r"\{\{\s*%\s*", "{{% ", content)
    content = re.sub(r"\s*%\s*\}\}", " %}}", content)

    shortcode_prefixes = (
        "figure",
        "img_a_blank",
        "gist",
        "youtube",
        "vimeo",
        "tweet",
        "instagram",
        "x",
        "twitter",
    )

    def _normalize_shortcode_match(match: re.Match) -> str:
        inner = " ".join(match.group(1).split())
        if not inner:
            return match.group(0)

        stripped = inner.lstrip()
        if stripped.startswith(("<", "%", ".", "$")):
            return match.group(0)

        if re.match(r"^(if|else|end|with|range|define|block|template|partial|printf|delimit)\b", stripped):
            return match.group(0)

        if not stripped.lower().startswith(shortcode_prefixes):
            return match.group(0)

        # Normalize common punctuation issues inside shortcode arguments.
        stripped = stripped.replace(r"\_", "_")
        stripped = stripped.replace("“", '"').replace("”", '"')
        stripped = stripped.replace("‘", "'").replace("’", "'")

        return f"{{{{< {stripped} >}}}}"

    content = re.sub(r"\{\{(.*?)\}\}", _normalize_shortcode_match, content, flags=re.DOTALL)
    return content


def clean_optimized_content(content: str, original_content: str = "") -> str:
    """Clean up common formatting issues in optimized content."""
    if not content:
        return content

    original = content
    lines = content.split('\n')

    # 1. Remove any ```markdown or code fences at the very beginning
    if lines and lines[0].strip().startswith('```'):
        first_line = lines[0].strip()
        if first_line == '```markdown' or first_line == '```':
            lines = lines[1:]

    # 2. Remove any ``` at the very end
    if lines and lines[-1].strip() == '```':
        lines = lines[:-1]

    content = '\n'.join(lines)

    # 3. Remove emojis and special icons
    emoji_pattern = re.compile(
        "["
        "\U0001F600-\U0001F64F"
        "\U0001F300-\U0001F5FF"
        "\U0001F680-\U0001F6FF"
        "\U0001F1E0-\U0001F1FF"
        "\U00002500-\U00002BEF"
        "\U00002702-\U000027B0"
        "\U000024C2-\U0001F251"
        "\U0001f926-\U0001f937"
        "\U00010000-\U0010ffff"
        "\u2640-\u2642"
        "\u2600-\u2B55"
        "\u200d"
        "\u23cf"
        "\u23e9"
        "\u231a"
        "\ufe0f"
        "\u3030"
        "]+", flags=re.UNICODE)
    content = emoji_pattern.sub('', content)

    # 4. Ensure YAML front matter starts correctly
    content = content.strip()
    if not content.startswith('---'):
        content = '---\n' + content

    # 5. Remove any images that weren't in the original (if original is provided)
    if original_content:
        original_images = set()
        for match in re.finditer(r'!\[([^\]]*)\]\(([^)]+)\)', original_content):
            original_images.add(match.group(0))

        lines = content.split('\n')
        clean_lines = []
        for line in lines:
            if '![' in line and '](' in line and ')' in line:
                if line.strip() not in original_images:
                    continue
            clean_lines.append(line)

        content = '\n'.join(clean_lines)

    # 6. Remove any added tables that weren't in original (if original is provided)
    if original_content and '|' in content:
        if '|' not in original_content and '|---' in content:
            lines = content.split('\n')
            clean_lines = []
            in_table = False
            for line in lines:
                if '|---' in line:
                    in_table = True
                    continue
                if in_table and line.strip() and '|' in line:
                    continue
                if in_table and not line.strip():
                    in_table = False
                if not in_table:
                    clean_lines.append(line)
            content = '\n'.join(clean_lines)

    # 7. Clean up multiple empty lines
    content = re.sub(r'\n\s*\n\s*\n', '\n\n', content)

    # 8. Ensure proper line endings
    content = content.replace('\r\n', '\n').replace('\r', '\n')

    # 9. Update lastmod field to current date (but don't touch date field)
    today_str = str(date.today())
    lines = content.split('\n')
    for i, line in enumerate(lines):
        if line.startswith('lastmod:'):
            lines[i] = f'lastmod: {today_str}'
            break

    content = '\n'.join(lines)

    # 10. Final cleanup: remove any leftover code fence markers
    if content.startswith('```'):
        content = content[3:].lstrip()
    if content.endswith('```'):
        content = content[:-3].rstrip()

    # 11. Normalize Hugo shortcodes that the model may have broken.
    content = normalize_hugo_shortcodes(content)

    # 12. Fix HTML tags that leaked into Hugo template expressions.
    # Hugo shortcodes use `{{< ... >}}` / `{{% ... %}}` delimiters and must be
    # preserved exactly. Only escape bare < and > inside plain `{{ ... }}`
    # template expressions.
    def _escape_html_in_hugo_expr(m: re.Match) -> str:
        inner = m.group(1)
        stripped = inner.lstrip()
        if stripped.startswith(('<', '%')):
            return m.group(0)
        inner = inner.replace('<', '&lt;').replace('>', '&gt;')
        return '{{' + inner + '}}'

    content = re.sub(r'\{\{(.*?)\}\}', _escape_html_in_hugo_expr, content, flags=re.DOTALL)

    return content.strip()

def validate_yaml_front_matter(content: str) -> bool:
    """Validate that the content has proper YAML front matter."""
    if not content.startswith('---'):
        return False

    lines = content.split('\n')
    found_first = False
    for i, line in enumerate(lines):
        if line.strip() == '---':
            if not found_first:
                found_first = True
            elif i > 0:
                if i < len(lines) - 1:
                    return True
    return False


def check_yaml_front_matter_health(md_file: Path) -> tuple[bool, str]:
    """Quick health check on a file's YAML front matter before processing."""
    try:
        content = md_file.read_text(encoding='utf-8')
        match = re.match(r'^---\s*\n(.*?)\n---\s*\n', content, re.DOTALL)
        if not match:
            return False, "No front matter found"
        yaml.safe_load(match.group(1))
        return True, "OK"
    except yaml.YAMLError as e:
        return False, str(e)
    except Exception as e:
        return False, str(e)


def sanitize_yaml_front_matter(content: str) -> tuple[str, list[str]]:
    """
    Sanitize YAML front matter to fix common issues that break Hugo builds.
    Returns (sanitized_content, list_of_fixes_applied).

    NOTE: Date/time fields (date, lastmod, publishDate, expiryDate) are intentionally
    skipped — Hugo handles their colons and timezone offsets natively without quoting.
    """
    fixes = []

    # Fields whose values must never be quoted — Hugo parses these as native
    # date/time types and quoting them can break parsing or change behaviour.
    DATE_FIELDS = {
        'date', 'lastmod', 'publishdate', 'expirydate',
        'publishDate', 'expiryDate',
    }

    # Extract front matter
    yaml_pattern = r'^---\s*\n(.*?)\n---\s*\n(.*)'
    match = re.match(yaml_pattern, content, re.DOTALL)
    if not match:
        return content, ["Could not parse front matter — skipped sanitization"]

    yaml_text, body = match.groups()
    lines = yaml_text.split('\n')
    sanitized_lines = []

    for line in lines:
        original_line = line

        # Skip empty lines and comments
        if not line.strip() or line.strip().startswith('#'):
            sanitized_lines.append(line)
            continue

        # Check if this is a key: value line
        kv_match = re.match(r'^(\s*)([^:]+):\s*(.*)', line)
        if not kv_match:
            sanitized_lines.append(line)
            continue

        indent, key, value = kv_match.groups()
        key_stripped = key.strip()

        # Never touch date/time fields — colons in their values are valid
        if key_stripped.lower() in {f.lower() for f in DATE_FIELDS}:
            sanitized_lines.append(original_line)
            continue

        # Skip lines that are list items or already quoted
        if value.startswith(('-', '[', '"', "'")):
            sanitized_lines.append(line)
            continue

        # Fix: quote values that contain colons (most common Hugo YAML error)
        # e.g. title: Build Your Own Google Docs: Part Two
        if ':' in value and not value.startswith(('>', '|')):
            escaped = value.replace('"', '\\"')
            value = f'"{escaped}"'
            line = f'{indent}{key}: {value}'
            fixes.append(f'Quoted value with colon: {key_stripped}')

        # Fix: quote values that contain # (YAML treats unquoted # as comment)
        elif '#' in value and not value.startswith(('>', '|')):
            escaped = value.replace('"', '\\"')
            value = f'"{escaped}"'
            line = f'{indent}{key}: {value}'
            fixes.append(f'Quoted value with hash: {key_stripped}')

        # Fix: quote values that start with special YAML characters
        elif value and value[0] in ('*', '&', '!', '`', '@', '{', '}'):
            escaped = value.replace('"', '\\"')
            value = f'"{escaped}"'
            line = f'{indent}{key}: {value}'
            fixes.append(f'Quoted value with special char: {key_stripped}')

        sanitized_lines.append(line)

    new_yaml = '\n'.join(sanitized_lines)
    sanitized_content = f"---\n{new_yaml}\n---\n{body}"

    # Verify the sanitized YAML actually parses
    try:
        yaml.safe_load(new_yaml)
    except yaml.YAMLError as e:
        fixes.append(f"WARNING: YAML still invalid after sanitization: {e}")

    return sanitized_content, fixes


def ensure_and_update_lastmod_field(content: str) -> str:
    """
    Ensure the content has a lastmod field and update it to current date.
    If not present, add it with today's date.
    """
    today_str = str(date.today())

    # Parse YAML front matter
    yaml_pattern = r'^---\s*\n(.*?)\n---\s*\n(.*)'
    match = re.match(yaml_pattern, content, re.DOTALL)

    if not match:
        return content

    yaml_text, body = match.groups()

    try:
        metadata = yaml.safe_load(yaml_text) or {}
    except:
        metadata = {}

    lines = yaml_text.split('\n')
    lastmod_updated = False

    # Check if lastmod exists and update it
    for i, line in enumerate(lines):
        if line.strip().startswith('lastmod:'):
            lines[i] = f'lastmod: {today_str}'
            lastmod_updated = True
            break

    # If lastmod wasn't found, add it
    if not lastmod_updated:
        # Try to add after date field
        date_found = False
        new_lines = []
        for line in lines:
            new_lines.append(line)
            # Insert lastmod after date field
            if line.strip().startswith('date:'):
                date_found = True
                new_lines.append(f'lastmod: {today_str}')

        # If date field wasn't found, add lastmod at appropriate position
        if not date_found:
            insert_position = 0
            for i, line in enumerate(lines):
                if line.strip() and not line.strip().startswith('#'):
                    insert_position = i + 1

            lines.insert(insert_position, f'lastmod: {today_str}')
            new_lines = lines
        else:
            lines = new_lines

    new_yaml_text = '\n'.join(lines)
    new_content = f"---\n{new_yaml_text}\n---\n{body}"

    return new_content

# ----------------------------------------------------
# 6. Updated Folder Structure Functions
# ----------------------------------------------------
def find_blog_post_by_url(source_path: str, target_url: str, domain_info: dict, brand_config: dict = None):
    """
    Find blog post file that matches the target URL by looking for index.md files.
    """
    # Normalize the target URL
    target_url = target_url.rstrip('/')

    # Extract path from URL (remove domain)
    url_path = extract_url_path_from_full_url(target_url)

    print(f"Searching for index.md files matching URL: {url_path}")

    # Get company from domain info
    company = domain_info['company']

    # Use brand config if provided, otherwise use company name
    content_folder = None
    if brand_config and 'content_folder' in brand_config:
        content_folder = brand_config['content_folder']
    elif company in BRAND_CONFIG:
        content_folder = BRAND_CONFIG[company]['content_folder']

    # Extract category from URL path
    parts = url_path.strip('/').split('/')
    category = None
    if len(parts) >= 2:
        category = parts[0]

    # Build optimized search patterns
    search_patterns = []

    if content_folder and category:
        search_patterns.append(f"content/{content_folder}/{category}/**/index.md")

    if content_folder:
        search_patterns.append(f"content/{content_folder}/**/index.md")

    if category:
        search_patterns.append(f"content/**/{category}/**/index.md")

    # Fallback patterns
    search_patterns.extend([
        "content/**/index.md",
        "**/index.md"
    ])

    source_dir = Path(source_path)

    if not source_dir.exists():
        print(f"Source directory not found: {source_path}")
        return None, None

    files_found = 0

    # Try each search pattern
    for pattern in search_patterns:
        md_files = list(source_dir.glob(pattern))

        for md_file in md_files:
            files_found += 1
            try:
                with open(md_file, 'r', encoding='utf-8') as f:
                    content = f.read()

                # Look for YAML front matter with url field
                yaml_pattern = r'^---\s*\n(.*?)\n---\s*\n(.*)'
                match = re.match(yaml_pattern, content, re.DOTALL)

                if match:
                    yaml_text, _ = match.groups()
                    try:
                        metadata = yaml.safe_load(yaml_text) or {}

                        # Check if url matches
                        if 'url' in metadata:
                            file_url = metadata['url'].rstrip('/')
                            if file_url == url_path:
                                print(f"  ✓ Found matching index.md file: {md_file}")
                                # Extract publish date from metadata
                                publish_date = metadata.get('date', '')
                                return md_file, publish_date
                    except Exception:
                        continue

            except Exception:
                continue

    print(f"✗ No matching index.md file found for URL: {url_path}")
    return None, None

def extract_url_path_from_full_url(full_url: str):
    """Extract the URL path from a full URL."""
    try:
        if '://' in full_url:
            path = full_url.split('://', 1)[1]
            path = '/' + path.split('/', 1)[1] if '/' in path else '/'
        else:
            path = full_url

        return path.rstrip('/')
    except:
        return full_url

def extract_slug_from_url(url: str):
    """Extract slug from URL."""
    try:
        parts = url.rstrip('/').split('/')
        if parts:
            slug = parts[-1]
            slug = slug.split('?')[0].split('#')[0]
            return slug.lower()
    except:
        pass
    return ""


RECOMMENDED_ACTION_TITLE_META = "TITLE_META"
RECOMMENDED_ACTION_FULL_REFRESH = "FULL_REFRESH"
RECOMMENDED_ACTION_CONTENT_PLUS_META = "CONTENT_PLUS_META"
_RECOMMENDATION_LOOKUP_CACHE = {}


def normalize_recommended_action_code(raw_value: str) -> str | None:
    """Normalize structured or legacy action text into a canonical code."""
    if not raw_value:
        return None

    text = " ".join(str(raw_value).strip().split())
    upper = text.upper()
    compact = re.sub(r"[^A-Z0-9]+", "_", upper).strip("_")
    if compact in {
        RECOMMENDED_ACTION_TITLE_META,
        RECOMMENDED_ACTION_FULL_REFRESH,
        RECOMMENDED_ACTION_CONTENT_PLUS_META,
    }:
        return compact

    lowered = text.lower()
    if "content refresh + title/meta refresh" in lowered:
        return RECOMMENDED_ACTION_CONTENT_PLUS_META
    if "title/meta refresh" in lowered:
        return RECOMMENDED_ACTION_TITLE_META
    if "full content refresh" in lowered:
        return RECOMMENDED_ACTION_FULL_REFRESH

    return None


def normalize_candidate_url(url: str) -> str:
    """Normalize URLs for lookup against the candidate recommendation CSV."""
    return (url or "").strip().rstrip("/")


def choose_url_column(fieldnames) -> str | None:
    """Choose the real URL column, preferring page/url over helper columns."""
    if not fieldnames:
        return None

    exact_candidates = ["page", "url", "page_url", "pageurl"]
    lowered = [(col, str(col).strip().lower()) for col in fieldnames if col]

    for exact in exact_candidates:
        for original, normalized in lowered:
            if normalized == exact:
                return original

    for original, normalized in lowered:
        if normalized.endswith("_url") and normalized not in {"high_click_url"}:
            return original

    return None


def candidate_csv_path_for_brand(brand: str | None) -> Path:
    """Build the brand-specific candidate CSV path."""
    brand_slug = (brand or "aspose").strip().lower().replace("-", "_")
    return Path("csv") / f"{brand_slug}.csv"


def resolve_input_csv_for_brand(brand: str | None, csv_dir: Path = Path("csv")) -> Path:
    """
    Resolve the CSV used as input for the optimizer.
    Prefer the candidate CSV; fall back to the legacy brand CSV.
    """
    candidate_path = csv_dir / f"{(brand or 'aspose').strip().lower().replace('-', '_')}.csv"
    if candidate_path.exists():
        return candidate_path

    legacy_config = BRAND_CONFIG.get(brand or "aspose", {})
    legacy_csv = legacy_config.get("csv_file")
    if legacy_csv:
        legacy_path = Path(legacy_csv)
        if legacy_path.exists():
            return legacy_path

    return candidate_path


def load_recommendation_lookup(csv_path: Path) -> dict:
    """Load URL -> recommendation mappings from a brand-specific candidate CSV."""
    cache_key = str(csv_path.resolve()) if csv_path.exists() else str(csv_path)
    if cache_key in _RECOMMENDATION_LOOKUP_CACHE:
        return _RECOMMENDATION_LOOKUP_CACHE[cache_key]

    lookup = {}
    if not csv_path.exists():
        _RECOMMENDATION_LOOKUP_CACHE[cache_key] = lookup
        return lookup

    try:
        with open(csv_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames or []
            url_column = choose_url_column(fieldnames)

            recommendation_column = None
            for col in fieldnames:
                if col and col.strip().lower() == "recommended action":
                    recommendation_column = col
                    break

            reason_column = None
            for col in fieldnames:
                if col and "reason" in col.lower() and "recommended action" in col.lower():
                    reason_column = col
                    break

            if not url_column or not recommendation_column:
                _RECOMMENDATION_LOOKUP_CACHE[cache_key] = lookup
                return lookup

            for row in reader:
                url = normalize_candidate_url(row.get(url_column, ""))
                if not url:
                    continue

                code = normalize_recommended_action_code(row.get(recommendation_column, ""))
                reason = ""
                if reason_column:
                    reason = " ".join(str(row.get(reason_column, "")).strip().split())
                if not reason and "|" in str(row.get(recommendation_column, "")):
                    _, raw_reason = str(row.get(recommendation_column, "")).split("|", 1)
                    reason = " ".join(raw_reason.strip().split())

                if code:
                    lookup[url] = {"code": code, "reason": reason}
    except Exception as exc:
        print(f"Warning: Unable to load comparison recommendations from {csv_path}: {exc}")

    _RECOMMENDATION_LOOKUP_CACHE[cache_key] = lookup
    return lookup


def lookup_recommended_action(url: str, recommendation_lookup: dict | None = None) -> dict | None:
    """Return the structured recommendation for a URL, if available."""
    if not recommendation_lookup:
        return None

    normalized_url = normalize_candidate_url(url)
    recommendation = recommendation_lookup.get(normalized_url)
    if recommendation:
        return recommendation

    recommendation = recommendation_lookup.get(f"{normalized_url}/")
    if recommendation:
        return recommendation

    return None


def get_optimization_strategy(action_code: str | None) -> dict:
    """Map a recommendation code to prompt guidance for the optimizer."""
    code = normalize_recommended_action_code(action_code)

    strategies = {
        RECOMMENDED_ACTION_TITLE_META: {
            "code": RECOMMENDED_ACTION_TITLE_META,
            "label": "Title/Meta Refresh",
            "focus": "Improve SEO title, meta description, and summary first.",
            "scope": "Keep body edits minimal, but still protect metadata and snippet quality.",
            "task_lines": [
                "Improve 'seoTitle' (max 60 chars)",
                "Improve 'description' (max 160 chars)",
                "Improve 'summary' to be more compelling while keeping same length",
                "Keep body changes minimal and do not rewrite the full article",
                "Preserve headings, links, code blocks, and section order",
            ],
        },
        RECOMMENDED_ACTION_FULL_REFRESH: {
            "code": RECOMMENDED_ACTION_FULL_REFRESH,
            "label": "Full Content Refresh",
            "focus": "Rewrite the article more broadly while preserving structure and links.",
            "scope": "Use a deeper refresh for weak or volatile pages.",
            "task_lines": [
                "Improve 'seoTitle' (max 60 chars)",
                "Improve 'description' (max 160 chars)",
                "Improve 'summary' to be more compelling while keeping same length",
                "Rewrite weak sections for clarity, depth, and search intent",
                "Preserve links, code blocks, YAML front matter, and overall article structure",
            ],
        },
        RECOMMENDED_ACTION_CONTENT_PLUS_META: {
            "code": RECOMMENDED_ACTION_CONTENT_PLUS_META,
            "label": "Content + Meta Refresh",
            "focus": "Refresh the body content and the metadata together.",
            "scope": "Update the intro, weak sections, and snippet fields in one pass.",
            "task_lines": [
                "Improve 'seoTitle' (max 60 chars)",
                "Improve 'description' (max 160 chars)",
                "Improve 'summary' to be more compelling while keeping same length",
                "Refresh the intro and weak body sections for SEO",
                "Preserve examples, links, code blocks, and heading structure",
            ],
        },
    }

    if code in strategies:
        return strategies[code]

    return {
        "code": "DEFAULT",
        "label": "Balanced Refresh",
        "focus": "Make sensible SEO improvements without changing the article too aggressively.",
        "scope": "Use a moderate refresh when no recommendation code is available.",
        "task_lines": [
            "Improve 'seoTitle' (max 60 chars)",
            "Improve 'description' (max 160 chars)",
            "Improve 'summary' to be more compelling while keeping same length",
            "Make targeted readability improvements without broad rewrites",
            "Preserve links, code blocks, YAML front matter, and section order",
        ],
    }


def build_optimization_prompt(
    content_with_updated_lastmod: str,
    current_date: str,
    current_lastmod: str,
    strategy: dict,
    recommended_action_reason: str = "",
) -> str:
    """Build the optimizer prompt using the selected recommendation strategy."""
    task_lines = "\n".join(
        f"{index + 1}. {line}" for index, line in enumerate(strategy.get("task_lines", []))
    )
    reason_line = recommended_action_reason or "not provided"

    return f"""You are an SEO content optimizer. Your task is to optimize ONLY the content of this blog post for SEO while PRESERVING EXACT formatting.

RECOMMENDED ACTION CODE: {strategy.get('code', 'DEFAULT')}
RECOMMENDED ACTION NAME: {strategy.get('label', 'Balanced Refresh')}
RECOMMENDATION REASON: {reason_line}
STRATEGY FOCUS: {strategy.get('focus', '')}
STRATEGY SCOPE: {strategy.get('scope', '')}

CRITICAL FORMATTING RULES - MUST FOLLOW:
1. PRESERVE the EXACT YAML front matter structure (lines starting with --- to the second ---)
2. DO NOT wrap the output in triple backticks ```markdown``` or any code fences
3. DO NOT add any icons, emojis, or visual elements like 🚀✨📝
4. DO NOT add any images that weren't in the original
5. DO NOT add language identifiers like ```bash, ```csharp - use only ``` for code blocks
6. KEEP the exact same sections in the same order as original
7. ONLY optimize the text content for SEO and readability
8. DO NOT change the 'date' field - keep it as: {current_date}
9. DO NOT change the 'lastmod' field - keep it as: {current_lastmod}
10. DO NOT change the YAML field names or structure
11. DO NOT add tables unless they were in the original
12. DO NOT add FAQ sections unless they were in the original
13. DO NOT add "See Also" sections unless they were in the original
14. Return ONLY the complete markdown file starting with ---

ORIGINAL CONTENT:
{content_with_updated_lastmod}

OPTIMIZATION TASKS (ONLY DO THESE):
{task_lines}

Return the complete optimized blog post starting with "---" and ending with the content."""

# ----------------------------------------------------
# 7. Core Functions Updated for Brand Support
# ----------------------------------------------------
def extract_blog_urls_from_csv(file_path: str, brand: str = None):
    """Extract blog URLs from CSV file, filtering out language-specific URLs and other unwanted patterns."""
    blog_urls = []

    print(f"Reading CSV file: {file_path}")

    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)

            url_column = choose_url_column(reader.fieldnames)
            if not url_column and reader.fieldnames:
                url_column = reader.fieldnames[0]

            # Rows with manual instructions belong to blog_enhancer_agent.py.
            instructions_column = next(
                (col for col in (reader.fieldnames or []) if col and col.strip().lower() == "instructions"),
                None,
            )

            urls_processed = 0
            urls_filtered = 0
            urls_with_instructions = 0

            for row in reader:
                if url_column and url_column in row:
                    url = row[url_column].strip()
                    urls_processed += 1

                    if not url:
                        continue

                    if instructions_column and (row.get(instructions_column) or "").strip():
                        urls_with_instructions += 1
                        continue

                    # Skip if URL contains any of these patterns
                    skip_patterns = [
                        '/tag/',
                        '/page/',
                        '/tags/',
                        '.xml',
                        '/feed/',
                        '/rss/',
                        '/atom/',
                        '/sitemap',
                        '/category/',
                        '/categories/',
                        '/author/',
                        '/archive/',
                        '/search/',
                        '?',
                        '#',
                    ]

                    should_skip = any(pattern in url.lower() for pattern in skip_patterns)

                    # Also skip if URL has language code prefix
                    if has_language_code_prefix(url):
                        should_skip = True

                    if not should_skip:
                        blog_urls.append(url)
                    else:
                        urls_filtered += 1

        # Remove duplicates while preserving order
        seen = set()
        unique_blog_urls = []
        for url in blog_urls:
            if url not in seen:
                seen.add(url)
                unique_blog_urls.append(url)

        print(f"  Processed {urls_processed} URLs from CSV")
        print(f"  Filtered out {urls_filtered} URLs")
        if urls_with_instructions:
            print(f"  Left {urls_with_instructions} URL(s) with manual instructions to blog_enhancer_agent.py")
        print(f"  Found {len(unique_blog_urls)} unique blog URLs (after filtering)")

        return unique_blog_urls

    except FileNotFoundError:
        print(f"ERROR: CSV file not found: {file_path}")
        print(f"Please create {file_path} with your blog URLs")
        return []
    except Exception as e:
        print(f"CSV error: {e}")
        return []

async def optimize_post(
    md_file_path: Path,
    url: str,
    domain_info: dict,
    publish_date: str,
    metrics: dict = None,
    recommended_action_code: str = None,
    recommended_action_reason: str = None,
):
    """Optimize a blog post with domain-aware tracking and retry logic."""
    folder_name = md_file_path.parent.name

    # Extract slug from URL
    slug = extract_slug_from_url(url)

    print(f"\nProcessing: {folder_name} (slug: {slug})")
    print(f"  Domain: {domain_info['full_domain']}")
    print(f"  Source file: {md_file_path}")
    if publish_date:
        print(f"  Publish date: {publish_date}")

    # Check if we can optimize this slug
    can_optimize, reason = can_optimize_slug(domain_info, slug, publish_date, target_url=url)

    if not can_optimize:
        print(f"  Skipping: {reason}")
        return False, "skipped"

    print(f"  Can optimize: {reason}")

    strategy = get_optimization_strategy(recommended_action_code)
    if strategy.get("code") != "DEFAULT":
        print(
            f"  Recommendation: {strategy['code']} - "
            f"{recommended_action_reason or strategy.get('label', '')}"
        )
    elif recommended_action_reason:
        print(f"  Recommendation: DEFAULT - {recommended_action_reason}")

    # Read original content from .md file
    with open(md_file_path, 'r', encoding='utf-8') as f:
        original_content = f.read()

    # ── Pre-flight YAML health check ──────────────────────────────────────
    healthy, health_msg = check_yaml_front_matter_health(md_file_path)
    if not healthy:
        print(f"  Pre-flight: YAML issue detected — {health_msg}")
        print(f"  Attempting pre-sanitization before optimization...")
        original_content, pre_fixes = sanitize_yaml_front_matter(original_content)
        if pre_fixes:
            print(f"  Pre-sanitization fixes applied:")
            for fix in pre_fixes:
                print(f"    - {fix}")
        # Re-check after sanitization
        try:
            match_check = re.match(r'^---\s*\n(.*?)\n---\s*\n', original_content, re.DOTALL)
            if match_check:
                yaml.safe_load(match_check.group(1))
                print(f"  Pre-sanitization succeeded — YAML is now valid.")
            else:
                print(f"  WARNING: YAML still invalid after pre-sanitization — skipping this file.")
                return False, "error"
        except yaml.YAMLError as e:
            print(f"  WARNING: YAML still invalid after pre-sanitization ({e}) — skipping this file.")
            return False, "error"
    # ──────────────────────────────────────────────────────────────────────

    # Extract YAML front matter from the ORIGINAL content (before mutating lastmod)
    yaml_pattern = r'^---\s*\n(.*?)\n---\s*\n(.*)'
    match = re.match(yaml_pattern, original_content, re.DOTALL)

    if match:
        yaml_text, body = match.groups()
        try:
            metadata = yaml.safe_load(yaml_text) or {}
        except:
            metadata = {}
    else:
        metadata = {}
        body = original_content

    current_title = metadata.get('title', 'Untitled Blog Post')
    current_date = metadata.get('date', '')
    original_lastmod = metadata.get('lastmod', '')

    # Extra guard: if lastmod was updated recently, skip even if logs are stale/missing.
    if original_lastmod:
        lastmod_date = parse_strict_date(original_lastmod)
        if not lastmod_date:
            print(f"  Skipping: unable to parse lastmod ({original_lastmod}).")
            return False, "skipped"

        if lastmod_date:
            today = date.today()
            days_since_lastmod = (today - lastmod_date).days
            if days_since_lastmod < 0:
                print(f"  Skipping: lastmod is in the future ({original_lastmod}).")
                return False, "skipped"
            if days_since_lastmod < MIN_DAYS_BETWEEN_OPTIMIZATIONS:
                remaining_days = MIN_DAYS_BETWEEN_OPTIMIZATIONS - days_since_lastmod
                print(f"  Skipping: lastmod updated {days_since_lastmod} days ago. Can optimize again in {remaining_days} days. (front matter)")
                return False, "skipped"

    # Ensure lastmod field exists and update it to today's date (after passing guards)
    content_with_updated_lastmod = ensure_and_update_lastmod_field(original_content)

    # Re-parse YAML from updated content so the prompt preserves the updated lastmod.
    match = re.match(yaml_pattern, content_with_updated_lastmod, re.DOTALL)
    if match:
        yaml_text, body = match.groups()
        try:
            metadata = yaml.safe_load(yaml_text) or {}
        except:
            metadata = {}
    else:
        metadata = {}
        body = content_with_updated_lastmod

    current_lastmod = metadata.get('lastmod', '')

    # Prepare strict instructions for LLM
    prompt = build_optimization_prompt(
        content_with_updated_lastmod=content_with_updated_lastmod,
        current_date=current_date,
        current_lastmod=current_lastmod,
        strategy=strategy,
        recommended_action_reason=recommended_action_reason,
    )

    # Retry configuration
    max_retries = 3
    retry_delay = 2  # seconds
    retry_count = 0

    while retry_count < max_retries:
        try:
            if retry_count > 0:
                print(f"  Retry attempt {retry_count}/{max_retries-1}...")
                await asyncio.sleep(retry_delay * (2 ** (retry_count - 1)))

            print(f"  Optimizing with {MODEL_NAME}...")
            if metrics is not None:
                metrics['api_call_count'] = metrics.get('api_call_count', 0) + 1
                print(f"  Metrics: api_call_count={metrics['api_call_count']}")
                active_metric_key = metrics.get('_active_metric_key')
                if active_metric_key and "family_metrics" in metrics and active_metric_key in metrics["family_metrics"]:
                    metrics["family_metrics"][active_metric_key]['api_call_count'] = (
                        metrics["family_metrics"][active_metric_key].get('api_call_count', 0) + 1
                    )

            # Call LLM with timeout
            response = await client.chat.completions.create(
                model=MODEL_NAME,
                messages=[
                    {
                        "role": "system",
                        "content": """You are a strict technical content formatter. You MUST:
1. Preserve ALL original formatting exactly
2. Do NOT add any code fences (```) around the entire output
3. Do NOT add emojis, icons, or visual elements
4. Do NOT change the YAML structure or field names
5. Do NOT add new sections, tables, or images
6. Only optimize text content for SEO and readability
7. Use ``` for code blocks without language identifiers
8. Return clean markdown starting with --- and ending with content
9. Keep all original links and references exactly
10. DO NOT change the date or lastmod fields"""
                    },
                    {"role": "user", "content": prompt}
                ],
                temperature=0.2,
                max_tokens=4000,
                timeout=30.0
            )

            usage = getattr(response, "usage", None)
            if metrics is not None and usage is not None:
                total_tokens = getattr(usage, "total_tokens", 0) or 0
                prompt_tokens = getattr(usage, "prompt_tokens", 0) or 0
                completion_tokens = getattr(usage, "completion_tokens", 0) or 0
                metrics['token_usage'] = metrics.get('token_usage', 0) + total_tokens
                print(
                    f"  Metrics: token_usage +={total_tokens} "
                    f"(prompt={prompt_tokens}, completion={completion_tokens}) => {metrics['token_usage']}"
                )
                active_metric_key = metrics.get('_active_metric_key')
                if active_metric_key and "family_metrics" in metrics and active_metric_key in metrics["family_metrics"]:
                    metrics["family_metrics"][active_metric_key]['token_usage'] = (
                        metrics["family_metrics"][active_metric_key].get('token_usage', 0) + total_tokens
                    )

            optimized = response.choices[0].message.content.strip()

            if not optimized:
                print(f"  Empty response from LLM")
                if retry_count < max_retries - 1:
                    retry_count += 1
                    continue
                else:
                    return False, "empty_response"

            # If we get here, the API call succeeded
            break

        except asyncio.TimeoutError:
            print(f"  Request timed out after 30 seconds")
            if retry_count < max_retries - 1:
                retry_count += 1
                print(f"  Will retry in {retry_delay * (2 ** (retry_count - 1))} seconds...")
                continue
            else:
                print(f"  Max retries ({max_retries}) exceeded. Giving up.")
                return False, "timeout"
        except Exception as e:
            print(f"  Error during LLM call: {e}")
            if retry_count < max_retries - 1:
                retry_count += 1
                continue
            else:
                print(f"  Max retries ({max_retries}) exceeded. Giving up.")
                return False, "error"

    # Apply post-processing cleanup
    print(f"  Cleaning up formatting...")
    cleaned_content = clean_optimized_content(optimized, content_with_updated_lastmod)

    # Validate the cleaned content
    if not validate_yaml_front_matter(cleaned_content):
        print(f"  Content doesn't have proper YAML front matter after cleaning")
        if not cleaned_content.startswith('---'):
            cleaned_content = '---\n' + cleaned_content

    # ── Post-processing YAML sanitization ─────────────────────────────────
    sanitized_content, fixes = sanitize_yaml_front_matter(cleaned_content)
    if fixes:
        print(f"  YAML sanitization applied:")
        for fix in fixes:
            print(f"    - {fix}")
    else:
        print(f"  YAML front matter OK — no sanitization needed")

    # Validate after sanitization
    if not validate_yaml_front_matter(sanitized_content):
        print(f"  WARNING: YAML front matter still invalid after sanitization — saving original cleaned content")
        sanitized_content = cleaned_content
    # ──────────────────────────────────────────────────────────────────────

    # Save sanitized output back to the original file
    with open(md_file_path, 'w', encoding='utf-8') as f:
        f.write(sanitized_content)

    # Update optimization log for this domain with publish date
    update_optimization_log(domain_info, slug, url, recommended_action=strategy.get("code", ""))

    print(f"  Optimized and saved to: {md_file_path}")

    return True, "optimized"

# ----------------------------------------------------
# 8. Main Function with Brand Support and Daily Limit
# ----------------------------------------------------
async def main(args):
    print("="*60)
    print("BLOG POST OPTIMIZER WITH DOMAIN-AWARE TRACKING")
    print(f"Minimum days between optimizations: {MIN_DAYS_BETWEEN_OPTIMIZATIONS} days")
    print(f"Minimum post age before optimization: {MIN_DAYS_SINCE_PUBLISH} days")
    print(f"Daily limit per domain: {args.limit} (0 = no limit)")
    print(f"Log directory: {LOG_DIR}")
    print(f"Source path: {args.sourcepath}")
    if args.brand:
        print(f"Brand: {args.brand}")
    print("="*60)

    duplicate_titles = audit_duplicate_titles(args.sourcepath, BRAND_CONFIG.get(args.brand) if args.brand else None)
    if duplicate_titles:
        print("\nDuplicate title audit:")
        for item in duplicate_titles:
            print(f"  - '{item['title']}' appears {item['count']} times")
            for record in item["records"]:
                print(f"    • {record['path']}")
        print("  Recommendation: rename one of each duplicate pair, and update `seoTitle`/`summary` so the posts are clearly distinguishable.")
    else:
        print("\nDuplicate title audit: no duplicate titles found.")

    # Ensure csv directory exists
    csv_dir = Path("csv")
    csv_dir.mkdir(exist_ok=True)

    # Start timing
    start_time = time.time()

    # Ensure log directory exists
    Path(LOG_DIR).mkdir(exist_ok=True)

    recommendation_csv = candidate_csv_path_for_brand(args.brand)
    if not recommendation_csv.exists() and args.brand == "aspose":
        legacy_candidates = Path("csv") / "aspose.csv"
        if legacy_candidates.exists():
            recommendation_csv = legacy_candidates

    # Initialize metrics
    metrics = {
        'items_discovered': 0,
        'items_succeeded': 0,
        'items_failed': 0,
        'status': 'success',
        'token_usage': 0,
        'api_call_count': 0,
        'family_metrics': {}
    }

    recommendation_lookup = load_recommendation_lookup(recommendation_csv)
    if recommendation_lookup:
        print(
            f"Loaded {len(recommendation_lookup):,} recommendation mappings "
            f"from {recommendation_csv}"
        )
    else:
        print(
            f"No recommendation mappings found in {recommendation_csv}; "
            "using default optimization strategy."
        )

    # Initialize limit settings
    limit_settings = {
        'limit_per_domain': args.limit,
        'today_counts': {}
    }

    try:
        # Determine which CSV file to use
        if args.brand:
            csv_file = BRAND_CONFIG[args.brand]['csv_file']
            brand_config = BRAND_CONFIG[args.brand]
            print(f"Using CSV file: {csv_file}")
        else:
            csv_file = "input.csv"
            brand_config = None
            print(f"Using CSV file: {csv_file}")

        if not os.path.exists(csv_file):
            print(f"CSV file not found: {csv_file}")
            metrics['status'] = 'fail'
            return metrics

        # Extract URLs
        blog_urls = extract_blog_urls_from_csv(csv_file, args.brand)
        if not blog_urls:
            print("No blog URLs found")
            metrics['status'] = 'success'
            return metrics

        # Filter URLs by brand if specified
        if args.brand and brand_config:
            brand_domains = brand_config['domains']
            filtered_urls = []
            for url in blog_urls:
                domain_match = False
                for domain in brand_domains:
                    if domain in url:
                        domain_match = True
                        break
                if domain_match:
                    filtered_urls.append(url)
                else:
                    print(f"  Skipping URL not matching brand domains: {url}")

            blog_urls = filtered_urls
            print(f"Filtered to {len(blog_urls)} URLs matching brand domains")

        metrics['items_discovered'] = len(blog_urls)
        website_for_run = get_website_for_brand(args.brand)

        # Organize URLs by domain
        urls_by_domain = {}
        for url in blog_urls:
            domain_info = extract_domain_info(url, args.brand)
            domain_key = domain_info['full_domain']
            if domain_key not in urls_by_domain:
                urls_by_domain[domain_key] = {
                    'info': domain_info,
                    'urls': [],
                    'slugs': []
                }
            urls_by_domain[domain_key]['urls'].append(url)

            slug = extract_slug_from_url(url)
            if slug:
                urls_by_domain[domain_key]['slugs'].append(slug)

        # Print domain statistics
        print(f"\nFound URLs from {len(urls_by_domain)} unique domains:")
        for domain_key, data in urls_by_domain.items():
            print(f"  - {domain_key}: {len(data['urls'])} URLs")

        # Process each domain
        all_results = {}
        total_processed = 0

        for domain_key, data in urls_by_domain.items():
            domain_info = data['info']

            print(f"\n{'='*40}")
            print(f"Processing domain: {domain_key}")
            print(f"Log file: logs/{domain_info['company']}/{domain_info['log_filename']}")
            print(f"{'='*40}")

            if not data['urls']:
                print("No URLs found for this domain")
                continue

            # Check daily limit for this domain
            if limit_settings['limit_per_domain'] > 0:
                limit_check, limit_message = check_daily_limit(domain_info, limit_settings)
                print(f"  {limit_message}")

                if not limit_check:
                    print(f"  ⚠️  Skipping all URLs for this domain - daily limit reached")
                    continue
            else:
                limit_check, limit_message = check_daily_limit(domain_info, limit_settings)
                print(f"  {limit_message}")

            # Process each URL for this domain
            domain_results = {
                "optimized": 0,
                "skipped": 0,
                "error": 0,
                "timeout_after_retries": 0,
                "no_file": 0,
                "empty_response": 0,
                "limit_reached": 0
            }

            limit_reached = False

            if limit_settings['limit_per_domain'] > 0 and not limit_check:
                print(f"  ⚠️  Daily limit reached for {domain_key}. Skipping all remaining URLs for this domain.")
                limit_reached = True

            today_optimized = count_optimizations_today_for_domain(domain_info, limit_settings)

            for i, url in enumerate(data['urls'], 1):
                if limit_reached:
                    remaining = len(data['urls']) - i + 1
                    domain_results['limit_reached'] += remaining
                    print(f"  ⚠️  Daily limit reached for {domain_key}. Skipping remaining {remaining} URLs.")
                    break

                print(f"\n[{i}/{len(data['urls'])}] Processing URL: {url}")

                # Find the matching blog post file with brand-aware search
                md_file, publish_date = find_blog_post_by_url(args.sourcepath, url, domain_info, brand_config)

                if not md_file:
                    print(f"  No matching blog post found for URL")
                    domain_results['no_file'] += 1
                    continue

                family_name = derive_family_name_from_md(md_file)
                if not family_name:
                    print(f"  Warning: Product family not found in categories for {md_file}; skipping family metrics for this URL.")
                platform_name = await identify_platform_with_llm(md_file)
                metric_key = None
                family_bucket = None
                if family_name:
                    metric_key, family_bucket = ensure_family_metrics_bucket(metrics, family_name, platform_name)

                slug = extract_slug_from_url(url)
                recommendation = lookup_recommended_action(url, recommendation_lookup)

                can_optimize, reason = can_optimize_slug(domain_info, slug, publish_date, target_url=url)

                if not can_optimize:
                    print(f"  Skipping: {reason}")
                    domain_results['skipped'] += 1
                    if family_bucket is not None:
                        family_bucket['items_discovered'] += 1
                        family_bucket['items_succeeded'] += 1
                    continue

                if limit_settings['limit_per_domain'] > 0 and today_optimized >= limit_settings['limit_per_domain']:
                    print(f"  ⚠️  Daily limit reached for {domain_key}. Skipping remaining URLs.")
                    limit_reached = True
                    continue

                if metric_key:
                    metrics['_active_metric_key'] = metric_key
                success, status = await optimize_post(
                    md_file,
                    url,
                    domain_info,
                    publish_date,
                    metrics,
                    recommended_action_code=(recommendation or {}).get("code"),
                    recommended_action_reason=(recommendation or {}).get("reason"),
                )
                metrics.pop('_active_metric_key', None)
                if status == "timeout":
                    status = "timeout_after_retries"
                domain_results[status] = domain_results.get(status, 0) + 1
                total_processed += 1

                if status in ("optimized", "skipped"):
                    if family_bucket is not None:
                        family_bucket['items_discovered'] += 1
                        family_bucket['items_succeeded'] += 1
                elif status in ("error", "timeout_after_retries", "no_file", "empty_response"):
                    if family_bucket is not None:
                        family_bucket['items_discovered'] += 1
                        family_bucket['items_failed'] += 1
                else:
                    if family_bucket is not None:
                        family_bucket['items_discovered'] += 1
                        family_bucket['items_failed'] += 1

                if success and status == "optimized":
                    today_optimized += 1
                    domain_key_inner = domain_info['full_domain']
                    if domain_key_inner in limit_settings['today_counts']:
                        limit_settings['today_counts'][domain_key_inner]['count'] = today_optimized

            all_results[domain_key] = domain_results

        # Calculate final metrics
        total_optimized = 0
        total_skipped = 0
        total_errors = 0
        total_timeout = 0
        total_no_file = 0
        total_empty_response = 0
        total_limit_reached = 0

        for domain_key, results in all_results.items():
            total_optimized += results['optimized']
            total_skipped += results['skipped']
            total_errors += results.get('error', 0)
            total_timeout += results.get('timeout_after_retries', 0)
            total_no_file += results.get('no_file', 0)
            total_empty_response += results.get('empty_response', 0)
            total_limit_reached += results.get('limit_reached', 0)

        items_succeeded = total_optimized + total_skipped
        items_failed = total_errors + total_timeout + total_no_file + total_empty_response

        metrics['items_succeeded'] = items_succeeded
        metrics['items_failed'] = items_failed
        metrics['items_discovered'] = items_succeeded + items_failed

        # Overall Results
        print("\n" + "="*60)
        print("OPTIMIZATION SUMMARY BY DOMAIN")
        print("="*60)

        for domain_key, results in all_results.items():
            print(f"\n{domain_key}:")
            print(f"  Successfully optimized: {results['optimized']}")
            print(f"  Skipped: {results['skipped']}")
            if results.get('timeout', 0) > 0:
                print(f"  Timeout: {results['timeout']}")
            if results.get('error', 0) > 0:
                print(f"  Errors: {results['error']}")
            if results.get('limit_reached', 0) > 0:
                print(f"  Skipped due to daily limit: {results['limit_reached']}")

        if len(all_results) > 1:
            print("\n" + "="*60)
            print("TOTAL SUMMARY")
            print("="*60)
            print(f"Successfully optimized: {total_optimized}")
            print(f"Skipped: {total_skipped}")

            if total_timeout > 0:
                print(f"Timeout: {total_timeout}")
            if total_errors > 0:
                print(f"Errors: {total_errors}")
            if total_empty_response > 0:
                print(f"Empty LLM response: {total_empty_response}")
            if total_limit_reached > 0:
                print(f"Skipped due to daily limit: {total_limit_reached}")
                print("Note: daily-limit skips are excluded from items_failed.")

        print(f"\nTotal URLs processed: {total_processed}")

        if total_optimized > 0:
            print("Done! Optimized files overwritten in place.")

    except Exception as e:
        print(f"Critical error in main execution: {e}")
        metrics['status'] = 'fail'
        return metrics
    finally:
        end_time = time.time()
        run_duration_ms = int((end_time - start_time) * 1000)
        metrics['run_duration_ms'] = run_duration_ms
        metrics.pop('_active_metric_key', None)

    return metrics

# ----------------------------------------------------
# 9. Run
# ----------------------------------------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Blog Post Optimizer with Domain-Aware Tracking")
    parser.add_argument("--sourcepath", required=True,
                       help="Path to the blog repository (e.g., /user/mac/Documents/conholdate-blog)")
    parser.add_argument("--brand",
                   choices=['aspose', 'aspose-cloud', 'conholdate', 'conholdate-cloud', 'groupdocs', 'groupdocs-cloud'],
                   help="Brand to process")
    parser.add_argument("--limit", type=int, default=3,
                       help="Daily limit per domain (default: 3, use 0 for no limit)")

    args = parser.parse_args()

    # Run the main function and get metrics
    metrics = asyncio.run(main(args))

    print(f"Main returned metrics: {json.dumps(metrics, default=str)}")

    # Send API report(s) after main completes
    if metrics:
        print("\n" + "="*60)
        print("SENDING API REPORT")
        print("="*60)

        website = get_website_for_brand(args.brand)

        send_api_reports_by_family(metrics['status'], metrics, website, "PROD")
    else:
        print("Skipping API report because main() returned no metrics object.")
