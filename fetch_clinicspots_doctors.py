import argparse
import csv
import os
import time
from typing import Optional
import requests

# Default specialty/city (can be overridden via --specialty and --city CLI arguments)
DEFAULT_SPECIALTY = "gynecologist"
DEFAULT_CITY = "delhi"
API_SITE_ROOT = "https://live-api.clinicspots.com/api/site"

REQUEST_DELAY = 1.0  # Polite delay (seconds) between requests
MAX_RETRIES = 3
TIMEOUT = 20

FIELDNAMES = [
    "Doctor Name",
    "Mobile Number",
    "Specialization",
    "ClinicSpots API URL",
    "Live Verification",
]


def get_mobile_number(doc: dict) -> str:
    """Return calling_number, else whatsapp_number, else first facility calling_number, else ''."""
    for field in ("calling_number", "whatsapp_number"):
        value = doc.get(field)
        if value:
            return str(value).strip()

    for facility in doc.get("facilities") or []:
        if isinstance(facility, dict):
            facility_number = facility.get("calling_number")
            if facility_number:
                return str(facility_number).strip()

    return ""


def get_specializations(doc: dict) -> str:
    """Join the specializations array into a comma-separated string."""
    raw = doc.get("specializations") or []
    if isinstance(raw, str):
        return raw.strip()
    return ", ".join(str(item).strip() for item in raw if item)


def build_api_url(doc: dict) -> str:
    """Build the doctor's individual API URL (e.g., .../api/site/doctor/dr-kiran-sethi)."""
    path = doc.get("url")
    if isinstance(path, str) and path.strip():
        clean_path = path.strip()
        if not clean_path.startswith("/"):
            clean_path = "/" + clean_path
        return f"{API_SITE_ROOT}{clean_path}"

    slug = doc.get("slug")
    if isinstance(slug, str) and slug.strip():
        return f"{API_SITE_ROOT}/doctor/{slug.strip()}"

    return ""


def fetch_page(session: requests.Session, base_url: str, page: int) -> Optional[dict]:
    """Request a single page with basic retry handling for transient errors."""
    url = f"{base_url}?lang_code&page={page}"

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.get(url, timeout=TIMEOUT)
        except requests.RequestException as exc:
            print(f"[Attempt {attempt}/{MAX_RETRIES}] Page {page} failed: {exc}")
            if attempt < MAX_RETRIES:
                time.sleep(2 * attempt)
                continue
            return None

        if response.status_code == 200:
            try:
                return response.json()
            except ValueError as exc:
                print(f"[Stop] Page {page} returned invalid JSON: {exc}")
                return None

        if response.status_code in (429, 500, 502, 503, 504):
            print(f"[Attempt {attempt}/{MAX_RETRIES}] Page {page} HTTP {response.status_code}; retrying...")
            if attempt < MAX_RETRIES:
                time.sleep(2 * attempt)
                continue
            return None

        print(f"[Stop] Page {page} returned HTTP {response.status_code}.")
        return None

    return None


def save_to_csv(rows: list, filename: str) -> None:
    """Save extracted rows to a UTF-8 CSV file (Excel-friendly)."""
    folder = os.path.dirname(filename)
    if folder:
        os.makedirs(folder, exist_ok=True)
    with open(filename, mode="w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nSaved {len(rows)} doctors to {filename}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch ClinicSpots doctor listings into a CSV.")
    parser.add_argument(
        "--specialty",
        default=DEFAULT_SPECIALTY,
        help="Specialization slug (e.g., dermatologist, gynecologist, endocrinologist)",
    )
    parser.add_argument(
        "--city",
        default=DEFAULT_CITY,
        help="City slug (e.g., delhi, mumbai, hyderabad, chennai, kolkata)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    specialty = args.specialty.strip().lower()
    city = args.city.strip().lower()
    base_url = f"{API_SITE_ROOT}/doctors/{specialty}/{city}"
    output_csv = os.path.join(specialty, f"clinicspots_{specialty}_{city}.csv")

    print(f"Fetching {specialty} in {city} -> {output_csv}")

    session = requests.Session()
    session.headers.update({
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    })

    page = 1
    seen_keys = set()
    rows = []

    try:
        while True:
            payload = fetch_page(session, base_url, page)
            if not isinstance(payload, dict):
                print(f"Stopping at page {page}: no valid response.")
                break

            if not payload.get("success"):
                print(f"Stopping at page {page}: API returned success=false.")
                break

            doctors_block = (payload.get("data") or {}).get("doctors") or {}
            doctors = doctors_block.get("data") or []

            if not isinstance(doctors, list) or not doctors:
                print(f"Stopping at page {page}: no doctor records returned.")
                break

            added_this_page = 0
            for doc in doctors:
                if not isinstance(doc, dict):
                    continue

                # Deduplicate in case listings shift between page requests
                doc_id = doc.get("id")
                dedupe_key = doc_id if doc_id is not None else (doc.get("slug") or doc.get("url"))
                if dedupe_key is not None:
                    if dedupe_key in seen_keys:
                        continue
                    seen_keys.add(dedupe_key)

                rows.append({
                    "Doctor Name": (doc.get("full_name") or "").strip(),
                    "Mobile Number": get_mobile_number(doc),
                    "Specialization": get_specializations(doc),
                    "ClinicSpots API URL": build_api_url(doc),
                    "Live Verification": "Not checked",
                })
                added_this_page += 1

            meta = doctors_block.get("meta") or {}
            page_count = meta.get("page_count")
            has_next_page = meta.get("has_next_page")
            total_label = page_count if page_count is not None else "?"

            print(f"Page {page}/{total_label}: added {added_this_page} | total saved: {len(rows)}")

            if has_next_page is False or (isinstance(page_count, int) and page >= page_count):
                print("Reached the last page.")
                break

            page += 1
            time.sleep(REQUEST_DELAY)
    except KeyboardInterrupt:
        print("\nInterrupted by user — saving collected records so far...")

    if rows:
        save_to_csv(rows, output_csv)
    else:
        print("No records collected.")


if __name__ == "__main__":
    main()