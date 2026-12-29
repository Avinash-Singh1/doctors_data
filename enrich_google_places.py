#!/usr/bin/env python3
"""
Enrich ClinicSpots doctor CSV files with Google Business Listing contact details
via the official Google Places API (supports Legacy Text Search + Place Details
and Places API (New)).

Reads the API key from the GOOGLE_PLACES_API_KEY environment variable (never hardcoded).
Infers specialty and city from filenames like:
    clinicspots_<specialty>_<city>.csv

Saves progress incrementally (UTF-8 with BOM / utf-8-sig) and is fully resumable.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import requests

PLACES_NEW_SEARCH_URL = "https://places.googleapis.com/v1/places:searchText"
PLACES_NEW_FIELD_MASK = ",".join(
    [
        "places.id",
        "places.displayName",
        "places.formattedAddress",
        "places.nationalPhoneNumber",
        "places.internationalPhoneNumber",
        "places.websiteUri",
        "places.googleMapsUri",
        "places.primaryTypeDisplayName",
        "places.types",
        "places.businessStatus",
    ]
)

LEGACY_TEXTSEARCH_URL = "https://maps.googleapis.com/maps/api/place/textsearch/json"
LEGACY_DETAILS_URL = "https://maps.googleapis.com/maps/api/place/details/json"
LEGACY_DETAILS_FIELDS = (
    "name,formatted_address,formatted_phone_number,international_phone_number,"
    "website,url,types,business_status"
)

NEW_COLUMNS = [
    "Found Mobile Numbers",
    "Number Type",
    "Clinic / Hospital",
    "Number Source",
    "Lookup Status",
    "GBP Display Name",
    "GBP Address",
    "GBP Website",
    "GBP Maps URL",
]

NAME_STOPWORDS = {
    "dr",
    "doctor",
    "prof",
    "mrs",
    "mr",
    "ms",
    "md",
    "dgo",
    "dnb",
    "mbbs",
    "frcog",
    "mrcog",
    "clinic",
    "hospital",
    "centre",
    "center",
    "care",
    "nursing",
    "home",
    "maternity",
    "fertility",
    "ivf",
    "womens",
    "women",
    "health",
    "speciality",
    "specialty",
    "multispeciality",
    "multispecialty",
    "gynecologist",
    "gynaecologist",
    "obstetrician",
    "obstetrics",
    "gynecology",
    "gynaecology",
    "infertility",
    "laparoscopic",
    "surgeon",
    "consultant",
    "best",
    "the",
    "and",
    "of",
    "in",
    "for",
    "pediatrician",
    "paediatrician",
    "dermatologist",
    "skin",
}

DOCTOR_OR_HEALTH_TYPES = {
    "doctor",
    "hospital",
    "medical_clinic",
    "health",
    "wellness_center",
    "medical_lab",
    "physiotherapist",
    "pharmacy",
    "dentist",
}

COMMON_SINGLE_TOKENS = {
    "kumar", "sharma", "singh", "verma", "gupta", "patel", "reddy", "rao",
    "nair", "menon", "iyer", "devi", "lakshmi", "priya", "anita", "sunita",
    "kavita", "meena", "radha", "sita", "asha", "usha", "rekha", "mala",
    "bala", "rama", "sri", "shri", "babu", "rajan", "nathan", "kiran",
    "arun", "suresh", "ramesh", "mahesh", "rajesh", "vijay", "ajay", "sanjay",
    "deepak", "amit", "sumit", "ankit", "rohit", "mohit", "nikhil", "rahul",
    "joseph", "thomas", "mary", "john", "paul", "khan", "ahmed", "ali",
    "agarwal", "aggarwal", "bansal", "goyal", "jain", "shah", "mehta",
    "desai", "joshi", "kulkarni", "bhat", "shenoy", "hegde", "shetty",
    "das", "sen", "roy", "bose", "ghosh", "dutta", "mitra", "mukherjee",
    "chatterjee", "banerjee", "chakraborty", "sarkar", "mondal", "halder",
    "nambi", "iyengar", "subramanian", "krishnan", "sundaram", "ramachandran",
    "kapoor", "malhotra", "khanna", "chopra", "bhatia", "sethi", "arora",
    "tiwari", "mishra", "pandey", "yadav", "thakur", "choudhary", "chaudhary",
}

# Known incompatible specialty keywords to reject false surname-only matches
INCOMPATIBLE_SPECIALTY_MAP = {
    "gynecologist": {
        "allow": ("gyn", "obst", "obg", "matern", "fertil", "ivf", "women", "woman", "lady", "laparosc", "pregnancy", "mother"),
        "block": ("dental", "dentist", "orthod", "orthop", "ortho ", "cardio", "heart", "neuro", "psychiatr", "psycholog", "eye ", "ophthalm", "ent ", "urolog", "nephro", "kidney", "gastro", "dermat", "skin", "pediatr", "paediatr", "child", "general practitioner", "general physician", "diabet", "oncolog", "pulmon", "chest", "rheumat", "endocrin", "physiotherap", "ayurved", "homeopath"),
    },
    "pediatrician": {
        "allow": ("pediatr", "paediatr", "child", "neonat", "kid", "baby", "infant"),
        "block": ("dental", "dentist", "orthop", "cardio", "neuro", "psychiatr", "eye ", "ophthalm", "ent ", "urolog", "dermat", "skin", "gyn", "obst", "ivf", "fertil"),
    },
    "dermatologist": {
        "allow": ("dermat", "skin", "hair", "cosmet", "aesthet", "tricholog"),
        "block": ("dental", "dentist", "orthop", "cardio", "neuro", "psychiatr", "eye ", "ophthalm", "ent ", "urolog", "gyn", "obst", "ivf", "pediatr"),
    },
}

# Major Indian city STD codes (without leading 0) to catch 10-digit landline/IVR numbers like 8062970546
INDIAN_LANDLINE_PREFIXES = (
    "11", "22", "33", "40", "44", "79", "80", "20",
    "120", "124", "129", "141", "161", "172", "181", "183",
    "261", "265", "281", "312", "341", "343", "361",
    "413", "422", "431", "452", "471", "484", "512", "522",
    "542", "562", "581", "612", "651", "674", "712", "731", "755", "821", "824", "866", "891",
)

_thread_local = threading.local()


def _get_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        _thread_local.session = sess
    return sess


def parse_filename_metadata(csv_path: Path) -> tuple[str, str]:
    """Extract (specialty, city) from clinicspots_<specialty>_<city>.csv."""
    stem = csv_path.stem.lower()
    m = re.match(r"^clinicspots_([a-z0-9-]+)_([a-z0-9-]+)$", stem)
    if not m:
        raise ValueError(
            f"Could not infer specialty/city from filename '{csv_path.name}'. "
            "Pass --specialty and --city explicitly."
        )
    return m.group(1).replace("-", " ").title(), m.group(2).replace("-", " ").title()


def normalize_tokens(text: str) -> list[str]:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", (text or "").lower())
    return [t for t in cleaned.split() if len(t) >= 2 and t not in NAME_STOPWORDS]


def has_incompatible_specialty(specialty: str, candidate_name: str, types: set[str]) -> bool:
    rules = INCOMPATIBLE_SPECIALTY_MAP.get(specialty.lower())
    if not rules:
        return False
    disp_l = (candidate_name or "").lower()
    if "dentist" in types and "gyn" not in disp_l:
        return True
    if any(a in disp_l for a in rules["allow"]):
        return False
    if any(b in disp_l for b in rules["block"]):
        return True
    return False


def doctor_name_match_score(doctor_name: str, candidate_name: str) -> tuple[int, str]:
    """Strict whole-token match between doctor name and GBP display name."""
    doc_tokens = normalize_tokens(doctor_name)
    cand_tokens = set(normalize_tokens(candidate_name))

    if not doc_tokens:
        return 0, "no_tokens"

    matched = [t for t in doc_tokens if t in cand_tokens]
    doc_compact = "".join(doc_tokens)
    cand_compact = re.sub(r"[^a-z0-9]", "", (candidate_name or "").lower())
    if len(matched) < len(doc_tokens) and len(doc_tokens) >= 2 and doc_compact in cand_compact:
        return 105, "exact_name"

    if len(matched) == len(doc_tokens):
        if len(doc_tokens) == 1 and doc_tokens[0] in COMMON_SINGLE_TOKENS:
            return 65, "single_common_name"
        if len(doc_tokens) == 1:
            return 85, "single_distinct_name"
        return 110 + len(matched), "exact_name"

    if len(matched) >= 2:
        return 90 + len(matched), "strong_partial_name"

    if len(matched) == 1:
        tok = matched[0]
        if tok in COMMON_SINGLE_TOKENS or len(tok) < 4:
            return 25, "weak_common_token"
        if tok == doc_tokens[-1]:
            return 60, "surname_only"
        return 50, "given_name_only"

    return 0, "no_name_match"


def is_city_match(city: str, address: str) -> bool:
    city_l = city.lower()
    addr_l = (address or "").lower()
    aliases = {
        "bangalore": ["bangalore", "bengaluru", "karnataka 560"],
        "mumbai": ["mumbai", "bombay", "navi mumbai", "thane", "maharashtra 400"],
        "chennai": ["chennai", "madras", "tamil nadu 600"],
        "kolkata": ["kolkata", "calcutta", "howrah", "bidhannagar", "salt lake", "west bengal 700"],
        "delhi": ["delhi", "new delhi", "1100"],
        "hyderabad": ["hyderabad", "secunderabad", "telangana 500"],
        "pune": ["pune", "pimpri", "chinchwad", "maharashtra 411"],
        "noida": ["noida", "greater noida", "gautam buddha nagar", "uttar pradesh 201"],
    }
    terms = aliases.get(city_l, [city_l])
    return any(term in addr_l for term in terms)


NON_MEDICAL_TYPES = {
    "lodging",
    "hotel",
    "motel",
    "restaurant",
    "cafe",
    "bakery",
    "bar",
    "real_estate_agency",
    "clothing_store",
    "shoe_store",
    "jewelry_store",
    "furniture_store",
    "electronics_store",
    "car_dealer",
    "car_repair",
    "school",
    "university",
    "travel_agency",
    "bank",
    "atm",
}

_rate_lock = threading.Lock()
_last_request_ts = 0.0
_min_request_interval = 0.5


def _rate_limit_wait() -> None:
    global _last_request_ts
    with _rate_lock:
        now = time.monotonic()
        elapsed = now - _last_request_ts
        wait = _min_request_interval - elapsed
        if wait > 0:
            time.sleep(wait)
        _last_request_ts = time.monotonic()


def is_acceptable_match(reason: str, city_ok: bool, has_health_type: bool, types: set[str], disp: str) -> bool:
    if not city_ok or not has_health_type:
        return False
    disp_l = (disp or "").lower()
    if (types & NON_MEDICAL_TYPES) and not any(k in disp_l for k in ("dr ", "dr.", "clinic", "hospital", "gyne", "gynae", "matern", "fertil", "ivf")):
        return False
    # Strict matching only: reject surname-only / given-name-only / common single-token matches
    # that frequently collide with relatives or unrelated doctors in large Indian cities.
    return reason in {"exact_name", "strong_partial_name", "single_distinct_name"}


def choose_best_candidate(
    places: list[dict[str, Any]], doctor_name: str, specialty: str, city: str
) -> tuple[dict[str, Any] | None, str]:
    """Select the highest-scoring GBP candidate that genuinely matches the doctor & city."""
    best_place = None
    best_score = -1.0
    best_reason = "no_results"

    for idx, place in enumerate(places):
        disp = place.get("name", "")
        addr = place.get("formatted_address", "")
        types = set(place.get("types") or [])
        city_ok = is_city_match(city, addr)
        health_ok = bool(types & DOCTOR_OR_HEALTH_TYPES)
        is_doctor_type = "doctor" in types
        is_closed = place.get("business_status") == "CLOSED_PERMANENTLY"

        name_score, reason = doctor_name_match_score(doctor_name, disp)
        if not is_acceptable_match(reason, city_ok, health_ok, types, disp):
            continue

        # Reject incompatible specialties for non-exact matches (prevents e.g. Dr. Lakshmi Devarajan -> Dr. Devarajan General Practitioner)
        if reason not in {"exact_name", "strong_partial_name"} and has_incompatible_specialty(specialty, disp, types):
            continue

        total = float(name_score)
        if health_ok:
            total += 15
        if is_doctor_type:
            total += 10
        if "hospital" in types and "dr" not in disp.lower() and "doctor" not in disp.lower():
            total -= 5
        if is_closed:
            total -= 20
        total -= idx * 0.5

        if total > best_score:
            best_score = total
            best_place = place
            best_reason = reason

    return best_place, best_reason


def classify_indian_phone(phone: str, name_match: str) -> str:
    """Distinguish Indian mobile vs landline/IVR vs toll-free using Google's formatting."""
    if not phone:
        return "Not listed on Google Business Listing"

    clean = phone.strip()
    digits = re.sub(r"\D", "", clean)

    # Toll-free / universal chain numbers (e.g., Apollo 1860 500 1066, 1800 ...)
    if digits.startswith(("1800", "1860", "911800", "911860")):
        kind = "toll-free/chain helpline"
    # Google formats Indian mobile numbers as "+91 98848 97033" (5+5) or "098848 97033"
    elif re.match(r"^\+91\s+[6-9]\d{4}\s+\d{5}$", clean) or re.match(r"^0[6-9]\d{4}\s+\d{5}$", clean):
        kind = "mobile"
    # Google formats landlines/virtual numbers with 2-4 digit STD codes like "+91 80 6297 0546" or "+91 44 2499 0307"
    elif re.match(r"^\+91\s+\d{2,4}\s+\d{3,4}\s+\d{4}$", clean):
        kind = "landline/IVR helpline"
    else:
        local = digits[2:] if digits.startswith("91") and len(digits) == 12 else digits.lstrip("0")
        if len(local) == 10 and local[0] in {"6", "7", "8", "9"} and not any(
            local.startswith(p) for p in INDIAN_LANDLINE_PREFIXES if len(p) == 2 and p in {"80", "44", "40", "33", "22", "20", "11", "79"}
        ):
            kind = "mobile"
        else:
            kind = "landline/IVR helpline"

    if name_match in {"exact_name", "strong_partial_name", "single_distinct_name"}:
        return f"Google Business Listing ({kind} - doctor/own clinic listing; verify if personal)"
    return f"Google Business Listing ({kind} - partial name match; verify doctor vs clinic)"


def _legacy_get(url: str, params: dict[str, Any], max_retries: int = 6, verbose: bool = False) -> dict[str, Any]:
    session = _get_session()
    for attempt in range(max_retries):
        _rate_limit_wait()
        try:
            resp = session.get(url, params=params, timeout=(10, 20))
        except requests.RequestException as exc:
            if verbose:
                print(f"    [retry {attempt+1}] network error: {exc}", flush=True)
            time.sleep(min(2 ** attempt * 1.5, 15.0))
            continue
        if resp.status_code == 200:
            data = resp.json()
            status = data.get("status", "")
            if status in {"OK", "ZERO_RESULTS"}:
                return data
            if status == "OVER_QUERY_LIMIT":
                wait = min(15.0 * (attempt + 1), 65.0)
                print(f"    [rate-limit retry {attempt+1}/{max_retries}] waiting {wait:.0f}s for quota reset...", flush=True)
                time.sleep(wait)
                continue
            if status == "UNKNOWN_ERROR":
                time.sleep(min(2 ** attempt * 1.5, 15.0))
                continue
            err_msg = data.get("error_message", status)
            raise RuntimeError(f"Legacy Places API error ({status}): {err_msg}")
        if resp.status_code in {429, 500, 502, 503, 504}:
            wait = min(15.0 * (attempt + 1), 60.0) if resp.status_code == 429 else min(2 ** attempt * 1.5, 15.0)
            if verbose or resp.status_code == 429:
                print(f"    [retry {attempt+1}] HTTP {resp.status_code}, waiting {wait:.0f}s", flush=True)
            time.sleep(wait)
            continue
        raise RuntimeError(f"Legacy Places API HTTP {resp.status_code}: {resp.text[:300]}")
    raise RuntimeError(f"Legacy Places API failed after {max_retries} retries: {url}")


def search_legacy(api_key: str, query: str, verbose: bool = False) -> list[dict[str, Any]]:
    data = _legacy_get(
        LEGACY_TEXTSEARCH_URL,
        {"query": query, "region": "in", "language": "en", "key": api_key},
        verbose=verbose,
    )
    return data.get("results") or []


def details_legacy(api_key: str, place_id: str, verbose: bool = False) -> dict[str, Any]:
    data = _legacy_get(
        LEGACY_DETAILS_URL,
        {"place_id": place_id, "fields": LEGACY_DETAILS_FIELDS, "key": api_key},
        verbose=verbose,
    )
    return data.get("result") or {}


def search_new(api_key: str, query: str, max_retries: int = 4) -> list[dict[str, Any]]:
    session = _get_session()
    headers = {
        "Content-Type": "application/json",
        "X-Goog-Api-Key": api_key,
        "X-Goog-FieldMask": PLACES_NEW_FIELD_MASK,
    }
    payload = {
        "textQuery": query,
        "languageCode": "en",
        "regionCode": "IN",
        "pageSize": 10,
    }
    for attempt in range(max_retries):
        resp = session.post(PLACES_NEW_SEARCH_URL, headers=headers, json=payload, timeout=30)
        if resp.status_code == 200:
            raw_places = resp.json().get("places") or []
            return [
                {
                    "place_id": p.get("id", ""),
                    "name": (p.get("displayName") or {}).get("text", ""),
                    "formatted_address": p.get("formattedAddress", ""),
                    "formatted_phone_number": p.get("nationalPhoneNumber", ""),
                    "international_phone_number": p.get("internationalPhoneNumber", ""),
                    "website": p.get("websiteUri", ""),
                    "url": p.get("googleMapsUri", ""),
                    "types": p.get("types") or [],
                    "business_status": p.get("businessStatus", ""),
                }
                for p in raw_places
            ]
        if resp.status_code in {429, 500, 502, 503, 504}:
            time.sleep(min(2 ** attempt * 1.5, 20.0))
            continue
        try:
            err_msg = resp.json().get("error", {}).get("message", resp.text[:300])
        except Exception:
            err_msg = resp.text[:300]
        raise RuntimeError(f"Places API (New) HTTP {resp.status_code}: {err_msg}")
    raise RuntimeError(f"Places API (New) failed after {max_retries} retries")


def lookup_doctor_gbp(
    api_key: str,
    doctor_name: str,
    specialty: str,
    primary_spec: str,
    city: str,
    api_mode: str,
    details_cache: dict[str, dict[str, Any]],
    cache_lock: threading.Lock,
    verbose: bool = False,
) -> tuple[dict[str, Any] | None, str]:
    queries = [
        f"{doctor_name} {primary_spec} {city}".strip(),
        f"{doctor_name} {city}".strip(),
    ]

    best_place = None
    best_reason = "no_results"
    best_priority = -1

    priority_map = {
        "exact_name": 5,
        "strong_partial_name": 4,
        "single_distinct_name": 4,
        "surname_only": 3,
        "single_common_name": 2,
        "given_name_only": 1,
    }

    for q_idx, q in enumerate(queries):
        candidates = search_legacy(api_key, q, verbose=verbose) if api_mode == "legacy" else search_new(api_key, q)
        cand, reason = choose_best_candidate(candidates, doctor_name, specialty, city)
        if cand is not None:
            prio = priority_map.get(reason, 0)
            if prio > best_priority:
                best_place = cand
                best_reason = reason
                best_priority = prio
            if prio >= 4:
                break
        if q_idx == 0 and best_priority >= 4:
            break

    if best_place is None:
        return None, best_reason

    if api_mode == "legacy":
        pid = best_place.get("place_id", "")
        if pid:
            with cache_lock:
                cached = details_cache.get(pid)
            if cached is None:
                cached = details_legacy(api_key, pid, verbose=verbose)
                with cache_lock:
                    details_cache[pid] = cached
            if cached:
                best_place = cached

    return best_place, best_reason


def apply_result(row: dict[str, str], best: dict[str, Any] | None, match_reason: str) -> str:
    if best is None:
        row["Found Mobile Numbers"] = ""
        row["Number Type"] = "Not listed on Google Business Listing"
        row["Clinic / Hospital"] = ""
        row["Number Source"] = "Google Places API (no matching GBP found)"
        row["Lookup Status"] = "Not found on GBP"
        row["GBP Display Name"] = ""
        row["GBP Address"] = ""
        row["GBP Website"] = ""
        row["GBP Maps URL"] = ""
        return "not_found"

    disp = (best.get("name") or "").strip()
    addr = (best.get("formatted_address") or "").strip()
    phone = (best.get("international_phone_number") or best.get("formatted_phone_number") or "").strip()
    website = (best.get("website") or "").strip()
    maps_url = (best.get("url") or "").strip()

    row["GBP Display Name"] = disp
    row["GBP Address"] = addr
    row["GBP Website"] = website
    row["GBP Maps URL"] = maps_url
    row["Clinic / Hospital"] = f"{disp} ({addr})" if addr else disp

    is_strong = match_reason in {"exact_name", "strong_partial_name", "single_distinct_name"}

    if phone:
        row["Found Mobile Numbers"] = phone
        num_type = classify_indian_phone(phone, match_reason)
        row["Number Type"] = num_type
        sources = [maps_url] if maps_url else ["Google Business Listing"]
        if website:
            sources.append(website)
        row["Number Source"] = "; ".join(sources)
        row["Lookup Status"] = "Found" if is_strong else "Found (verify match)"
        if "(mobile" in num_type:
            return "mobile_strong" if is_strong else "mobile_partial"
        if "(toll-free" in num_type:
            return "tollfree_strong" if is_strong else "tollfree_partial"
        return "landline_strong" if is_strong else "landline_partial"

    row["Found Mobile Numbers"] = ""
    row["Number Type"] = "No phone on Google Business Listing"
    row["Number Source"] = "; ".join([s for s in [maps_url, website] if s]) or "Google Business Listing"
    row["Lookup Status"] = "GBP found (no phone)"
    return "no_phone_strong" if is_strong else "no_phone_partial"


def enrich_csv(
    csv_path: Path,
    api_key: str,
    api_mode: str = "legacy",
    specialty_override: str | None = None,
    city_override: str | None = None,
    limit: int | None = None,
    workers: int = 5,
    checkpoint_every: int = 25,
    force: bool = False,
    verbose: bool = False,
) -> dict[str, int]:
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    auto_specialty, auto_city = parse_filename_metadata(csv_path)
    specialty = specialty_override or auto_specialty
    city = city_override or auto_city

    with open(csv_path, mode="r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"Empty CSV header in {csv_path}")
        fieldnames = list(reader.fieldnames)
        for col in NEW_COLUMNS:
            if col not in fieldnames:
                fieldnames.append(col)
        rows = list(reader)

    def save_rows() -> None:
        tmp_path = csv_path.with_suffix(".csv.tmp")
        with open(tmp_path, mode="w", newline="", encoding="utf-8-sig") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp_path, csv_path)

    pending_indices: list[int] = []
    skipped = 0
    for idx, row in enumerate(rows):
        current_status = (row.get("Lookup Status") or "").strip()
        if not force and current_status and current_status not in {"Not checked", "API error"}:
            skipped += 1
            continue
        pending_indices.append(idx)
        if limit is not None and len(pending_indices) >= limit:
            break

    stats = {
        "total": len(rows),
        "skipped": skipped,
        "processed_now": 0,
        "mobile": 0,
        "landline": 0,
        "tollfree": 0,
        "gbp_no_phone": 0,
        "not_found": 0,
        "strong_match": 0,
        "partial_match": 0,
    }

    print(
        f"\n=== Processing {csv_path.name} (Specialty: {specialty}, City: {city}, "
        f"Total: {len(rows)}, Pending: {len(pending_indices)}, Skipped: {skipped}, Workers: {workers}) ===",
        flush=True,
    )

    if not pending_indices:
        return stats

    details_cache: dict[str, dict[str, Any]] = {}
    cache_lock = threading.Lock()
    dirty = 0

    def task(idx: int) -> tuple[int, dict[str, Any] | None, str]:
        row = rows[idx]
        doctor_name = (row.get("Doctor Name") or "").strip()
        row_spec = (row.get("Specialization") or specialty).strip()
        primary_spec = row_spec.split(",")[0].strip() if row_spec else specialty
        best, reason = lookup_doctor_gbp(
            api_key=api_key,
            doctor_name=doctor_name,
            specialty=specialty,
            primary_spec=primary_spec,
            city=city,
            api_mode=api_mode,
            details_cache=details_cache,
            cache_lock=cache_lock,
            verbose=verbose,
        )
        return idx, best, reason

    try:
        # Process in bounded chunks so Ctrl+C / errors / progress remain snappy
        chunk_size = max(checkpoint_every, workers * 4)
        for start in range(0, len(pending_indices), chunk_size):
            chunk = pending_indices[start : start + chunk_size]
            with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
                futures = {executor.submit(task, idx): idx for idx in chunk}
                for fut in as_completed(futures):
                    idx, best, reason = fut.result()
                    outcome = apply_result(rows[idx], best, reason)
                    stats["processed_now"] += 1
                    dirty += 1

                    if outcome == "not_found":
                        stats["not_found"] += 1
                    else:
                        if outcome.endswith("_strong"):
                            stats["strong_match"] += 1
                        else:
                            stats["partial_match"] += 1
                        if outcome.startswith("mobile"):
                            stats["mobile"] += 1
                        elif outcome.startswith("tollfree"):
                            stats["tollfree"] += 1
                        elif outcome.startswith("landline"):
                            stats["landline"] += 1
                        elif outcome.startswith("no_phone"):
                            stats["gbp_no_phone"] += 1

                    if verbose:
                        print(
                            f"    [{stats['processed_now']}/{len(pending_indices)}] {rows[idx].get('Doctor Name')} -> "
                            f"{rows[idx].get('Lookup Status')} | {rows[idx].get('Found Mobile Numbers')}",
                            flush=True,
                        )

                    if dirty >= checkpoint_every:
                        save_rows()
                        dirty = 0
                        print(
                            f"  [{stats['processed_now']}/{len(pending_indices)}] "
                            f"mobile={stats['mobile']} landline={stats['landline']} tollfree={stats['tollfree']} "
                            f"no_phone={stats['gbp_no_phone']} not_found={stats['not_found']}",
                            flush=True,
                        )
    finally:
        if dirty > 0:
            save_rows()

    print(
        f"Done {csv_path.name}: processed_now={stats['processed_now']}, skipped={stats['skipped']}, "
        f"mobile={stats['mobile']}, landline={stats['landline']}, tollfree={stats['tollfree']}, "
        f"gbp_no_phone={stats['gbp_no_phone']}, not_found={stats['not_found']}, "
        f"strong_match={stats['strong_match']}, partial_match={stats['partial_match']}",
        flush=True,
    )
    return stats


def main() -> int:
    parser = argparse.ArgumentParser(description="Enrich ClinicSpots doctor CSVs using Google Places API.")
    parser.add_argument("csv_files", nargs="+", help="One or more CSV file paths to enrich.")
    parser.add_argument("--api", choices=["legacy", "new"], default="legacy", help="Places API flavor (default: legacy).")
    parser.add_argument("--specialty", help="Override specialty inferred from filename.")
    parser.add_argument("--city", help="Override city inferred from filename.")
    parser.add_argument("--limit", type=int, default=None, help="Max new rows to process per file.")
    parser.add_argument("--workers", type=int, default=2, help="Concurrent worker threads (default: 2).")
    parser.add_argument("--min-interval", type=float, default=0.5, help="Minimum seconds between HTTP requests globally (default: 0.5).")
    parser.add_argument("--checkpoint-every", type=int, default=25, help="Save CSV every N processed rows.")
    parser.add_argument("--force", action="store_true", help="Re-query rows that already have a Lookup Status.")
    parser.add_argument("--verbose", action="store_true", help="Log every doctor lookup and retry.")
    args = parser.parse_args()

    global _min_request_interval
    _min_request_interval = max(0.0, args.min_interval)

    api_key = os.environ.get("GOOGLE_PLACES_API_KEY", "").strip()
    if not api_key:
        print("ERROR: GOOGLE_PLACES_API_KEY environment variable is not set.", file=sys.stderr)
        return 1

    try:
        for file_str in args.csv_files:
            enrich_csv(
                Path(file_str),
                api_key=api_key,
                api_mode=args.api,
                specialty_override=args.specialty,
                city_override=args.city,
                limit=args.limit,
                workers=args.workers,
                checkpoint_every=args.checkpoint_every,
                force=args.force,
                verbose=args.verbose,
            )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
