# doctors_data

Scripts and CSV datasets for fetching ClinicSpots doctor listings by specialization and city and enriching them with publicly listed contact details from Google Business Listings (via the official Google Places API).

## Structure

- `fetch_clinicspots_doctors.py` — Fetches doctors from the ClinicSpots API by `--specialty` and `--city` into `<specialty>/clinicspots_<specialty>_<city>.csv`.
- `enrich_google_places.py` — Resumable script that infers specialty/city from each CSV filename and enriches rows with Google Business Listing phone numbers, websites, and Maps URLs using the official Google Places API. Reads the API key from the `GOOGLE_PLACES_API_KEY` environment variable.
- `dermatologist/` — Dermatologist CSV datasets (5 cities).
- `gynecologist/` — Gynecologist CSV datasets (8 cities; partially enriched with Google Business Listing / web lookup data).
- `pediatrician/` — Pediatrician CSV datasets (8 cities).

## Usage

### 1. Setup

```powershell
py -m venv .venv
.\.venv\Scripts\pip install requests
```

### 2. Fetch doctors

```powershell
.\.venv\Scripts\python.exe fetch_clinicspots_doctors.py --specialty gynecologist --city delhi
```

### 3. Enrich with Google Places API

```powershell
$env:GOOGLE_PLACES_API_KEY="YOUR_GOOGLE_PLACES_API_KEY"
.\.venv\Scripts\python.exe enrich_google_places.py `
  "gynecologist\clinicspots_gynecologist_mumbai.csv" `
  "gynecologist\clinicspots_gynecologist_delhi.csv" `
  "gynecologist\clinicspots_gynecologist_bangalore.csv" `
  --workers 2 --min-interval 0.55 --checkpoint-every 25
```

Completed rows are automatically skipped so interrupted runs can safely resume.

## Gynecologist Enrichment Status

| City CSV | Done / Total | Remaining |
|---|---:|---:|
| `clinicspots_gynecologist_noida.csv` | 74 / 74 | 0 |
| `clinicspots_gynecologist_pune.csv` | 105 / 105 | 0 |
| `clinicspots_gynecologist_kolkata.csv` | 70 / 70 | 0 |
| `clinicspots_gynecologist_chennai.csv` | 313 / 313 | 0 |
| `clinicspots_gynecologist_hyderabad.csv` | 342 / 342 | 0 |
| `clinicspots_gynecologist_mumbai.csv` | 150 / 348 | 198 |
| `clinicspots_gynecologist_delhi.csv` | 0 / 476 | 476 |
| `clinicspots_gynecologist_bangalore.csv` | 0 / 540 | 540 |
