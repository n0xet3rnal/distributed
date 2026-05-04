"""
fetch_zone_lookup.py — Download the official NYC Taxi Zone lookup CSV.
Run once after activating your venv.
"""
import urllib.request, os

URL  = "https://d37ci6vzurychx.cloudfront.net/misc/taxi+_zone_lookup.csv"
DEST = os.path.join(os.path.dirname(__file__), "taxi_zone_lookup.csv")

if os.path.exists(DEST):
    print(f"Already exists: {DEST}")
else:
    print(f"Downloading zone lookup → {DEST}")
    urllib.request.urlretrieve(URL, DEST)
    print("Done.")
