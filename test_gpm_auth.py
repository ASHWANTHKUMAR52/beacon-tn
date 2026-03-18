import os
from dotenv import load_dotenv
import earthaccess

load_dotenv()

url = "https://gpm1.gesdisc.eosdis.nasa.gov/opendap/GPM_L3/GPM_3IMERGHHE.07/2026/067/3B-HHR-E.MS.MRG.3IMERG.20260308-S093000-E095959.0570.V07C.HDF5.dods"

# Map to what earthaccess expects
os.environ["EARTHDATA_USERNAME"] = os.environ.get("NASA_EARTHDATA_USER", "")
os.environ["EARTHDATA_PASSWORD"] = os.environ.get("NASA_EARTHDATA_PASS", "")

# Login using environment variables
earthaccess.login(strategy="environment")
session = earthaccess.get_requests_https_session()

r = session.get(url, allow_redirects=True)
print("Status:", r.status_code)
if r.status_code != 200:
    print("Content:", r.text[:200])

