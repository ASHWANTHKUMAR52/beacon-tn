import os
import zipfile
import urllib.request
import json
import base64

# Configuration
STATIC_DIR = os.path.join(os.path.dirname(__file__), 'static')
ZIP_FILE = 'deploy.zip'
# Note: For security, a real token should ideally be passed, but for this automated task 
# we will prompt the user to drag and drop OR we can try an open deploy if they have a site ID.
# Since we don't have their Netlify Token, we have to ask them or just package the file.

print("Packaging static files...")
with zipfile.ZipFile(ZIP_FILE, 'w', zipfile.ZIP_DEFLATED) as zipf:
    # Rename netlify_index.html to index.html in the zip
    for root, dirs, files in os.walk(STATIC_DIR):
        for file in files:
            file_path = os.path.join(root, file)
            arcname = os.path.relpath(file_path, STATIC_DIR)
            if arcname == "index.html":
                continue  # Skip original index.html
            if arcname == "netlify_index.html":
                arcname = "index.html"
            zipf.write(file_path, arcname)

print(f"Packaged frontend to {ZIP_FILE}")
print("\nTo deploy to Netlify:")
print("1. Go to https://app.netlify.com/drop")
print(f"2. Drag and drop the {os.path.abspath(ZIP_FILE)} file into the dropping area.")
print("3. Your site will be live instantly!")
