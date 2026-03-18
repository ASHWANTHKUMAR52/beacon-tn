import sys
sys.dont_write_bytecode = True
import threading
import time
import requests
import webview
import uvicorn

def start_server():
    # Run the Uvicorn server in the background
    uvicorn.run("hazard_backend:app", host="127.0.0.1", port=8000, log_level="warning")

def run_app():
    # 1. Start backend server
    server_thread = threading.Thread(target=start_server, daemon=True)
    server_thread.start()

    # 2. Polling loop to wait for the server to be ready
    server_ready = False
    for _ in range(30):
        try:
            r = requests.get("http://127.0.0.1:8000/", timeout=1)
            if r.status_code == 200:
                server_ready = True
                break
        except requests.ConnectionError:
            time.sleep(1)
            
    if not server_ready:
        print("Failed to start the backend server.")
        sys.exit(1)

    # 3. Create the native desktop window
    window = webview.create_window(
        title="Tamil Nadu Hazard Monitor",
        url="http://127.0.0.1:8000/",
        width=1280,
        height=800,
        min_size=(900, 600)
    )
    
    # 4. Start the native UI event loop
    webview.start()

if __name__ == "__main__":
    run_app()
