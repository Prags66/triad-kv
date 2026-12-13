"""Start everything: python main.py  ->  dashboard at http://127.0.0.1:8000"""
import os
import uvicorn

if __name__ == "__main__":
    uvicorn.run("coordinator.api:app", host=os.getenv("HOST", "127.0.0.1"), port=8000, log_level="warning")
