import json
import os

os.environ["INITIAL_ORDER_COUNT"] = "0"
from app import app  # noqa: E402

if __name__ == "__main__":
    with open("openapi.json", "w", encoding="utf-8") as f:
        json.dump(app.openapi(), f, indent=2)
    print("Exported openapi.json")