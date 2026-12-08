"""python -m nightswatch.console  ->  http://localhost:8600"""

import uvicorn

if __name__ == "__main__":
    uvicorn.run("nightswatch.console.api:app", host="127.0.0.1", port=8600, log_level="warning")
