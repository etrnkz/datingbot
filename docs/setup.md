# Setup

## Requirements

- Python 3.10+
- MongoDB running locally or remotely
- Telegram `API_ID`, `API_HASH`, and `BOT_TOKEN`

## Install & Run

```bash
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your credentials
python main.py
```

On Linux/macOS, `uvloop` is installed and enabled automatically.
