# Gemini Bot Dashboard

A web-based admin dashboard for monitoring the Gemini Discord Bot and AWS cloud costs.

## Architecture: The "Home Directory"
The `dashboard` project is designed to be run alongside the `discord_bot` project from a shared "Home Directory" (e.g., `~/code/gemini`). 

The dashboard expects to find the following files in the parent root directory:
- `discord_bot/bot.log` - The bot's stdout stream
- `discord_bot/gemini_responses.log` - The bot's action stream
- `discord_bot/bot.pid` - Used to track the bot's health
- `.gemini_pids` - Used to track background processes
- `registry.json` - Used to track deployed projects (AWS Command)

## How to Run

1. Navigate to the **Home Directory** (the parent of `dashboard`):
   ```bash
   cd ~/code/gemini
   ```

2. Start the dashboard in the background using `nohup`:
   ```bash
   cd dashboard && pkill -f "uvicorn main:app" || true && nohup python3 -m uvicorn main:app --reload --port 8000 > uvicorn.log 2>&1 & echo "[$(date '+%Y-%m-%d %H:%M:%S')] $! - uvicorn main:app --reload - Starting Admin Dashboard" >> ../.gemini_pids
   ```

3. Access the dashboard at `http://localhost:8000`.

## Features
- **Bot Status:** Real-time PID, CPU, and RAM monitoring for the bot script.
- **Process Tracker:** Lists active Gemini CLI instances and other child processes.
- **AWS Cost Viewer:** Fetches live month-to-date and projected monthly costs using Boto3.
- **Log Streaming:** Real-time tailing of log files via WebSockets.
