import asyncio
import os
import psutil
import json
import boto3
import sqlite3
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from typing import List, Optional
from pydantic import BaseModel

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# AWS pricing approximations
PRICING = {
    "ec2": {
        "t2.micro": 0.0116, # $/hour
        "t3.micro": 0.0104,
        "t2.small": 0.023,
    },
    "s3": {
        "storage": 0.023, # $/GB/month
        "base_cost": 0.05 # Minimum monthly cost for small buckets
    }
}

# Path to logs (relative to project root)
PROJECT_ROOT = "/Users/chris/code/gemini"
LOG_ROOT = os.environ.get("LOG_ROOT", PROJECT_ROOT)
BOT_LOG = os.path.join(LOG_ROOT, "discord_bot", "bot.log")
GEMINI_LOG = os.path.join(LOG_ROOT, "discord_bot", "gemini_responses.log")
DB_FILE = os.environ.get("GEMINI_DB_PATH", os.path.join(LOG_ROOT, "discord_bot", "gemini.db"))

# Load pricing from file
PRICING_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pricing.json")
try:
    with open(PRICING_FILE, "r") as f:
        PRICING = json.load(f)
except Exception:
    PRICING = {"ec2": {}, "s3": {"base_monthly_cost": 0.05}}

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception:
                pass

manager = ConnectionManager()

def _get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    cur = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name = ? LIMIT 1", (name,))
    return cur.fetchone() is not None

def _normalize_limit(limit: int, default: int = 50, min_v: int = 1, max_v: int = 200) -> int:
    try:
        value = int(limit)
    except Exception:
        value = default
    return max(min_v, min(value, max_v))

def _normalize_offset(offset: int) -> int:
    try:
        value = int(offset)
    except Exception:
        value = 0
    return max(0, value)

def _read_log_page(file_path: str, offset: int, limit: int):
    with open(file_path, "r", errors="replace") as f:
        lines = f.read().splitlines()

    total_lines = len(lines)
    if total_lines == 0:
        return {"lines": [], "next_offset": 0, "has_more": False}

    tail_count = min(offset + limit, total_lines)
    if tail_count <= offset:
        return {"lines": [], "next_offset": offset, "has_more": False}

    page = lines[-tail_count:]
    if offset > 0:
        page = page[:-offset]
    page = page[-limit:]

    return {
        "lines": page,
        "next_offset": offset + len(page),
        "has_more": (offset + len(page)) < total_lines,
    }

async def tail_file(file_path: str, log_type: str):
    """Tails a file and broadcasts new lines to connected clients."""
    if not os.path.exists(file_path):
        # Create empty file if it doesn't exist so we can tail it
        open(file_path, 'a').close()
        
    # Start at the end of the file
    file_size = os.path.getsize(file_path)
    
    while True:
        current_size = os.path.getsize(file_path)
        if current_size < file_size:
            # File was rotated or truncated
            file_size = 0
            
        if current_size > file_size:
            with open(file_path, 'r') as f:
                f.seek(file_size)
                lines = f.readlines()
                for line in lines:
                    msg = json.dumps({"type": "log", "log_type": log_type, "content": line.strip()})
                    await manager.broadcast(msg)
                file_size = current_size
        
        await asyncio.sleep(0.5)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(tail_file(BOT_LOG, "bot"))
    asyncio.create_task(tail_file(GEMINI_LOG, "gemini"))

@app.get("/api/status")
async def get_status():
    bot_process = None
    gemini_processes = []
    
    for proc in psutil.process_iter(['pid', 'name', 'cmdline', 'cwd']):
        try:
            cmdline = proc.info['cmdline'] or []
            cmd_str = " ".join(cmdline).lower()
            cwd = proc.info['cwd'] or ""
            
            # Check if process is running within the project directory or runs the bot
            cmd_joined = " ".join(cmdline)
            is_discord_bot = "src.app.bot" in cmd_str or "discord_bot/src/app/bot" in cmd_str
            is_gemini_runner = "src.app.runner" in cmd_str
            
            if (PROJECT_ROOT in cwd or is_discord_bot) and proc.info['pid'] != os.getpid():
                # Primary Bot: bot.py or gemini_runner.py
                if is_discord_bot and bot_process is None:
                    bot_process = {
                        "pid": proc.info['pid'],
                        "name": proc.info['name'],
                        "cmd": cmd_joined,
                        "cpu": proc.cpu_percent(),
                        "memory": proc.memory_info().rss / (1024 * 1024), # MB
                        "status": proc.status()
                    }
                else:
                    gemini_processes.append({
                        "pid": proc.info['pid'],
                        "name": proc.info['name'],
                        "cmd": cmd_str,
                        "cpu": proc.cpu_percent(),
                        "memory": proc.memory_info().rss / (1024 * 1024), # MB
                        "status": proc.status()
                    })
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            pass
            
    return {
        "bot_online": bot_process is not None,
        "bot": bot_process,
        "gemini_processes": gemini_processes
    }

@app.get("/api/aws/resources")
async def get_aws_resources():
    resources = []
    total_weekly = 0
    total_monthly = 0
    current_mtd = 0
    
    try:
        # Get Current MTD Cost from Cost Explorer
        ce = boto3.client('ce', region_name='us-east-1')
        from datetime import datetime, timedelta
        
        now = datetime.now()
        start_of_month = now.replace(day=1).strftime('%Y-%m-%d')
        end_of_day = (now + timedelta(days=1)).strftime('%Y-%m-%d')
        
        cost_response = ce.get_cost_and_usage(
            TimePeriod={'Start': start_of_month, 'End': end_of_day},
            Granularity='MONTHLY',
            Metrics=['UnblendedCost']
        )
        
        if cost_response.get('ResultsByTime'):
            current_mtd = float(cost_response['ResultsByTime'][0]['Total']['UnblendedCost']['Amount'])

        # EC2 Resources
        ec2 = boto3.client('ec2', region_name='us-east-1')
        instances = ec2.describe_instances()
        
        for reservation in instances.get('Reservations', []):
            for instance in reservation.get('Instances', []):
                if instance['State']['Name'] != 'terminated':
                    name = next((tag['Value'] for tag in instance.get('Tags', []) if tag['Key'] == 'Name'), instance['InstanceId'])
                    itype = instance['InstanceType']
                    status = instance['State']['Name']
                    
                    cost_per_hour = PRICING['ec2'].get(itype, 0.015) # default for unknown
                    if status != 'running':
                        cost_per_hour = 0
                        
                    weekly = cost_per_hour * 24 * 7
                    monthly = cost_per_hour * 24 * 30
                    
                    resources.append({
                        "type": "EC2 Instance",
                        "name": name,
                        "id": instance['InstanceId'],
                        "details": f"{itype} - {status}",
                        "weekly_cost": weekly,
                        "monthly_cost": monthly
                    })
                    total_weekly += weekly
                    total_monthly += monthly

        # S3 Resources
        s3 = boto3.client('s3')
        buckets = s3.list_buckets()
        
        for bucket in buckets.get('Buckets', []):
            name = bucket['Name']
            # We'll assume base cost for now as fetching exact size is slow/requires extra calls
            # But let's try to get a quick approximation if possible
            weekly = PRICING['s3'].get('base_monthly_cost', 0) / 4
            monthly = PRICING['s3'].get('base_monthly_cost', 0)
            
            resources.append({
                "type": "S3 Bucket",
                "name": name,
                "id": name,
                "details": f"Standard Storage",
                "weekly_cost": weekly,
                "monthly_cost": monthly
            })
            total_weekly += weekly
            total_monthly += monthly
            
    except Exception as e:
        return {"status": "error", "message": str(e)}
        
    return {
        "resources": resources,
        "total_weekly": total_weekly,
        "total_monthly": total_monthly,
        "current_mtd": current_mtd
    }

@app.get("/api/logs/{log_type}")
async def get_logs(log_type: str, offset: int = 0, limit: int = 50):
    if log_type == "bot":
        file_path = BOT_LOG
    elif log_type == "gemini":
        file_path = GEMINI_LOG
    else:
        return {"status": "error", "message": "Invalid log type"}
        
    if not os.path.exists(file_path):
        return {"lines": [], "next_offset": 0, "has_more": False}
        
    try:
        safe_offset = max(0, int(offset))
        safe_limit = max(1, min(int(limit), 500))
        return await asyncio.to_thread(_read_log_page, file_path, safe_offset, safe_limit)
    except Exception as e:
        return {"status": "error", "message": str(e)}

def _fetch_contexts_page(
    status: str,
    latest_source: str,
    channel_id: str,
    thread_id: str,
    search: str,
    limit: int,
    offset: int,
):
    conn = _get_db_connection()
    try:
        if not _table_exists(conn, "contexts"):
            return {
                "status": "error",
                "message": "contexts table not found in gemini.db",
                "contexts": [],
                "next_offset": 0,
                "has_more": False,
            }
        if not _table_exists(conn, "context_messages") or not _table_exists(conn, "messages"):
            return {
                "status": "error",
                "message": "context_messages/messages tables not found in gemini.db",
                "contexts": [],
                "next_offset": 0,
                "has_more": False,
            }

        where = ["1=1"]
        params = []

        if status in {"idle", "running"}:
            where.append("c.status = ?")
            params.append(status)

        if latest_source in {"user", "bot"}:
            where.append(
                """
                (
                    SELECT m.source
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                    ORDER BY m.timestamp DESC
                    LIMIT 1
                ) = ?
                """
            )
            params.append(latest_source)

        if channel_id and channel_id.isdigit():
            where.append("c.reply_channel_id = ?")
            params.append(int(channel_id))

        if thread_id and thread_id.isdigit():
            where.append("c.reply_thread_id = ?")
            params.append(int(thread_id))

        if search:
            where.append(
                """
                EXISTS (
                    SELECT 1
                    FROM context_messages cm2
                    JOIN messages m2 ON m2.id = cm2.message_id
                    WHERE cm2.context_id = c.id
                      AND (m2.content LIKE ? OR m2.author LIKE ?)
                )
                """
            )
            like = f"%{search}%"
            params.extend([like, like])

        query = f"""
            SELECT
                c.*,
                (
                    SELECT m.source
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                    ORDER BY m.timestamp DESC
                    LIMIT 1
                ) AS latest_source,
                (
                    SELECT m.content
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                    ORDER BY m.timestamp DESC
                    LIMIT 1
                ) AS latest_content,
                (
                    SELECT m.timestamp
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                    ORDER BY m.timestamp DESC
                    LIMIT 1
                ) AS latest_timestamp,
                (
                    SELECT COUNT(*)
                    FROM context_messages cm
                    WHERE cm.context_id = c.id
                ) AS message_count,
                (
                    SELECT SUM(CASE WHEN m.source = 'user' THEN 1 ELSE 0 END)
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                ) AS user_count,
                (
                    SELECT SUM(CASE WHEN m.source = 'bot' THEN 1 ELSE 0 END)
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                ) AS bot_count,
                (
                    SELECT SUM(
                        CASE
                            WHEN COALESCE(m.delivery_status, CASE WHEN m.delivered = 1 THEN 'sent' ELSE 'pending' END) = 'failed'
                            THEN 1 ELSE 0
                        END
                    )
                    FROM context_messages cm
                    JOIN messages m ON m.id = cm.message_id
                    WHERE cm.context_id = c.id
                ) AS failed_count
            FROM contexts c
            WHERE {" AND ".join(where)}
            ORDER BY COALESCE(latest_timestamp, c.updated_at, c.created_at, 0) DESC
            LIMIT ? OFFSET ?
        """

        rows = conn.execute(query, (*params, limit + 1, offset)).fetchall()
        page_rows = rows[:limit]

        contexts = []
        for row in page_rows:
            contexts.append(
                {
                    "id": row["id"],
                    "status": row["status"],
                    "reply_channel_id": row["reply_channel_id"],
                    "reply_thread_id": row["reply_thread_id"],
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                    "latest_source": row["latest_source"],
                    "latest_content": row["latest_content"],
                    "latest_timestamp": row["latest_timestamp"],
                    "message_count": row["message_count"] or 0,
                    "user_count": row["user_count"] or 0,
                    "bot_count": row["bot_count"] or 0,
                    "failed_count": row["failed_count"] or 0,
                }
            )

        return {
            "status": "ok",
            "contexts": contexts,
            "next_offset": offset + len(contexts),
            "has_more": len(rows) > limit,
        }
    finally:
        conn.close()

def _fetch_context_messages_page(
    context_id: str,
    source: str,
    delivery: str,
    search: str,
    limit: int,
    offset: int,
):
    conn = _get_db_connection()
    try:
        if not _table_exists(conn, "contexts"):
            return {"status": "error", "message": "contexts table not found in gemini.db"}
        if not _table_exists(conn, "context_messages") or not _table_exists(conn, "messages"):
            return {"status": "error", "message": "context_messages/messages tables not found in gemini.db"}

        context = conn.execute("SELECT * FROM contexts WHERE id = ?", (context_id,)).fetchone()
        if not context:
            return {"status": "error", "message": f"context '{context_id}' not found"}

        where = ["cm.context_id = ?"]
        params = [context_id]

        if source in {"user", "bot"}:
            where.append("m.source = ?")
            params.append(source)

        if delivery in {"pending", "sent", "failed"}:
            where.append(
                "COALESCE(m.delivery_status, CASE WHEN m.delivered = 1 THEN 'sent' ELSE 'pending' END) = ?"
            )
            params.append(delivery)

        if search:
            where.append("(m.content LIKE ? OR m.author LIKE ?)")
            like = f"%{search}%"
            params.extend([like, like])

        summary = conn.execute(
            """
            SELECT
                COUNT(*) AS total_messages,
                SUM(CASE WHEN m.source = 'user' THEN 1 ELSE 0 END) AS user_messages,
                SUM(CASE WHEN m.source = 'bot' THEN 1 ELSE 0 END) AS bot_messages,
                SUM(
                    CASE
                        WHEN COALESCE(m.delivery_status, CASE WHEN m.delivered = 1 THEN 'sent' ELSE 'pending' END) = 'failed'
                        THEN 1 ELSE 0
                    END
                ) AS failed_messages
            FROM context_messages cm
            JOIN messages m ON m.id = cm.message_id
            WHERE cm.context_id = ?
            """,
            (context_id,),
        ).fetchone()

        query = f"""
            SELECT
                m.*,
                cm.added_at,
                COALESCE(m.delivery_status, CASE WHEN m.delivered = 1 THEN 'sent' ELSE 'pending' END) AS normalized_delivery_status
            FROM context_messages cm
            JOIN messages m ON m.id = cm.message_id
            WHERE {" AND ".join(where)}
            ORDER BY m.timestamp DESC
            LIMIT ? OFFSET ?
        """
        rows = conn.execute(query, (*params, limit + 1, offset)).fetchall()
        page_rows = rows[:limit]

        messages = []
        for row in page_rows:
            parsed_payload = None
            raw_payload = row["raw_discord_payload"]
            if raw_payload:
                try:
                    parsed_payload = json.loads(raw_payload)
                except Exception:
                    parsed_payload = None

            messages.append(
                {
                    "id": row["id"],
                    "author": row["author"],
                    "content": row["content"],
                    "source": row["source"],
                    "timestamp": row["timestamp"],
                    "channel_id": row["channel_id"],
                    "thread_id": row["thread_id"],
                    "delivered": row["delivered"],
                    "delivered_at": row["delivered_at"],
                    "delivery_status": row["normalized_delivery_status"],
                    "delivery_error": row["delivery_error"],
                    "added_at": row["added_at"],
                    "raw_discord_payload": parsed_payload,
                }
            )

        return {
            "status": "ok",
            "context": {
                "id": context["id"],
                "status": context["status"],
                "reply_channel_id": context["reply_channel_id"],
                "reply_thread_id": context["reply_thread_id"],
                "created_at": context["created_at"],
                "updated_at": context["updated_at"],
            },
            "summary": {
                "total_messages": summary["total_messages"] or 0,
                "user_messages": summary["user_messages"] or 0,
                "bot_messages": summary["bot_messages"] or 0,
                "failed_messages": summary["failed_messages"] or 0,
            },
            "messages": messages,
            "next_offset": offset + len(messages),
            "has_more": len(rows) > limit,
        }
    finally:
        conn.close()

@app.get("/api/messages/contexts")
async def get_message_contexts(
    status: str = "all",
    latest_source: str = "all",
    channel_id: str = "",
    thread_id: str = "",
    search: str = "",
    offset: int = 0,
    limit: int = 50,
):
    safe_limit = _normalize_limit(limit, default=50, min_v=1, max_v=200)
    safe_offset = _normalize_offset(offset)
    return await asyncio.to_thread(
        _fetch_contexts_page,
        (status or "").strip().lower(),
        (latest_source or "").strip().lower(),
        (channel_id or "").strip(),
        (thread_id or "").strip(),
        (search or "").strip(),
        safe_limit,
        safe_offset,
    )

@app.get("/api/messages/context/{context_id}")
async def get_context_messages(
    context_id: str,
    source: str = "all",
    delivery: str = "all",
    search: str = "",
    offset: int = 0,
    limit: int = 100,
):
    safe_limit = _normalize_limit(limit, default=100, min_v=1, max_v=300)
    safe_offset = _normalize_offset(offset)
    return await asyncio.to_thread(
        _fetch_context_messages_page,
        context_id,
        (source or "").strip().lower(),
        (delivery or "").strip().lower(),
        (search or "").strip(),
        safe_limit,
        safe_offset,
    )

@app.post("/api/kill/{pid}")
async def kill_process(pid: int):
    try:
        proc = psutil.Process(pid)
        proc.terminate()
        proc.wait(timeout=3)
        return {"status": "success", "message": f"Process {pid} killed"}
    except psutil.NoSuchProcess:
        return {"status": "error", "message": f"Process {pid} not found"}
    except psutil.TimeoutExpired:
        proc.kill()
        return {"status": "success", "message": f"Process {pid} force killed"}
    except Exception as e:
        return {"status": "error", "message": str(e)}

class GameResult(BaseModel):
    slots_filled: int
    win: bool

@app.post("/api/number-slots/record")
async def record_game(result: GameResult):
    conn = _get_db_connection()
    try:
        conn.execute(
            "INSERT INTO number_slots_game_stats (slots_filled, win) VALUES (?, ?)",
            (result.slots_filled, result.win)
        )
        conn.commit()
    finally:
        conn.close()
    return {"status": "ok"}

@app.get("/api/number-slots/stats")
async def get_game_stats():
    conn = _get_db_connection()
    try:
        # Get distribution of slots filled for failures
        rows = conn.execute(
            "SELECT slots_filled, COUNT(*) as count FROM number_slots_game_stats WHERE win = 0 GROUP BY slots_filled ORDER BY slots_filled"
        ).fetchall()
        
        # Also get total wins and total games
        summary = conn.execute(
            "SELECT COUNT(*) as total, SUM(CASE WHEN win = 1 THEN 1 ELSE 0 END) as wins FROM number_slots_game_stats"
        ).fetchone()
        
        distribution = {row["slots_filled"]: row["count"] for row in rows}
        
        # Ensure all possible slot counts (0-19) are present
        full_distribution = {i: distribution.get(i, 0) for i in range(20)}
        
        return {
            "distribution": full_distribution,
            "total_games": summary["total"] if summary else 0,
            "total_wins": summary["wins"] if summary else 0
        }
    finally:
        conn.close()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Keep connection alive
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

app.mount("/", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static"), html=True), name="static")
