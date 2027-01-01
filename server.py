
import os
import time
import threading
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests
import pyotp
from flask import Flask, jsonify, request
from flask_cors import CORS
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

app = Flask(__name__)
CORS(app)
logging.basicConfig(level=logging.INFO)

# Render Environment Variables
API_KEY = os.getenv("ANGEL_API_KEY", "")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE", "")
PIN = os.getenv("ANGEL_PIN", "")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET", "")
ADMIN_KEY = os.getenv("BACKEND_ADMIN_KEY", "")

NIFTY_TOKEN = "99926000"
NSE = 1
NFO = 2

smart = None
jwt_token = None
feed_token = None
ws = None
ws_connected = False

ticks = {}
subscriptions = set()
lock = threading.RLock()

MASTER_URL = (
    "https://margincalculator.angelbroking.com/"
    "OpenAPI_File/files/OpenAPIScripMaster.json"
)

def angel_login():
    global smart, jwt_token, feed_token

    if not all([API_KEY, CLIENT_CODE, PIN, TOTP_SECRET]):
        raise Exception("Render Environment Variables missing hain")

    smart = SmartConnect(api_key=API_KEY)
    otp = pyotp.TOTP(TOTP_SECRET).now()

    result = smart.generateSession(CLIENT_CODE, PIN, otp)

    if not result or not result.get("status"):
        raise Exception("Angel One login failed: " + str(result))

    jwt_token = result["data"]["jwtToken"]
    feed_token = smart.getfeedToken()

    logging.info("Angel One login successful")


def on_data(wsapp, message):
    try:
        if not isinstance(message, dict):
            return

        token = str(
            message.get("token")
            or message.get("symbolToken")
            or ""
        )

        raw = message.get(
            "last_traded_price",
            message.get("ltp")
        )

        if not token or raw is None:
            return

        price = float(raw)

        # SmartAPI prices are commonly sent in paise.
        if price > 100000:
            price = price / 100

        with lock:
            ticks[token] = {
                "token": token,
                "ltp": price,
                "received_at": time.time()
            }

    except Exception:
        logging.exception("Tick parsing error")


def on_open(wsapp):
    global ws_connected
    ws_connected = True
    logging.info("Angel WebSocket connected")

    try:
        grouped = {}
        for exchange_type, token in subscriptions:
            grouped.setdefault(exchange_type, []).append(token)

        token_list = [
            {"exchangeType": ex, "tokens": tokens}
            for ex, tokens in grouped.items()
        ]

        if token_list:
            ws.subscribe("deepu001", 1, token_list)

    except Exception:
        logging.exception("Subscription error")


def on_error(wsapp, error):
    global ws_connected
    ws_connected = False
    logging.error("WebSocket error: %s", error)


def on_close(wsapp):
    global ws_connected
    ws_connected = False
    logging.warning("WebSocket closed")


def start_websocket():
    global ws

    if not smart:
        angel_login()

    ws = SmartWebSocketV2(
        jwt_token,
        API_KEY,
        CLIENT_CODE,
        feed_token
    )

    ws.on_open = on_open
    ws.on_data = on_data
    ws.on_error = on_error
    ws.on_close = on_close

    threading.Thread(
        target=ws.connect,
        daemon=True
    ).start()


def subscribe_token(token, exchange_type):
    if not smart:
        raise Exception("Pehle Angel One login karein")

    key = (int(exchange_type), str(token))

    if key in subscriptions:
        return

    subscriptions.add(key)

    if ws_connected:
        ws.subscribe(
            "deepu001",
            1,
            [{
                "exchangeType": int(exchange_type),
                "tokens": [str(token)]
            }]
        )


@app.get("/")
def home():
    return jsonify({
        "app": "Deepu Intraday Edge",
        "backend": "Angel One",
        "status": "running"
    })


@app.get("/api/health")
def health():
    return jsonify({
        "status": "ok",
        "angel_logged_in": bool(smart),
        "websocket_connected": ws_connected
    })


@app.post("/api/login")
def login_api():
    if not ADMIN_KEY:
        return jsonify({
            "ok": False,
            "error": "BACKEND_ADMIN_KEY Render mein set nahi hai"
        }), 500

    if request.headers.get("X-Admin-Key") != ADMIN_KEY:
        return jsonify({
            "ok": False,
            "error": "Unauthorized"
        }), 401

    try:
        angel_login()
        start_websocket()
        subscribe_token(NIFTY_TOKEN, NSE)

        return jsonify({
            "ok": True,
            "message": "Angel One login started"
        })

    except Exception as e:
        return jsonify({
            "ok": False,
            "error": str(e)
        }), 400


@app.get("/api/nifty/instruments")
def get_instruments():
    try:
        response = requests.get(
            MASTER_URL,
            timeout=30
        )
        response.raise_for_status()
        master = response.json()

        instruments = []

        for item in master:
            if (
                str(item.get("name", "")).upper() == "NIFTY"
                and str(item.get("exch_seg", "")).upper() == "NFO"
                and str(item.get("instrumenttype", "")).upper() == "OPTIDX"
            ):
                instruments.append({
                    "symbol": item.get("symbol", ""),
                    "token": str(item.get("token", "")),
                    "expiry": item.get("expiry", ""),
                    "strike": item.get("strike", ""),
                    "lotsize": item.get("lotsize", "")
                })

        expiries = sorted(set(
            x["expiry"] for x in instruments if x["expiry"]
        ))

        return jsonify({
            "ok": True,
            "expiries": expiries,
            "instruments": instruments
        })

    except Exception as e:
        return jsonify({
            "ok": False,
            "error": str(e)
        }), 500


@app.post("/api/subscribe")
def subscribe_api():
    try:
        data = request.get_json(force=True)

        token = str(data["token"])
        exchange_type = int(data.get("exchangeType", NFO))

        subscribe_token(token, exchange_type)

        return jsonify({
            "ok": True,
            "token": token,
            "message": "Subscribed"
        })

    except Exception as e:
        return jsonify({
            "ok": False,
            "error": str(e)
        }), 400


@app.get("/api/ticks")
def get_ticks():
    tokens = [
        x for x in request.args.get("tokens", "").split(",")
        if x
    ]

    with lock:
        result = {
            token: ticks.get(token)
            for token in tokens
        }

    return jsonify({
        "ok": True,
        "websocket_connected": ws_connected,
        "ticks": result
    })


@app.get("/api/history")
def history_api():
    try:
        if not smart:
            angel_login()

        token = request.args.get("token", NIFTY_TOKEN)
        exchange = request.args.get("exchange", "NSE")
        interval = request.args.get("interval", "FIVE_MINUTE")
        days = min(max(int(request.args.get("days", "3")), 1), 30)

        now = datetime.now(ZoneInfo("Asia/Kolkata"))
        start = now - timedelta(days=days)

        params = {
            "exchange": exchange,
            "symboltoken": token,
            "interval": interval,
            "fromdate": start.strftime("%Y-%m-%d %H:%M"),
            "todate": now.strftime("%Y-%m-%d %H:%M")
        }

        result = smart.getCandleData(params)

        if not result or not result.get("status"):
            return jsonify({
                "ok": False,
                "error": str(result)
            }), 400

        candles = []

        for row in result.get("data", []):
            stamp_text = row[0].replace("Z", "+00:00")
            dt = datetime.fromisoformat(stamp_text)

            if dt.tzinfo is None:
                dt = dt.replace(
                    tzinfo=ZoneInfo("Asia/Kolkata")
                )

            candles.append({
                "time": int(dt.timestamp()),
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": int(row[5]) if len(row) > 5 else 0
            })

        return jsonify({
            "ok": True,
            "candles": candles
        })

    except Exception as e:
        return jsonify({
            "ok": False,
            "error": str(e)
        }), 500


if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(
        host="0.0.0.0",
        port=port
    )
