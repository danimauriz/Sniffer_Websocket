import asyncio
import csv
import json
import os
from datetime import datetime, timezone

import websockets


WS_URL = "ws://10.85.193.80/ws"

CSV_PATH = f"datos_ws_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

FIELDS = [
    "battery_current",
    "raw_battery_current",
    "output_current",
    "raw_output_current",
    "panel",
    "raw_panel_voltage",
    "battery",
    "raw_battery_voltage",
    "power",
    "duty",
    "charger_mode",
    "enable_output",
    "overcurrent",
    "elapsed_ticks",
    "battery_avg"
]


def ensure_csv_header(CSV_PATH, header):
    if not os.path.exists(CSV_PATH) or os.path.getsize(CSV_PATH) == 0:
        with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=header)
            writer.writeheader()


def utc_iso():
    return datetime.now(timezone.utc).isoformat()


def parse_message(raw):
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"raw": raw}


def row_from_payload(payload):
    row = {"timestamp_utc": utc_iso()}
    for k in FIELDS:
        row[k] = payload.get(k, "")
    return row


async def consume_and_save():
    header = ["timestamp_utc"] + FIELDS
    ensure_csv_header(CSV_PATH, header)

    while True:
        try:
            print("Intentando conectar a:", WS_URL)

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20
            ) as ws:
                print("Conectado a:", WS_URL)

                with open(CSV_PATH, "a", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=header)

                    async for message in ws:
                        if isinstance(message, bytes):
                            message = message.decode("utf-8", errors="replace")

                        payload = parse_message(message)
                        row = row_from_payload(payload)
                        writer.writerow(row)
                        f.flush()

                        print("Guardado:", row)

        except Exception as e:
            print("Error / desconexión:", repr(e))
            print("Reintentando en 3s...")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(consume_and_save())