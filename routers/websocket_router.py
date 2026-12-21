import json
import logging
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Dict
import uuid

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect, status

from app.core.security import require_internal_origin
from auth import validate_token
from helpers.cx_analysis import get_cx_dashboard_data
from helpers.fetchdb import fetch_initial_ship_data
from helpers.shipments import (
    fetch_active_shipments_structured as fetch_active_shipments,
)
from managers.global_ws_manager import global_ws_manager
from repositories.planner_repo import (
    get_sector_role_for_user,
    repo_get_empire_chain_settings,
    repo_get_user_display_name,
    repo_get_user_empire_role,
    repo_get_user_plan_role,
)

ws_router = APIRouter(dependencies=[Depends(require_internal_origin)])
logger = logging.getLogger("WSRouter")

# Live collaboration presence rooms: plan_id -> { websocket -> { userId, displayName, role } }
PLANNER_ROOMS: Dict[str, Dict[WebSocket, Dict[str, str]]] = {}
# Live sector collaboration rooms: "{empire_id}:{sector_id}" -> { websocket -> { userId, displayName, role } }
PLANNER_SECTOR_ROOMS: Dict[str, Dict[WebSocket, Dict[str, str]]] = {}


def _serialize_planner_presence(plan_id: str) -> list:
    room = PLANNER_ROOMS.get(plan_id, {})
    seen: Dict[str, Dict[str, str]] = {}
    for info in room.values():
        seen[info["userId"]] = info
    return list(seen.values())


async def _leave_all_planner_rooms(websocket: WebSocket):
    left_plans = []
    for plan_id, room in list(PLANNER_ROOMS.items()):
        if websocket in room:
            room.pop(websocket, None)
            await global_ws_manager.unsubscribe(websocket, f"planner:plan:{plan_id}")
            if not room:
                PLANNER_ROOMS.pop(plan_id, None)
            left_plans.append(plan_id)

    for plan_id in left_plans:
        await global_ws_manager.broadcast(
            f"planner:plan:{plan_id}",
            {
                "type": "PLANNER_PRESENCE",
                "planId": plan_id,
                "users": _serialize_planner_presence(plan_id),
            },
        )

    for room_key, room in list(PLANNER_SECTOR_ROOMS.items()):
        if websocket in room:
            room.pop(websocket, None)
            await global_ws_manager.unsubscribe(websocket, f"planner:sector:{room_key}")
            if not room:
                PLANNER_SECTOR_ROOMS.pop(room_key, None)


# --- Helper: JSON Serializer for Decimals & Dates ---
def serialize_payload(data: Any) -> str:
    def default_serializer(obj):
        if isinstance(obj, (datetime, date)):
            # Unix timestamp in milliseconds for frontend compatibility
            return int(obj.timestamp() * 1000) if hasattr(obj, "timestamp") else obj.isoformat()
        if isinstance(obj, Decimal):
            return float(obj)
        return str(obj)

    return json.dumps(data, default=default_serializer)


async def fetch_user_corp_id(pool, userid: str):
    async with pool.acquire() as con:
        userdataid = await con.fetchval("SELECT userdataid FROM users WHERE accountid = $1", userid)
        if userdataid:
            return await con.fetchval(
                "SELECT corporationid FROM corporation_shareholders WHERE userid = $1",
                userdataid,
            )
    return None


async def get_user_from_token(websocket: WebSocket):
    token = websocket.query_params.get("token")
    if not token:
        return None

    pool = websocket.app.state.db.pool
    async with pool.acquire() as conn:
        user_id, _, error = await validate_token(conn, token)

        if not error and user_id.startswith("rec_"):
            row = await conn.fetchrow("SELECT accountid FROM users WHERE xata_id=$1", user_id)
            if row:
                user_id = str(row["accountid"])

        if error:
            return None
        return user_id


@ws_router.websocket("/ws/global")
async def global_websocket_endpoint(websocket: WebSocket):
    # 1. Authentication
    user_id = await get_user_from_token(websocket)
    if not user_id:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    # 2. Connect to Manager
    await global_ws_manager.connect(websocket, user_id)
    db = websocket.app.state.db

    try:
        # --- INITIAL DATA & AUTO-SUBSCRIPTIONS ---

        # Subscribe to personal map channel
        await global_ws_manager.subscribe(websocket, f"map:user:{user_id}")

        # Subscribe to corporation map channel if applicable
        corp_id = await fetch_user_corp_id(db.pool, user_id)
        if corp_id:
            await global_ws_manager.subscribe(websocket, f"map:corp:{corp_id}")

        # Subscribe to cx update channel
        await global_ws_manager.subscribe(websocket, "cx_updates")

        # Subscribe to real-time banking updates channel
        await global_ws_manager.subscribe(websocket, "banking_updates")

        # Send Initial Ship Data
        # initial_ship_data = await fetch_initial_ship_data(db, user_id)
        # await websocket.send_text(serialize_payload({"type": "INITIAL_SHIP_DATA", "data": initial_ship_data}))

        initial_cx_data = await get_cx_dashboard_data(
            db, user_id, datetime.utcnow() - timedelta(days=7), datetime.utcnow()
        )
        await websocket.send_text(
            serialize_payload(
                {
                    "type": "DASHBOARD_UPDATE",
                    "data": {"cx_analytics": initial_cx_data},
                    "timestamp": datetime.utcnow().isoformat(),
                }
            )
        )

        active_shipments = await fetch_active_shipments(db, user_id)
        await websocket.send_text(serialize_payload({"type": "INITIAL_SHIPMENT_DATA", "data": active_shipments}))

        # 3. Message Loop
        while True:
            data = await websocket.receive_text()
            try:
                msg = json.loads(data)
                action = msg.get("action")

                # --- A. SUBSCRIPTIONS ---
                if action == "SUBSCRIBE":
                    channel = msg.get("channel")
                    if channel:
                        await global_ws_manager.subscribe(websocket, channel)

                elif action == "UNSUBSCRIBE":
                    channel = msg.get("channel")
                    if channel:
                        await global_ws_manager.unsubscribe(websocket, channel)

                # --- B. DASHBOARD FETCH LOGIC ---
                elif action == "FETCH_DASHBOARD":
                    filters = msg.get("filters", {})
                    range_mode = filters.get("range", "7D")  # Default to "7D" string
                    start_str = filters.get("startDate")
                    end_str = filters.get("endDate")
                    exchange = filters.get("exchange")

                    # 1. Handle "ALL" (Dynamic calculation inside function)
                    if range_mode == "ALL":
                        start = None
                        end = None

                    # 2. Handle "CUSTOM" (Explicit dates from date picker)
                    elif range_mode == "CUSTOM" and start_str and end_str:
                        start = datetime.fromisoformat(start_str.replace("Z", ""))
                        end = datetime.fromisoformat(end_str.replace("Z", ""))

                    elif start_str and end_str:
                        start = datetime.fromisoformat(start_str.replace("Z", ""))
                        end = datetime.fromisoformat(end_str.replace("Z", ""))
                    # 3. Handle Presets ("24H", "7D", "30D", "1H")
                    else:
                        end = datetime.utcnow()

                        if range_mode == "24H":
                            start = end - timedelta(hours=24)
                        elif range_mode == "7D":
                            start = end - timedelta(days=7)
                        elif range_mode == "30D":
                            start = end - timedelta(days=30)
                        elif range_mode == "1H":
                            start = end - timedelta(hours=1)
                        else:
                            # Fallback safety (e.g. if range is missing or unknown)
                            start = end - timedelta(days=7)

                    cx_data = await get_cx_dashboard_data(db, user_id, start, end, exchange)

                    response = {
                        "type": "DASHBOARD_UPDATE",
                        "data": {"cx_analytics": cx_data},
                        "timestamp": datetime.utcnow().isoformat(),
                    }
                    await websocket.send_text(serialize_payload(response))

                # --- C. GROUP LOGIC ---
                elif action == "GROUP_UPDATE":
                    group_id = msg.get("groupId")
                    if group_id:
                        await global_ws_manager.broadcast(f"group:{group_id}", msg, exclude=websocket)

                # --- C2. EMPIRE BASE PLANNER COLLABORATION ---
                elif action == "PLANNER_JOIN":
                    raw_plan_id = msg.get("planId")
                    try:
                        plan_id = str(uuid.UUID(str(raw_plan_id)))
                    except (ValueError, TypeError):
                        plan_id = None
                    if plan_id:
                        async with db.pool.acquire() as conn:
                            role = await repo_get_user_plan_role(conn, plan_id, user_id)
                            if not role:
                                await websocket.send_text(
                                    serialize_payload(
                                        {"type": "PLANNER_ERROR", "planId": plan_id, "detail": "Access denied"}
                                    )
                                )
                                continue
                            display_name = await repo_get_user_display_name(conn, user_id)

                        await global_ws_manager.subscribe(websocket, f"planner:plan:{plan_id}")
                        PLANNER_ROOMS.setdefault(plan_id, {})[websocket] = {
                            "userId": user_id,
                            "displayName": display_name,
                            "role": role,
                        }
                        await global_ws_manager.broadcast(
                            f"planner:plan:{plan_id}",
                            {
                                "type": "PLANNER_PRESENCE",
                                "planId": plan_id,
                                "users": _serialize_planner_presence(plan_id),
                            },
                        )

                elif action == "PLANNER_LEAVE":
                    raw_plan_id = msg.get("planId")
                    if raw_plan_id and raw_plan_id in PLANNER_ROOMS:
                        PLANNER_ROOMS[raw_plan_id].pop(websocket, None)
                        await global_ws_manager.unsubscribe(websocket, f"planner:plan:{raw_plan_id}")
                        if not PLANNER_ROOMS[raw_plan_id]:
                            PLANNER_ROOMS.pop(raw_plan_id, None)
                        await global_ws_manager.broadcast(
                            f"planner:plan:{raw_plan_id}",
                            {
                                "type": "PLANNER_PRESENCE",
                                "planId": raw_plan_id,
                                "users": _serialize_planner_presence(raw_plan_id),
                            },
                        )

                elif action == "PLANNER_CURSOR":
                    plan_id = msg.get("planId")
                    member_info = PLANNER_ROOMS.get(plan_id, {}).get(websocket)
                    if member_info:
                        await global_ws_manager.broadcast(
                            f"planner:plan:{plan_id}",
                            {
                                "type": "PLANNER_CURSOR",
                                "planId": plan_id,
                                "userId": member_info["userId"],
                                "displayName": member_info["displayName"],
                                "role": member_info["role"],
                                "x": msg.get("x"),
                                "y": msg.get("y"),
                                "section": msg.get("section"),
                            },
                            exclude=websocket,
                        )

                elif action == "PLANNER_STATE_PATCH":
                    plan_id = msg.get("planId")
                    member_info = PLANNER_ROOMS.get(plan_id, {}).get(websocket)
                    if member_info and member_info["role"] in ("owner", "editor"):
                        await global_ws_manager.broadcast(
                            f"planner:plan:{plan_id}",
                            {
                                "type": "PLANNER_STATE_PATCH",
                                "planId": plan_id,
                                "userId": member_info["userId"],
                                "displayName": member_info["displayName"],
                                "state": msg.get("state"),
                            },
                            exclude=websocket,
                        )

                elif action == "PLANNER_SOURCING_PATCH":
                    plan_id = msg.get("planId")
                    member_info = PLANNER_ROOMS.get(plan_id, {}).get(websocket)
                    if member_info and member_info["role"] in ("owner", "editor"):
                        await global_ws_manager.broadcast(
                            f"planner:plan:{plan_id}",
                            {
                                "type": "PLANNER_SOURCING_PATCH",
                                "planId": plan_id,
                                "userId": member_info["userId"],
                                "displayName": member_info["displayName"],
                                "inputSourcingRules": msg.get("inputSourcingRules") or {},
                            },
                            exclude=websocket,
                        )

                elif action == "PLANNER_SECTOR_JOIN":
                    raw_eid = msg.get("empireId")
                    sector_id = str(msg.get("sectorId") or "").strip()
                    try:
                        empire_id = str(uuid.UUID(str(raw_eid)))
                    except (ValueError, TypeError):
                        empire_id = None
                    if empire_id and sector_id:
                        async with db.pool.acquire() as conn:
                            emp_role = await repo_get_user_empire_role(conn, empire_id, user_id)
                            emp_owner = await conn.fetchval("SELECT owner_accountid FROM empires WHERE id = $1::uuid", empire_id)
                            cs = await repo_get_empire_chain_settings(conn, empire_id)
                            sec = next((s for s in (cs.get("sectors") or []) if s.get("id") == sector_id), None)
                            sec_role = get_sector_role_for_user(sec, user_id, str(emp_owner or "")) if sec else None
                            eff_role = sec_role or ("admin" if emp_role in ("owner", "editor") else ("viewer" if emp_role == "viewer" else None))
                            if not eff_role and sec:
                                # Also allow joining the sector room if the user has a directly shared or owned plan in that sector
                                has_plan_in_sec = await conn.fetchval(
                                    """
                                    SELECT 1
                                    FROM base_plans bp
                                    JOIN empires e ON e.id = bp.empire_id
                                    LEFT JOIN base_plan_members bpm ON bpm.plan_id = bp.id AND bpm.accountid = $3::uuid
                                    WHERE bp.empire_id = $1::uuid
                                      AND (e.chain_settings->'planSectors'->>bp.id::text) = $2
                                      AND (bp.owner_accountid = $3::uuid OR bpm.accountid IS NOT NULL)
                                    LIMIT 1
                                    """,
                                    empire_id,
                                    sector_id,
                                    user_id,
                                )
                                if has_plan_in_sec:
                                    eff_role = "viewer"
                            if not eff_role:
                                continue
                            display_name = await repo_get_user_display_name(conn, user_id)
                        room_key = f"{empire_id}:{sector_id}"
                        await global_ws_manager.subscribe(websocket, f"planner:sector:{room_key}")
                        PLANNER_SECTOR_ROOMS.setdefault(room_key, {})[websocket] = {
                            "userId": user_id,
                            "displayName": display_name,
                            "role": eff_role,
                        }

                elif action == "PLANNER_SECTOR_LEAVE":
                    empire_id = str(msg.get("empireId") or "").strip()
                    sector_id = str(msg.get("sectorId") or "").strip()
                    room_key = f"{empire_id}:{sector_id}"
                    if room_key in PLANNER_SECTOR_ROOMS:
                        PLANNER_SECTOR_ROOMS[room_key].pop(websocket, None)
                        await global_ws_manager.unsubscribe(websocket, f"planner:sector:{room_key}")
                        if not PLANNER_SECTOR_ROOMS[room_key]:
                            PLANNER_SECTOR_ROOMS.pop(room_key, None)

                elif action == "PLANNER_SECTOR_CURSOR":
                    empire_id = str(msg.get("empireId") or "").strip()
                    sector_id = str(msg.get("sectorId") or "").strip()
                    room_key = f"{empire_id}:{sector_id}"
                    member_info = PLANNER_SECTOR_ROOMS.get(room_key, {}).get(websocket)
                    if member_info:
                        await global_ws_manager.broadcast(
                            f"planner:sector:{room_key}",
                            {
                                "type": "PLANNER_SECTOR_CURSOR",
                                "empireId": empire_id,
                                "sectorId": sector_id,
                                "userId": member_info["userId"],
                                "displayName": member_info["displayName"],
                                "role": member_info["role"],
                                "x": msg.get("x"),
                                "y": msg.get("y"),
                            },
                            exclude=websocket,
                        )

                elif action == "PLANNER_SECTOR_UPDATE":
                    empire_id = str(msg.get("empireId") or "").strip()
                    sector_id = str(msg.get("sectorId") or "").strip()
                    room_key = f"{empire_id}:{sector_id}"
                    member_info = PLANNER_SECTOR_ROOMS.get(room_key, {}).get(websocket)
                    if member_info and member_info["role"] in ("owner", "admin"):
                        # Broadcast safe event hints (inputSourcingRules + refresh trigger).
                        # Clients re-fetch plans via authorized bootstrap API so viewers never receive hidden plans.
                        await global_ws_manager.broadcast(
                            f"planner:sector:{room_key}",
                            {
                                "type": "PLANNER_SECTOR_UPDATE",
                                "empireId": empire_id,
                                "sectorId": sector_id,
                                "userId": member_info["userId"],
                                "displayName": member_info["displayName"],
                                "patch": msg.get("patch") or {},
                            },
                            exclude=websocket,
                        )

                # --- D. HEARTBEAT ---
                elif action == "PING":
                    await websocket.send_json({"type": "PONG"})

            except json.JSONDecodeError:
                pass
            except Exception as e:
                logger.error(f"Error handling WS message: {e}")

    except WebSocketDisconnect:
        await _leave_all_planner_rooms(websocket)
        await global_ws_manager.disconnect(websocket)
