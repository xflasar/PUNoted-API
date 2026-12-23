import json
import logging
from typing import Any, Dict, Literal, Optional
import uuid

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from services.user import ensure_prunplanner_apikey_column

from app.core.redis_client import redis_client
from app.core.security import require_internal_origin
from app.db.dependencies import get_db
from auth import get_current_user_id
from managers.global_ws_manager import global_ws_manager


async def _notify_planner_refresh(account_ids: set, reason: str) -> None:
    """Send a lightweight refresh signal directly to affected users' active WebSockets."""
    if not account_ids:
        return
    payload = json.dumps({"type": "PLANNER_REFRESH", "reason": reason})
    for uid in account_ids:
        if not uid:
            continue
        sockets = list(global_ws_manager.user_sockets.get(str(uid), ()))
        for ws in sockets:
            try:
                await ws.send_text(payload)
            except Exception:
                pass
from repositories.planner_repo import (
    repo_create_empire,
    repo_create_plan,
    repo_delete_empire,
    repo_delete_plan,
    repo_get_empire_chain_external_flows,
    repo_get_empire_chain_settings,
    repo_get_plan,
    repo_update_empire_chain_settings,
    validate_material_pricing_rules,
    repo_get_planner_bootstrap,
    repo_get_planets_catalog,
    repo_get_user_empire_role,
    repo_get_user_plan_role,
    get_sector_role_for_user,
    repo_get_plan_version,
    repo_list_plan_versions,
    repo_remove_empire_member,
    repo_remove_plan_member,
    repo_restore_plan_version,
    repo_save_plan,
    repo_sync_live_sites,
    repo_update_empire,
    repo_upsert_empire_member,
    repo_upsert_plan_member,
)

planner_internal_router = APIRouter(dependencies=[Depends(require_internal_origin)])
logger = logging.getLogger("planner_internal_router")

PLANETS_CATALOG_CACHE_KEY = "planner:planets_catalog:v1"
PLANETS_CATALOG_TTL = 3600


def _validate_uuid(val: str, label: str = "ID") -> str:
    try:
        return str(uuid.UUID(str(val)))
    except ValueError:
        raise HTTPException(status_code=400, detail=f"Invalid {label} format")


class CreateEmpireRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    home_planet_id: Optional[str] = None
    home_planet_natural_id: Optional[str] = None
    home_planet_name: Optional[str] = None
    home_system_id: Optional[str] = None
    primary_station: str = "IC1"
    cx_settings: Literal["market", "corp"] = "market"


class UpdateEmpireRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=120)
    home_planet_id: Optional[str] = None
    home_planet_natural_id: Optional[str] = None
    home_planet_name: Optional[str] = None
    home_system_id: Optional[str] = None
    primary_station: Optional[str] = None
    cx_settings: Optional[Literal["market", "corp"]] = None
    clear_home: bool = False


class MemberRequest(BaseModel):
    accountid: Optional[str] = None
    username: Optional[str] = None
    role: Literal["viewer", "editor"] = "viewer"


class CreatePlanRequest(BaseModel):
    empire_id: str
    name: str = Field(..., min_length=1, max_length=120)
    planet_id: str
    planet_natural_id: Optional[str] = None
    planet_name: Optional[str] = None
    description: Optional[str] = None
    plan_data: Dict[str, Any] = Field(default_factory=dict)


class SavePlanRequest(BaseModel):
    plan_data: Optional[Dict[str, Any]] = None
    expected_version: Optional[int] = None
    save_mode: Literal["autosave", "save", "checkpoint"] = "save"
    label: Optional[str] = None
    summary: Optional[str] = None
    name: Optional[str] = None
    description: Optional[str] = None
    is_public: Optional[bool] = None


async def _resolve_target_accountid(conn, accountid: Optional[str], username: Optional[str]) -> str:
    if accountid:
        valid = _validate_uuid(accountid, "accountid")
        exists = await conn.fetchval("SELECT accountid FROM users WHERE accountid = $1::uuid", valid)
        if not exists:
            raise HTTPException(status_code=404, detail="Target user not found")
        return str(exists)
    if username and username.strip():
        row = await conn.fetchrow(
            """
            SELECT u.accountid
            FROM users u
            LEFT JOIN users_data ud ON ud.userid = u.userdataid
            WHERE lower(u.username) = lower($1)
               OR lower(u.displayname) = lower($1)
               OR lower(ud.displayname) = lower($1)
            LIMIT 1
            """,
            username.strip(),
        )
        if not row:
            raise HTTPException(status_code=404, detail=f"User '{username}' not found")
        return str(row["accountid"])
    raise HTTPException(status_code=400, detail="accountid or username is required")


@planner_internal_router.get("/bootstrap")
async def get_planner_bootstrap(request: Request, user_id: str = Depends(get_current_user_id)):
    db = get_db(request)
    try:
        async with db.pool.acquire() as conn:
            data = await repo_get_planner_bootstrap(conn, user_id)
        return {"success": True, **data}
    except Exception as e:
        logger.error(f"Planner bootstrap failed for {user_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to load planner data")


@planner_internal_router.get("/planets")
async def get_planner_planets(request: Request, user_id: str = Depends(get_current_user_id)):
    try:
        cached = await redis_client.get(PLANETS_CATALOG_CACHE_KEY)
        if cached:
            return {"success": True, **json.loads(cached)}
    except Exception:
        pass

    db = get_db(request)
    try:
        async with db.pool.acquire() as conn:
            catalog = await repo_get_planets_catalog(conn)
        try:
            await redis_client.set(PLANETS_CATALOG_CACHE_KEY, json.dumps(catalog), ex=PLANETS_CATALOG_TTL)
        except Exception:
            pass
        return {"success": True, **catalog}
    except Exception as e:
        logger.error(f"Failed to load planner planets catalog: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to load planets catalog")


# ----------------------------------------------------------------------------
# EMPIRES
# ----------------------------------------------------------------------------

@planner_internal_router.post("/empires")
async def create_empire(payload: CreateEmpireRequest, request: Request, user_id: str = Depends(get_current_user_id)):
    db = get_db(request)
    async with db.pool.acquire() as conn:
        empire = await repo_create_empire(
            conn,
            user_id,
            payload.name,
            payload.home_planet_id,
            payload.home_planet_natural_id,
            payload.home_planet_name,
            payload.home_system_id,
            payload.primary_station,
            payload.cx_settings,
        )
    return {"success": True, "empire": empire}


@planner_internal_router.patch("/empires/{empire_id}")
async def update_empire(
    empire_id: str,
    payload: UpdateEmpireRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if role not in ("owner", "editor"):
            raise HTTPException(status_code=403, detail="Insufficient permissions on this empire")
        empire = await repo_update_empire(
            conn,
            eid,
            payload.name,
            payload.home_planet_id,
            payload.home_planet_natural_id,
            payload.home_planet_name,
            payload.home_system_id,
            payload.primary_station,
            payload.cx_settings,
            clear_home=payload.clear_home,
        )
        if not empire:
            raise HTTPException(status_code=404, detail="Empire not found")
    return {"success": True, "empire": empire}


@planner_internal_router.delete("/empires/{empire_id}")
async def delete_empire(empire_id: str, request: Request, user_id: str = Depends(get_current_user_id)):
    eid = _validate_uuid(empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if role != "owner":
            raise HTTPException(status_code=403, detail="Only empire owner can delete it")
        await repo_delete_empire(conn, eid)
    return {"success": True}


@planner_internal_router.post("/empires/{empire_id}/members")
async def upsert_empire_member(
    empire_id: str,
    payload: MemberRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if role != "owner":
            raise HTTPException(status_code=403, detail="Only empire owner can manage members")
        target_id = await _resolve_target_accountid(conn, payload.accountid, payload.username)
        if target_id == user_id:
            raise HTTPException(status_code=400, detail="Cannot add yourself as a member")
        await repo_upsert_empire_member(conn, eid, target_id, payload.role, user_id)
        data = await repo_get_planner_bootstrap(conn, user_id)
        empire = next((e for e in data["empires"] if e["id"] == eid), None)
    return {"success": True, "members": empire["members"] if empire else []}


@planner_internal_router.delete("/empires/{empire_id}/members/{member_id}")
async def remove_empire_member(
    empire_id: str,
    member_id: str,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    mid = _validate_uuid(member_id, "member_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if role != "owner":
            raise HTTPException(status_code=403, detail="Only empire owner can remove members")
        await repo_remove_empire_member(conn, eid, mid)
    return {"success": True}


# ----------------------------------------------------------------------------
# BASE PLANS
# ----------------------------------------------------------------------------

@planner_internal_router.get("/plans/{plan_id}")
async def get_plan(plan_id: str, request: Request, user_id: str = Depends(get_current_user_id)):
    pid = _validate_uuid(plan_id, "plan_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        plan = await repo_get_plan(conn, pid, user_id)
        if not plan:
            raise HTTPException(status_code=404, detail="Plan not found or access denied")
    return {"success": True, "plan": plan}


@planner_internal_router.post("/plans")
async def create_plan(payload: CreatePlanRequest, request: Request, user_id: str = Depends(get_current_user_id)):
    eid = _validate_uuid(payload.empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if role not in ("owner", "editor"):
            emp_owner = await conn.fetchval("SELECT owner_accountid FROM empires WHERE id = $1::uuid", eid)
            settings = await repo_get_empire_chain_settings(conn, eid)
            is_sector_manager = emp_owner is not None and any(
                get_sector_role_for_user(s, user_id, str(emp_owner)) in ("owner", "admin")
                for s in (settings.get("sectors") or [])
            )
            if not is_sector_manager:
                raise HTTPException(status_code=403, detail="Insufficient permissions to create plan in this empire")
        plan = await repo_create_plan(
            conn,
            eid,
            user_id,
            payload.name,
            payload.planet_id,
            payload.planet_natural_id,
            payload.planet_name,
            payload.description,
            payload.plan_data,
        )
    return {"success": True, "plan": plan}


@planner_internal_router.patch("/plans/{plan_id}")
async def save_plan(
    plan_id: str,
    payload: SavePlanRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    pid = _validate_uuid(plan_id, "plan_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if role not in ("owner", "editor"):
            raise HTTPException(status_code=403, detail="Insufficient permissions to edit this plan")
        result = await repo_save_plan(
            conn,
            pid,
            user_id,
            payload.plan_data,
            payload.expected_version,
            save_mode=payload.save_mode,
            label=payload.label,
            summary=payload.summary,
            name=payload.name,
            description=payload.description,
            is_public=payload.is_public,
            can_manage_meta=(role == "owner"),
        )
    if result.get("not_found"):
        raise HTTPException(status_code=404, detail="Plan not found")
    if result.get("conflict"):
        raise HTTPException(
            status_code=409,
            detail={
                "message": "Plan was modified by another editor",
                "current_version": result.get("current_version"),
                "plan": result.get("plan"),
            },
        )

    plan = result["plan"]
    await global_ws_manager.broadcast(
        f"planner:plan:{pid}",
        {
            "type": "PLANNER_SAVED",
            "planId": pid,
            "version": plan["version"],
            "savedBy": user_id,
            "updatedAt": plan["updated_at"],
            "saveMode": payload.save_mode,
        },
    )
    return {"success": True, "plan": plan}


@planner_internal_router.delete("/plans/{plan_id}")
async def delete_plan(plan_id: str, request: Request, user_id: str = Depends(get_current_user_id)):
    pid = _validate_uuid(plan_id, "plan_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if role != "owner":
            raise HTTPException(status_code=403, detail="Only plan owner can delete it")
        await repo_delete_plan(conn, pid)
    return {"success": True}


@planner_internal_router.post("/plans/{plan_id}/members")
async def upsert_plan_member(
    plan_id: str,
    payload: MemberRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    pid = _validate_uuid(plan_id, "plan_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if role != "owner":
            raise HTTPException(status_code=403, detail="Only plan owner can manage members")
        target_id = await _resolve_target_accountid(conn, payload.accountid, payload.username)
        if target_id == user_id:
            raise HTTPException(status_code=400, detail="Cannot add yourself as a member")
        await repo_upsert_plan_member(conn, pid, target_id, payload.role, user_id)
        plan = await repo_get_plan(conn, pid, user_id)
    await _notify_planner_refresh({str(target_id)}, "plan_member_added")
    return {"success": True, "members": plan["members"] if plan else []}


@planner_internal_router.delete("/plans/{plan_id}/members/{member_id}")
async def remove_plan_member(
    plan_id: str,
    member_id: str,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    pid = _validate_uuid(plan_id, "plan_id")
    mid = _validate_uuid(member_id, "member_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if role != "owner":
            raise HTTPException(status_code=403, detail="Only plan owner can remove members")
        await repo_remove_plan_member(conn, pid, mid)
    return {"success": True}


@planner_internal_router.get("/plans/{plan_id}/versions")
async def list_plan_versions(plan_id: str, request: Request, user_id: str = Depends(get_current_user_id)):
    pid = _validate_uuid(plan_id, "plan_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if not role:
            raise HTTPException(status_code=403, detail="Access denied")
        versions = await repo_list_plan_versions(conn, pid)
    return {"success": True, "versions": versions}


@planner_internal_router.get("/plans/{plan_id}/versions/{version_id}")
async def get_plan_version(
    plan_id: str,
    version_id: str,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    pid = _validate_uuid(plan_id, "plan_id")
    vid = _validate_uuid(version_id, "version_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if not role:
            raise HTTPException(status_code=403, detail="Access denied")
        version = await repo_get_plan_version(conn, pid, vid)
        if not version:
            raise HTTPException(status_code=404, detail="Version not found")
    return {"success": True, "version": version}


@planner_internal_router.post("/plans/{plan_id}/versions/{version_id}/restore")
async def restore_plan_version(
    plan_id: str,
    version_id: str,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    pid = _validate_uuid(plan_id, "plan_id")
    vid = _validate_uuid(version_id, "version_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_plan_role(conn, pid, user_id)
        if role not in ("owner", "editor"):
            raise HTTPException(status_code=403, detail="Insufficient permissions to restore version")
        plan = await repo_restore_plan_version(conn, pid, vid, user_id)
        if not plan:
            raise HTTPException(status_code=404, detail="Version or plan not found")

    await global_ws_manager.broadcast(
        f"planner:plan:{pid}",
        {
            "type": "PLANNER_STATE_RESTORED",
            "planId": pid,
            "version": plan["version"],
            "plan_data": plan["plan_data"],
            "restoredBy": user_id,
        },
    )
    return {"success": True, "plan": plan}


class SyncLiveSitesRequest(BaseModel):
    empire_id: str


@planner_internal_router.post("/sync-live-sites")
async def sync_live_sites(
    payload: SyncLiveSitesRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(payload.empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if role not in ("owner", "editor"):
            raise HTTPException(status_code=403, detail="Insufficient permissions to sync live sites in this empire")
        result = await repo_sync_live_sites(conn, user_id, eid)
    return {"success": True, **result}


class UpdateChainSettingsRequest(BaseModel):
    inputSourcingRules: Optional[Dict[str, str]] = None
    allocationRules: Optional[Dict[str, Any]] = None
    materialPricingRules: Optional[Dict[str, Any]] = None
    pricingPresets: Optional[list] = None
    activePricingPresetId: Optional[str] = None
    planPriorities: Optional[Dict[str, int]] = None
    sectors: Optional[list] = None
    planSectors: Optional[Dict[str, str]] = None
    sectorTransfers: Optional[list] = None


@planner_internal_router.get("/empires/{empire_id}/chain-settings")
async def get_empire_chain_settings(
    empire_id: str,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if not role:
            raise HTTPException(status_code=403, detail="Insufficient permissions on this empire")
        settings = await repo_get_empire_chain_settings(conn, eid)
    return {"success": True, "chainSettings": settings}


@planner_internal_router.patch("/empires/{empire_id}/chain-settings")
async def update_empire_chain_settings(
    empire_id: str,
    payload: UpdateChainSettingsRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        emp_owner = await conn.fetchval("SELECT owner_accountid FROM empires WHERE id = $1::uuid", eid)
        if emp_owner is None:
            raise HTTPException(status_code=404, detail="Empire not found")
        emp_owner_str = str(emp_owner)
        current_settings = await repo_get_empire_chain_settings(conn, eid)
        current_sectors = {s["id"]: s for s in (current_settings.get("sectors") or [])}
        user_sector_roles = {
            sid: get_sector_role_for_user(s, user_id, emp_owner_str)
            for sid, s in current_sectors.items()
        }
        is_sector_manager = any(r in ("owner", "admin") for r in user_sector_roles.values())
        if role not in ("owner", "editor") and not is_sector_manager:
            raise HTTPException(status_code=403, detail="Insufficient permissions to update empire chain settings")

        patch = payload.model_dump(exclude_none=True)
        # Enforce sector ownership rules when sectors are updated
        if "sectors" in patch and isinstance(patch["sectors"], list) and role != "owner":
            incoming_by_id = {
                str(s.get("id") or "").strip(): s
                for s in patch["sectors"]
                if isinstance(s, dict) and str(s.get("id") or "").strip()
            }
            # Prevent deleting sectors unless user is the sector owner
            for sid, old_sec in current_sectors.items():
                if sid not in incoming_by_id:
                    if user_sector_roles.get(sid) == "admin":
                        raise HTTPException(
                            status_code=403,
                            detail=f"Only the sector owner can delete '{old_sec.get('name', sid)}'",
                        )
            # Prevent changing ownerAccountId (ownership transfer) unless user is current sector owner
            for sid, new_sec in incoming_by_id.items():
                if sid in current_sectors:
                    old_sec = current_sectors[sid]
                    old_owner = str(old_sec.get("ownerAccountId") or emp_owner_str)
                    new_owner = str(new_sec.get("ownerAccountId") or old_owner)
                    if new_owner != old_owner and user_sector_roles.get(sid) != "owner":
                        raise HTTPException(
                            status_code=403,
                            detail=f"Only the sector owner can transfer ownership of '{old_sec.get('name', sid)}'",
                        )
                    # Non-empire-owner sector admins/viewers cannot mutate sectors they don't manage
                    if role != "editor" and user_sector_roles.get(sid) not in ("owner", "admin"):
                        incoming_by_id[sid] = old_sec
            # Preserve any existing sectors the non-empire-owner caller didn't receive in their filtered list
            if role not in ("owner", "editor"):
                for sid, old_sec in current_sectors.items():
                    if sid not in incoming_by_id and user_sector_roles.get(sid) not in ("owner", "admin"):
                        incoming_by_id[sid] = old_sec
            patch["sectors"] = list(incoming_by_id.values())

        # When a user is removed from a sector's members, also drop ALL of their slots, linked live plans,
        # planSectors entries, and viewerEnabledPlanIds from that sector.
        if "sectors" in patch and isinstance(patch["sectors"], list):
            for new_sec in patch["sectors"]:
                if not isinstance(new_sec, dict):
                    continue
                sid = str(new_sec.get("id") or "")
                old_sec = current_sectors.get(sid)
                if not old_sec:
                    continue
                old_mids = {str(m.get("accountid")) for m in (old_sec.get("members") or []) if m.get("accountid")}
                new_mids = {str(m.get("accountid")) for m in (new_sec.get("members") or []) if m.get("accountid")}
                # Check both newly removed members AND any pre-existing orphaned targetAccountId
                # that is no longer in this sector's members (or owner).
                sec_owner_id = str(new_sec.get("ownerAccountId") or old_sec.get("ownerAccountId") or emp_owner_str)
                active_ids = set(new_mids) | {sec_owner_id}
                removed_mids = old_mids - new_mids
                orphaned_targets = {
                    str(c.get("targetAccountId"))
                    for c in (new_sec.get("coopAssignments") or [])
                    if isinstance(c, dict) and c.get("targetAccountId") and str(c.get("targetAccountId")) not in active_ids
                }
                evict_ids = removed_mids | orphaned_targets
                if not evict_ids:
                    continue
                # Find every plan owned by the removed/orphaned user(s) that is referenced in this sector
                candidate_pids = set()
                for c in (new_sec.get("coopAssignments") or []) + (old_sec.get("coopAssignments") or []):
                    if isinstance(c, dict) and c.get("planId"):
                        candidate_pids.add(str(c["planId"]))
                cur_ps = patch.get("planSectors") if isinstance(patch.get("planSectors"), dict) else dict(current_settings.get("planSectors") or {})
                for pid, ps_sid in list(cur_ps.items()):
                    if str(ps_sid) == sid:
                        candidate_pids.add(str(pid))
                removed_plan_ids = set()
                if candidate_pids:
                    owned_rows = await conn.fetch(
                        "SELECT id::text FROM base_plans WHERE id::text = ANY($1::text[]) AND owner_accountid::text = ANY($2::text[])",
                        list(candidate_pids),
                        list(evict_ids),
                    )
                    removed_plan_ids = {r["id"] for r in owned_rows}
                if isinstance(new_sec.get("coopAssignments"), list):
                    new_sec["coopAssignments"] = [
                        c for c in new_sec["coopAssignments"]
                        if not (
                            isinstance(c, dict)
                            and (
                                str(c.get("targetAccountId") or "") in evict_ids
                                or str(c.get("planId") or "") in removed_plan_ids
                            )
                        )
                    ]
                if removed_plan_ids:
                    if isinstance(new_sec.get("viewerEnabledPlanIds"), list):
                        new_sec["viewerEnabledPlanIds"] = [
                            pid for pid in new_sec["viewerEnabledPlanIds"] if str(pid) not in removed_plan_ids
                        ]
                    for pid in removed_plan_ids:
                        if str(cur_ps.get(pid) or "") == sid:
                            cur_ps.pop(pid, None)
                    patch["planSectors"] = cur_ps

        if payload.materialPricingRules is not None:
            mp_err = validate_material_pricing_rules(payload.materialPricingRules)
            if mp_err:
                raise HTTPException(status_code=422, detail=mp_err)

        updated = await repo_update_empire_chain_settings(
            conn,
            eid,
            patch,
        )
        if updated is None:
            raise HTTPException(status_code=404, detail="Empire not found")
        # Ping every affected sector owner/member so newly added/removed users refresh immediately
        notify_ids = {emp_owner_str}
        for src in (current_settings.get("sectors") or []) + (updated.get("sectors") or []):
            oid = src.get("ownerAccountId")
            if oid:
                notify_ids.add(str(oid))
            for m in src.get("members") or []:
                mid = m.get("accountid")
                if mid:
                    notify_ids.add(str(mid))
            for coop in src.get("coopAssignments") or []:
                if isinstance(coop, dict) and coop.get("targetAccountId"):
                    notify_ids.add(str(coop["targetAccountId"]))
        notify_ids.discard(str(user_id))
    await _notify_planner_refresh(notify_ids, "sector_updated")
    return {"success": True, "chainSettings": updated}


class RespondSectorInviteRequest(BaseModel):
    action: str


@planner_internal_router.post("/empires/{empire_id}/sectors/{sector_id}/invite/respond")
async def respond_sector_invite(
    empire_id: str,
    sector_id: str,
    payload: RespondSectorInviteRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    action = str(payload.action or "").strip().lower()
    if action not in ("accept", "reject"):
        raise HTTPException(status_code=400, detail="action must be 'accept' or 'reject'")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        emp_owner = await conn.fetchval("SELECT owner_accountid FROM empires WHERE id = $1::uuid", eid)
        if emp_owner is None:
            raise HTTPException(status_code=404, detail="Empire not found")
        current_settings = await repo_get_empire_chain_settings(conn, eid)
        sectors = list(current_settings.get("sectors") or [])
        target_sec = next((s for s in sectors if str(s.get("id")) == str(sector_id)), None)
        if not target_sec:
            raise HTTPException(status_code=404, detail="Sector not found")
        members = list(target_sec.get("members") or [])
        mem = next((m for m in members if str(m.get("accountid")) == str(user_id)), None)
        if not mem:
            raise HTTPException(status_code=404, detail="Sector invite not found")
        if action == "accept":
            mem["status"] = "accepted"
        else:
            mem["status"] = "rejected"
            for coop in target_sec.get("coopAssignments") or []:
                if isinstance(coop, dict) and coop.get("mode") == "slot" and str(coop.get("targetAccountId") or "") == str(user_id):
                    coop["status"] = "rejected"
        target_sec["members"] = members
        updated = await repo_update_empire_chain_settings(conn, eid, {"sectors": sectors})
        notify_ids = {str(emp_owner)}
        if target_sec.get("ownerAccountId"):
            notify_ids.add(str(target_sec["ownerAccountId"]))
        for m in members:
            if m.get("accountid"):
                notify_ids.add(str(m["accountid"]))
        notify_ids.discard(str(user_id))
    await _notify_planner_refresh(notify_ids, "sector_invite_responded")
    return {"success": True, "chainSettings": updated}


class RespondSectorSlotRequest(BaseModel):
    action: str
    planId: Optional[str] = None
    planName: Optional[str] = None
    amount: Optional[float] = None


@planner_internal_router.post("/empires/{empire_id}/sectors/{sector_id}/slots/{slot_id}/respond")
async def respond_sector_slot(
    empire_id: str,
    sector_id: str,
    slot_id: str,
    payload: RespondSectorSlotRequest,
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    action = str(payload.action or "").strip().lower()
    if action not in ("accept", "reject"):
        raise HTTPException(status_code=400, detail="action must be 'accept' or 'reject'")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        emp_owner = await conn.fetchval("SELECT owner_accountid FROM empires WHERE id = $1::uuid", eid)
        if emp_owner is None:
            raise HTTPException(status_code=404, detail="Empire not found")
        current_settings = await repo_get_empire_chain_settings(conn, eid)
        sectors = list(current_settings.get("sectors") or [])
        target_sec = next((s for s in sectors if str(s.get("id")) == str(sector_id)), None)
        if not target_sec:
            raise HTTPException(status_code=404, detail="Sector not found")
        coops = list(target_sec.get("coopAssignments") or [])
        slot = next((c for c in coops if isinstance(c, dict) and str(c.get("id")) == str(slot_id)), None)
        if not slot:
            raise HTTPException(status_code=404, detail="Slot not found")
        if str(slot.get("targetAccountId") or "") != str(user_id):
            raise HTTPException(status_code=403, detail="Only the invited owner of this slot can accept or reject it")

        if action == "accept":
            if not payload.planId:
                raise HTTPException(status_code=400, detail="planId is required to accept a slot")
            pid = _validate_uuid(payload.planId, "planId")
            plan_row = await conn.fetchrow(
                "SELECT id, name, owner_accountid FROM base_plans WHERE id = $1::uuid",
                pid,
            )
            if not plan_row:
                raise HTTPException(status_code=404, detail="Live plan not found")
            if str(plan_row["owner_accountid"]) != str(user_id):
                raise HTTPException(status_code=403, detail="You can only link your own live plan")
            slot["mode"] = "live"
            slot["status"] = "accepted"
            slot["planId"] = pid
            slot["note"] = str(payload.planName or plan_row["name"] or slot.get("note") or "")[:120]
            if payload.amount is not None and float(payload.amount) > 0:
                slot["amount"] = int(round(float(payload.amount)))
        else:
            slot["status"] = "rejected"

        target_sec["coopAssignments"] = coops
        updated = await repo_update_empire_chain_settings(conn, eid, {"sectors": sectors})
        notify_ids = {str(emp_owner)}
        if target_sec.get("ownerAccountId"):
            notify_ids.add(str(target_sec["ownerAccountId"]))
        for m in target_sec.get("members") or []:
            if m.get("accountid"):
                notify_ids.add(str(m["accountid"]))
        notify_ids.discard(str(user_id))
    await _notify_planner_refresh(notify_ids, "sector_slot_responded")
    return {"success": True, "chainSettings": updated}


@planner_internal_router.get("/empires/{empire_id}/chain-external-flows")
async def get_empire_chain_external_flows(
    empire_id: str,
    request: Request,
    days: int = 30,
    include_members: bool = False,
    user_id: str = Depends(get_current_user_id),
):
    eid = _validate_uuid(empire_id, "empire_id")
    db = get_db(request)
    async with db.pool.acquire() as conn:
        role = await repo_get_user_empire_role(conn, eid, user_id)
        if not role:
            raise HTTPException(status_code=403, detail="Insufficient permissions on this empire")
        can_include_members = bool(include_members and role in ("owner", "editor"))
        try:
            data = await repo_get_empire_chain_external_flows(
                conn,
                empire_id=eid,
                requesting_accountid=user_id,
                days=days,
                include_members=can_include_members,
            )
        except Exception as e:
            logger.error(f"Failed to load chain external flows for empire {eid}: {e}", exc_info=True)
            raise HTTPException(status_code=500, detail="Failed to load empire external flows")
    return {"success": True, **data}


PRUNPLANNER_API_BASE = "https://api.prunplanner.org"


async def _resolve_prunplanner_key(request: Request, user_id: str) -> str:
    override_key = (request.headers.get("X-Prunplanner-Api-Key") or "").strip()
    if override_key:
        return override_key
    db = get_db(request)
    async with db.pool.acquire() as conn:
        await ensure_prunplanner_apikey_column(conn)
        row = await conn.fetchrow(
            "SELECT prunplannerapikey FROM users WHERE accountid = $1",
            user_id,
        )
    stored_key = (row["prunplannerapikey"] if row and row["prunplannerapikey"] else "").strip()
    if not stored_key:
        raise HTTPException(
            status_code=400,
            detail="No PRUNplanner API key configured. Save your API key in Settings or provide one in the dialog.",
        )
    return stored_key


def _raise_for_prunplanner_status(resp: httpx.Response, is_write: bool = False):
    if resp.is_success:
        return
    if resp.status_code in (401, 403):
        detail = (
            "PRUNplanner rejected the API key or it lacks 'read_write' scope required to create plans."
            if is_write
            else "PRUNplanner rejected the API key (401/403). Check your key."
        )
        raise HTTPException(status_code=resp.status_code, detail=detail)
    try:
        err_body = resp.json()
    except Exception:
        err_body = resp.text[:300]
    raise HTTPException(
        status_code=502 if resp.status_code >= 500 else resp.status_code,
        detail=f"PRUNplanner API error ({resp.status_code}): {err_body}",
    )


@planner_internal_router.get("/prunplanner/status")
async def prunplanner_key_status(
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    db = get_db(request)
    async with db.pool.acquire() as conn:
        await ensure_prunplanner_apikey_column(conn)
        row = await conn.fetchrow(
            "SELECT prunplannerapikey FROM users WHERE accountid = $1",
            user_id,
        )
    raw = (row["prunplannerapikey"] if row and row["prunplannerapikey"] else "").strip()
    return {
        "hasKey": bool(raw),
        "keyPreview": f"...{raw[-4:]}" if len(raw) >= 4 else None,
    }


@planner_internal_router.get("/prunplanner/empires")
async def prunplanner_list_empires(
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    api_key = await _resolve_prunplanner_key(request, user_id)
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            f"{PRUNPLANNER_API_BASE}/planning/empire/",
            headers={"Authorization": f"Api-Key {api_key}"},
        )
    _raise_for_prunplanner_status(resp, is_write=False)
    return {"empires": resp.json()}


@planner_internal_router.get("/prunplanner/plans")
async def prunplanner_list_plans(
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    api_key = await _resolve_prunplanner_key(request, user_id)
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.get(
            f"{PRUNPLANNER_API_BASE}/planning/plan/",
            headers={"Authorization": f"Api-Key {api_key}"},
        )
    _raise_for_prunplanner_status(resp, is_write=False)
    return {"plans": resp.json()}


@planner_internal_router.post("/prunplanner/plans")
async def prunplanner_create_plan(
    payload: Dict[str, Any],
    request: Request,
    user_id: str = Depends(get_current_user_id),
):
    api_key = await _resolve_prunplanner_key(request, user_id)
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(
            f"{PRUNPLANNER_API_BASE}/planning/plan/",
            headers={
                "Authorization": f"Api-Key {api_key}",
                "Content-Type": "application/json",
            },
            json=payload,
        )
    _raise_for_prunplanner_status(resp, is_write=True)
    return {"plan": resp.json()}
