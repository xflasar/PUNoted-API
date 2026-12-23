import json
import math
import re
from datetime import datetime
from typing import Any, Dict, List, Optional
import uuid


MAX_VERSIONS_PER_PLAN = 15
AUTOSAVE_COALESCE_MINUTES = 15


def _parse_json(val: Any) -> Any:
    for _ in range(2):
        if isinstance(val, str):
            try:
                val = json.loads(val)
            except json.JSONDecodeError:
                return {}
        else:
            break
    return val if val is not None else {}


def _serialize_record(row: Any, json_fields: tuple = ("plan_data", "resources", "members", "chain_settings")) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in dict(row).items():
        if isinstance(v, uuid.UUID):
            out[k] = str(v)
        elif isinstance(v, datetime):
            out[k] = v.isoformat()
        elif k in json_fields:
            out[k] = _parse_json(v)
        else:
            out[k] = v
    return out


async def repo_get_user_display_name(conn, accountid: str) -> str:
    row = await conn.fetchrow(
        """
        SELECT COALESCE(ud.displayname, u.displayname, u.username, 'Player') AS name
        FROM users u
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        WHERE u.accountid = $1::uuid
        """,
        accountid,
    )
    return row["name"] if row else "Player"


async def repo_get_user_empire_role(conn, empire_id: str, accountid: str) -> Optional[str]:
    row = await conn.fetchrow(
        """
        SELECT
            CASE
                WHEN e.owner_accountid = $2::uuid THEN 'owner'
                ELSE em.role
            END AS effective_role
        FROM empires e
        LEFT JOIN empire_members em
            ON em.empire_id = e.id AND em.accountid = $2::uuid
        WHERE e.id = $1::uuid
        """,
        empire_id,
        accountid,
    )
    return row["effective_role"] if row else None


async def repo_get_user_plan_role(conn, plan_id: str, accountid: str) -> Optional[str]:
    row = await conn.fetchrow(
        """
        SELECT
            CASE
                WHEN bp.owner_accountid = $2::uuid OR e.owner_accountid = $2::uuid THEN 'owner'
                WHEN bpm.role = 'editor' OR em.role = 'editor' THEN 'editor'
                WHEN EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(COALESCE(e.chain_settings->'sectors', '[]'::jsonb)) sec
                    WHERE (
                        sec->>'id' = (e.chain_settings->'planSectors'->>bp.id::text)
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(COALESCE(sec->'coopAssignments', '[]'::jsonb)) ca
                            WHERE ca->>'mode' = 'live' AND ca->>'planId' = bp.id::text
                        )
                    )
                      AND (
                          sec->>'ownerAccountId' = $2::text
                          OR EXISTS (
                              SELECT 1
                              FROM jsonb_array_elements(COALESCE(sec->'members', '[]'::jsonb)) sm
                              WHERE sm->>'accountid' = $2::text AND sm->>'role' = 'admin'
                          )
                      )
                ) OR EXISTS (
                    SELECT 1
                    FROM empires e2,
                         jsonb_array_elements(COALESCE(e2.chain_settings->'sectors', '[]'::jsonb)) sec2
                    WHERE EXISTS (
                        SELECT 1
                        FROM jsonb_array_elements(COALESCE(sec2->'coopAssignments', '[]'::jsonb)) ca2
                        WHERE ca2->>'mode' = 'live' AND ca2->>'planId' = bp.id::text
                    )
                      AND (
                          sec2->>'ownerAccountId' = $2::text
                          OR EXISTS (
                              SELECT 1
                              FROM jsonb_array_elements(COALESCE(sec2->'members', '[]'::jsonb)) sm2
                              WHERE sm2->>'accountid' = $2::text AND sm2->>'role' = 'admin'
                          )
                      )
                ) THEN 'editor'
                WHEN bpm.role = 'viewer' OR em.role = 'viewer' THEN 'viewer'
                WHEN EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(COALESCE(e.chain_settings->'sectors', '[]'::jsonb)) sec
                    WHERE (
                        sec->>'id' = (e.chain_settings->'planSectors'->>bp.id::text)
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(COALESCE(sec->'coopAssignments', '[]'::jsonb)) ca
                            WHERE ca->>'mode' = 'live' AND ca->>'planId' = bp.id::text
                        )
                    )
                      AND EXISTS (
                          SELECT 1
                          FROM jsonb_array_elements(COALESCE(sec->'members', '[]'::jsonb)) sm
                          WHERE sm->>'accountid' = $2::text
                            AND sm->>'role' = 'viewer'
                            AND COALESCE(sm->>'status', 'accepted') = 'accepted'
                      )
                ) OR EXISTS (
                    SELECT 1
                    FROM empires e2,
                         jsonb_array_elements(COALESCE(e2.chain_settings->'sectors', '[]'::jsonb)) sec2
                    WHERE EXISTS (
                        SELECT 1
                        FROM jsonb_array_elements(COALESCE(sec2->'coopAssignments', '[]'::jsonb)) ca2
                        WHERE ca2->>'mode' = 'live' AND ca2->>'planId' = bp.id::text
                    )
                      AND EXISTS (
                          SELECT 1
                          FROM jsonb_array_elements(COALESCE(sec2->'members', '[]'::jsonb)) sm2
                          WHERE sm2->>'accountid' = $2::text
                            AND sm2->>'role' = 'viewer'
                            AND COALESCE(sm2->>'status', 'accepted') = 'accepted'
                      )
                ) THEN 'viewer'
                ELSE NULL
            END AS effective_role
        FROM base_plans bp
        JOIN empires e ON e.id = bp.empire_id
        LEFT JOIN base_plan_members bpm
            ON bpm.plan_id = bp.id AND bpm.accountid = $2::uuid
        LEFT JOIN empire_members em
            ON em.empire_id = e.id AND em.accountid = $2::uuid
        WHERE bp.id = $1::uuid
        """,
        plan_id,
        accountid,
    )
    return row["effective_role"] if row else None


async def _fetch_empire_members_map(conn, empire_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
    if not empire_ids:
        return {}
    rows = await conn.fetch(
        """
        SELECT
            em.empire_id,
            em.accountid,
            em.role,
            COALESCE(ud.displayname, u.displayname, u.username) AS displayname,
            u.username,
            cd.companycode
        FROM empire_members em
        JOIN users u ON u.accountid = em.accountid
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        LEFT JOIN company_data cd ON cd.userdataid = u.userdataid
        WHERE em.empire_id = ANY($1::uuid[])
        ORDER BY em.created_at ASC
        """,
        empire_ids,
    )
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        item = _serialize_record(r, json_fields=())
        eid = item.pop("empire_id")
        grouped.setdefault(eid, []).append(item)
    return grouped


async def _fetch_plan_members_map(conn, plan_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
    if not plan_ids:
        return {}
    rows = await conn.fetch(
        """
        SELECT
            bpm.plan_id,
            bpm.accountid,
            bpm.role,
            COALESCE(ud.displayname, u.displayname, u.username) AS displayname,
            u.username,
            cd.companycode
        FROM base_plan_members bpm
        JOIN users u ON u.accountid = bpm.accountid
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        LEFT JOIN company_data cd ON cd.userdataid = u.userdataid
        WHERE bpm.plan_id = ANY($1::uuid[])
        ORDER BY bpm.created_at ASC
        """,
        plan_ids,
    )
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        item = _serialize_record(r, json_fields=())
        pid = item.pop("plan_id")
        grouped.setdefault(pid, []).append(item)
    return grouped


async def ensure_empire_chain_settings_column(conn) -> None:
    await conn.execute(
        "ALTER TABLE empires ADD COLUMN IF NOT EXISTS chain_settings JSONB NOT NULL DEFAULT '{}'::jsonb"
    )


def _normalize_chain_settings(raw: Any) -> Dict[str, Any]:
    parsed = _parse_json(raw) if not isinstance(raw, dict) else raw
    if not isinstance(parsed, dict):
        parsed = {}
    raw_inputs = parsed.get("inputSourcingRules") or {}
    clean_inputs: Dict[str, str] = {}
    if isinstance(raw_inputs, dict):
        for k, v in raw_inputs.items():
            tkr = str(k).strip().upper()
            if tkr and v == "cx_buy":
                clean_inputs[tkr] = "cx_buy"

    raw_alloc = parsed.get("allocationRules") or {}
    clean_alloc: Dict[str, Dict[str, Any]] = {}
    if isinstance(raw_alloc, dict):
        for k, v in raw_alloc.items():
            tkr = str(k).strip().upper()
            if not tkr or not isinstance(v, dict) or v.get("mode") != "fixed":
                continue
            cx_pct = max(0, min(100, int(round(float(v.get("cxPct") or 0)))))
            ctr_pct = max(0, min(100 - cx_pct, int(round(float(v.get("contractPct") or 0)))))
            clean_alloc[tkr] = {"mode": "fixed", "cxPct": cx_pct, "contractPct": ctr_pct}

    raw_prio = parsed.get("planPriorities") or {}
    clean_prio: Dict[str, int] = {}
    if isinstance(raw_prio, dict):
        for k, v in raw_prio.items():
            pid = str(k).strip()
            if not pid:
                continue
            try:
                p_val = max(1, min(999, int(round(float(v)))))
                clean_prio[pid] = p_val
            except (TypeError, ValueError):
                continue

    raw_sectors = parsed.get("sectors") or []
    clean_sectors: List[Dict[str, Any]] = []
    valid_sector_ids = set()
    if isinstance(raw_sectors, list):
        for s in raw_sectors[:50]:
            if not isinstance(s, dict):
                continue
            sid = str(s.get("id") or "").strip()[:64]
            name = str(s.get("name") or "").strip()[:48]
            color_raw = str(s.get("color") or "#8b7cf6").strip()[:16]
            color = color_raw if re.match(r"^#[0-9a-fA-F]{3,8}$", color_raw) else "#8b7cf6"
            if not sid or not name or sid in valid_sector_ids:
                continue
            valid_sector_ids.add(sid)
            sec_out: Dict[str, Any] = {"id": sid, "name": name, "color": color}
            owner_id = str(s.get("ownerAccountId") or "").strip()[:64]
            if owner_id:
                sec_out["ownerAccountId"] = owner_id
            owner_name = str(s.get("ownerName") or "").strip()[:80]
            if owner_name:
                sec_out["ownerName"] = owner_name
            raw_members = s.get("members") or []
            clean_members: List[Dict[str, Any]] = []
            seen_member_ids = set()
            if isinstance(raw_members, list):
                for m in raw_members[:100]:
                    if not isinstance(m, dict):
                        continue
                    mid = str(m.get("accountid") or "").strip()[:64]
                    if not mid or mid in seen_member_ids:
                        continue
                    seen_member_ids.add(mid)
                    m_role = "admin" if m.get("role") == "admin" else "viewer"
                    m_out: Dict[str, Any] = {"accountid": mid, "role": m_role}
                    if m.get("status") in ("pending", "accepted", "rejected"):
                        m_out["status"] = m["status"]
                    for fk in ("displayname", "username", "companycode"):
                        fv = m.get(fk)
                        if fv is not None and str(fv).strip():
                            m_out[fk] = str(fv).strip()[:80]
                    clean_members.append(m_out)
            if clean_members:
                sec_out["members"] = clean_members
            raw_enabled = s.get("viewerEnabledPlanIds") or []
            if isinstance(raw_enabled, list):
                clean_enabled = list(dict.fromkeys(str(x).strip()[:64] for x in raw_enabled if str(x).strip()))
                if clean_enabled:
                    sec_out["viewerEnabledPlanIds"] = clean_enabled
            if s.get("isolated") is True:
                sec_out["isolated"] = True
            if s.get("excessPolicy") in ("sector", "producer"):
                sec_out["excessPolicy"] = s["excessPolicy"]
            raw_prices = s.get("contractPrices") or {}
            if isinstance(raw_prices, dict):
                clean_prices: Dict[str, Dict[str, Any]] = {}
                for pk, pv in raw_prices.items():
                    tkr = str(pk or "").strip().upper()[:16]
                    if not tkr or not isinstance(pv, dict):
                        continue
                    try:
                        price_val = max(0.0, float(pv.get("price") or 0))
                    except (TypeError, ValueError):
                        continue
                    curr = str(pv.get("currency") or "ICA").strip().upper()[:8] or "ICA"
                    clean_prices[tkr] = {"price": price_val, "currency": curr}
                if clean_prices:
                    sec_out["contractPrices"] = clean_prices
            raw_pcontracts = s.get("plannedContracts") or []
            if isinstance(raw_pcontracts, list):
                clean_pc: List[Dict[str, Any]] = []
                seen_pc = set()
                for pc in raw_pcontracts[:100]:
                    if not isinstance(pc, dict):
                        continue
                    pcid = str(pc.get("id") or "").strip()[:64]
                    tkr = str(pc.get("ticker") or "").strip().upper()[:16]
                    partner = str(pc.get("partner") or "").strip()[:64]
                    direction = "out" if pc.get("direction") == "out" else "in"
                    try:
                        qty = max(0.0, float(pc.get("qtyPerDay") or 0))
                    except (TypeError, ValueError):
                        qty = 0.0
                    if not pcid or pcid in seen_pc or not tkr or not partner:
                        continue
                    seen_pc.add(pcid)
                    pc_out: Dict[str, Any] = {
                        "id": pcid,
                        "direction": direction,
                        "partner": partner,
                        "ticker": tkr,
                        "qtyPerDay": qty,
                    }
                    if pc.get("unitPrice") is not None:
                        try:
                            up = float(pc.get("unitPrice"))
                            if up >= 0:
                                pc_out["unitPrice"] = up
                        except (TypeError, ValueError):
                            pass
                    clean_pc.append(pc_out)
                if clean_pc:
                    sec_out["plannedContracts"] = clean_pc
            raw_guides = s.get("guides")
            if isinstance(raw_guides, list):
                sec_out["guides"] = raw_guides[:20]
            raw_sourcing = s.get("sourcing")
            if isinstance(raw_sourcing, dict):
                sec_out["sourcing"] = raw_sourcing
            raw_recipe_ov = s.get("recipeOverrides")
            if isinstance(raw_recipe_ov, dict):
                sec_out["recipeOverrides"] = raw_recipe_ov
            raw_coop = s.get("coopAssignments")
            if isinstance(raw_coop, list):
                sec_out["coopAssignments"] = raw_coop[:200]
            raw_pos = s.get("nodePositions")
            if isinstance(raw_pos, dict):
                clean_pos: Dict[str, Dict[str, float]] = {}
                for pk, pv in raw_pos.items():
                    if not isinstance(pv, dict):
                        continue
                    try:
                        px = float(pv.get("x"))
                        py = float(pv.get("y"))
                        if px == px and py == py:
                            clean_pos[str(pk)[:128]] = {"x": round(px, 1), "y": round(py, 1)}
                    except (TypeError, ValueError):
                        continue
                if clean_pos:
                    sec_out["nodePositions"] = clean_pos
            share_tok = str(s.get("publicShareToken") or "").strip()[:64]
            if share_tok:
                sec_out["publicShareToken"] = share_tok
            if s.get("publicShareAnonymize"):
                sec_out["publicShareAnonymize"] = True
            if s.get("publicShareHideLive"):
                sec_out["publicShareHideLive"] = True
            clean_sectors.append(sec_out)

    raw_plan_sectors = parsed.get("planSectors") or {}
    clean_plan_sectors: Dict[str, str] = {}
    if isinstance(raw_plan_sectors, dict):
        for k, v in raw_plan_sectors.items():
            pid = str(k).strip()
            sid = str(v).strip()
            if pid and sid in valid_sector_ids:
                clean_plan_sectors[pid] = sid

    raw_transfers = parsed.get("sectorTransfers") or []
    clean_transfers: List[Dict[str, Any]] = []
    seen_transfer_ids = set()
    if isinstance(raw_transfers, list):
        for t in raw_transfers[:200]:
            if not isinstance(t, dict):
                continue
            tid = str(t.get("id") or "").strip()[:64]
            from_sid = str(t.get("fromSectorId") or "").strip()
            to_sid = str(t.get("toSectorId") or "").strip()
            tkr = str(t.get("ticker") or "").strip().upper()[:16]
            mode = "remaining" if t.get("mode") == "remaining" else "pct"
            try:
                pct = max(0, min(100, int(round(float(t.get("pct") or 0)))))
            except (TypeError, ValueError):
                pct = 0
            if (
                not tid
                or tid in seen_transfer_ids
                or not tkr
                or from_sid not in valid_sector_ids
                or to_sid not in valid_sector_ids
                or from_sid == to_sid
            ):
                continue
            seen_transfer_ids.add(tid)
            clean_transfers.append(
                {
                    "id": tid,
                    "fromSectorId": from_sid,
                    "toSectorId": to_sid,
                    "ticker": tkr,
                    "mode": mode,
                    "pct": pct,
                }
            )

    # Material pricing rules: ticker -> { mode, cxPct, corpPct, contractPct, fixedPrice }
    raw_mat_pricing = parsed.get("materialPricingRules") or {}
    clean_mat_pricing: Dict[str, Dict[str, Any]] = {}
    if isinstance(raw_mat_pricing, dict):
        for raw_tkr, rule in raw_mat_pricing.items():
            tkr = str(raw_tkr or "").strip().upper()
            if not tkr or not isinstance(rule, dict):
                continue
            mode = str(rule.get("mode") or "default").strip().lower()
            if mode not in ("default", "weighted", "fixed"):
                continue
            if mode == "default":
                continue
            if mode == "fixed":
                try:
                    fp = float(rule.get("fixedPrice", 0))
                except (TypeError, ValueError):
                    continue
                if fp < 0 or not math.isfinite(fp):
                    continue
                clean_mat_pricing[tkr] = {"mode": "fixed", "fixedPrice": round(fp, 4)}
            else:
                try:
                    cx_p = float(rule.get("cxPct") or 0)
                    corp_p = float(rule.get("corpPct") or 0)
                    ctr_p = float(rule.get("contractPct") or 0)
                    fp = (
                        float(rule.get("fixedPrice"))
                        if rule.get("fixedPrice") is not None
                        else 0.0
                    )
                except (TypeError, ValueError):
                    continue
                if (
                    cx_p < 0
                    or corp_p < 0
                    or ctr_p < 0
                    or fp < 0
                    or not math.isfinite(cx_p + corp_p + ctr_p + fp)
                ):
                    continue
                total_pct = cx_p + corp_p + ctr_p
                if abs(total_pct - 100.0) > 0.5:
                    continue
                entry: Dict[str, Any] = {
                    "mode": "weighted",
                    "cxPct": round(cx_p, 2),
                    "corpPct": round(corp_p, 2),
                    "contractPct": round(ctr_p, 2),
                }
                if fp > 0:
                    entry["fixedPrice"] = round(fp, 4)
                clean_mat_pricing[tkr] = entry

    # Named pricing presets (empire-scoped JSONB, shared across empire members)
    raw_presets = parsed.get("pricingPresets") or []
    clean_presets: List[Dict[str, Any]] = []
    seen_preset_ids = set()
    if isinstance(raw_presets, list):
        for p in raw_presets:
            if not isinstance(p, dict):
                continue
            pid = str(p.get("id") or "").strip()[:64]
            name = str(p.get("name") or "").strip()[:80]
            if not pid or pid in seen_preset_ids or not name:
                continue
            seen_preset_ids.add(pid)
            def_tier = "corp" if str(p.get("defaultTier") or "").lower() == "corp" else "market"
            p_rules = p.get("rules") if isinstance(p.get("rules"), dict) else {}
            norm_p = _normalize_chain_settings({"materialPricingRules": p_rules})
            clean_presets.append({
                "id": pid,
                "name": name,
                "defaultTier": def_tier,
                "rules": norm_p.get("materialPricingRules") or {},
                "updatedAt": str(p.get("updatedAt") or ""),
            })
    active_preset_id = str(parsed.get("activePricingPresetId") or "").strip()[:64] or None
    if active_preset_id and active_preset_id not in seen_preset_ids:
        active_preset_id = None

    return {
        "inputSourcingRules": clean_inputs,
        "allocationRules": clean_alloc,
        "materialPricingRules": clean_mat_pricing,
        "pricingPresets": clean_presets,
        "activePricingPresetId": active_preset_id,
        "planPriorities": clean_prio,
        "sectors": clean_sectors,
        "planSectors": clean_plan_sectors,
        "sectorTransfers": clean_transfers,
    }


def validate_material_pricing_rules(raw_rules: Any) -> Optional[str]:
    """Return an error message if materialPricingRules contains invalid entries, else None."""
    if raw_rules is None:
        return None
    if not isinstance(raw_rules, dict):
        return "materialPricingRules must be an object mapping tickers to pricing rules."
    for raw_tkr, rule in raw_rules.items():
        tkr = str(raw_tkr or "").strip().upper()
        if not tkr:
            return "materialPricingRules contains an empty ticker."
        if not isinstance(rule, dict):
            return f"Pricing rule for '{tkr}' must be an object."
        mode = str(rule.get("mode") or "default").strip().lower()
        if mode not in ("default", "weighted", "fixed"):
            return f"Invalid pricing mode '{mode}' for '{tkr}'."
        if mode == "fixed":
            try:
                fp = float(rule.get("fixedPrice", -1))
            except (TypeError, ValueError):
                return f"Invalid fixedPrice for '{tkr}'."
            if not math.isfinite(fp) or fp < 0:
                return f"fixedPrice for '{tkr}' must be a non-negative number."
        elif mode == "weighted":
            try:
                cx_p = float(rule.get("cxPct") or 0)
                corp_p = float(rule.get("corpPct") or 0)
                ctr_p = float(rule.get("contractPct") or 0)
                fp = (
                    float(rule.get("fixedPrice"))
                    if rule.get("fixedPrice") is not None
                    else 0.0
                )
            except (TypeError, ValueError):
                return f"Invalid channel weights or fixedPrice for '{tkr}'."
            if (
                not math.isfinite(cx_p)
                or not math.isfinite(corp_p)
                or not math.isfinite(ctr_p)
                or not math.isfinite(fp)
            ):
                return f"Channel weights and fixedPrice for '{tkr}' must be finite numbers."
            if cx_p < 0 or corp_p < 0 or ctr_p < 0:
                return f"Channel weights for '{tkr}' cannot be negative."
            if fp < 0:
                return f"Contract fixedPrice for '{tkr}' cannot be negative."
            total = cx_p + corp_p + ctr_p
            if abs(total - 100.0) > 0.5:
                return f"Channel weights for '{tkr}' must sum to 100% (got {total:.2f}%)."
    return None


def get_sector_role_for_user(
    sector: Dict[str, Any],
    accountid: str,
    empire_owner_id: str,
) -> Optional[str]:
    uid = str(accountid)
    sec_owner = str(sector.get("ownerAccountId") or "").strip()
    if sec_owner:
        if sec_owner == uid:
            return "owner"
    elif str(empire_owner_id) == uid:
        return "owner"
    for m in sector.get("members") or []:
        if str(m.get("accountid") or "") == uid:
            return "admin" if m.get("role") == "admin" else "viewer"
    return None


async def repo_get_empire_chain_settings(conn, empire_id: str) -> Dict[str, Any]:
    await ensure_empire_chain_settings_column(conn)
    raw = await conn.fetchval(
        "SELECT chain_settings FROM empires WHERE id = $1::uuid",
        empire_id,
    )
    return _normalize_chain_settings(raw)


async def repo_update_empire_chain_settings(
    conn,
    empire_id: str,
    patch: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    await ensure_empire_chain_settings_column(conn)
    current = await conn.fetchval(
        "SELECT chain_settings FROM empires WHERE id = $1::uuid",
        empire_id,
    )
    if current is None:
        exists = await conn.fetchval("SELECT 1 FROM empires WHERE id = $1::uuid", empire_id)
        if not exists:
            return None
    merged = _normalize_chain_settings(current)
    for field in (
        "inputSourcingRules",
        "allocationRules",
        "materialPricingRules",
        "pricingPresets",
        "activePricingPresetId",
        "planPriorities",
        "sectors",
        "planSectors",
        "sectorTransfers",
    ):
        if field in patch and patch[field] is not None:
            merged[field] = patch[field]
    clean = _normalize_chain_settings(merged)
    await conn.execute(
        """
        UPDATE empires
        SET chain_settings = $2::jsonb,
            updated_at = now()
        WHERE id = $1::uuid
        """,
        empire_id,
        clean,
    )
    return clean


async def repo_get_planner_bootstrap(conn, accountid: str) -> Dict[str, Any]:
    await ensure_empire_chain_settings_column(conn)
    hq_row = await conn.fetchrow(
        """
        SELECT
            COALESCE(h.addressplanetid, cd.startinglocationplanetid) AS planet_id,
            COALESCE(h.addresssystemid, cd.startinglocationsystemid) AS system_id,
            p.naturalid AS planet_natural_id,
            p.name AS planet_name,
            c.name AS faction,
            h.usedbasepermits AS used_permits,
            CASE
                WHEN h.headquartersid IS NOT NULL THEN GREATEST(1, COALESCE(h.basepermits, 0) + COALESCE(h.additionalbasepermits, 0))
                ELSE NULL
            END AS total_permits
        FROM users u
        LEFT JOIN company_data cd ON cd.userdataid = u.userdataid
        LEFT JOIN headquarters h ON h.headquartersid::text = cd.headquartersid::text
        LEFT JOIN countries c ON c.id::text = cd.countryid::text
        LEFT JOIN planets p ON p.planetid = COALESCE(h.addressplanetid, cd.startinglocationplanetid)
        WHERE u.accountid = $1::uuid
        LIMIT 1
        """,
        accountid,
    )

    empire_rows = await conn.fetch(
        """
        SELECT DISTINCT ON (e.id)
            e.*,
            COALESCE(ud.displayname, u.displayname, u.username, 'Owner') AS owner_name,
            CASE
                WHEN e.owner_accountid = $1::uuid THEN 'owner'
                ELSE em.role
            END AS role
        FROM empires e
        JOIN users u ON u.accountid = e.owner_accountid
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        LEFT JOIN empire_members em
            ON em.empire_id = e.id AND em.accountid = $1::uuid
        WHERE e.owner_accountid = $1::uuid
           OR em.accountid IS NOT NULL
        ORDER BY e.id, e.created_at ASC
        """,
        accountid,
    )

    empires = [_serialize_record(r, json_fields=("chain_settings",)) for r in empire_rows]
    empires.sort(key=lambda x: x.get("created_at") or "")
    empire_ids = [e["id"] for e in empires]
    empire_id_set = set(empire_ids)
    empire_members_map = await _fetch_empire_members_map(conn, empire_ids)
    empire_by_id: Dict[str, Dict[str, Any]] = {}
    for e in empires:
        e["members"] = empire_members_map.get(e["id"], [])
        e["chain_settings"] = _normalize_chain_settings(e.get("chain_settings"))
        empire_by_id[e["id"]] = e

    # Separately fetch sectors shared with this user OR containing a plan directly shared with this user.
    # This never exposes the owner's empire, other sectors, or other unshared plans!
    shared_sector_emp_rows = await conn.fetch(
        """
        SELECT e.id, e.owner_accountid, e.chain_settings
        FROM empires e
        WHERE e.owner_accountid <> $1::uuid
          AND NOT EXISTS (
              SELECT 1 FROM empire_members em
              WHERE em.empire_id = e.id AND em.accountid = $1::uuid
          )
          AND (
              EXISTS (
                  SELECT 1
                  FROM jsonb_array_elements(COALESCE(e.chain_settings->'sectors', '[]'::jsonb)) sec
                  WHERE sec->>'ownerAccountId' = $1::text
                     OR EXISTS (
                         SELECT 1
                         FROM jsonb_array_elements(COALESCE(sec->'members', '[]'::jsonb)) sm
                         WHERE sm->>'accountid' = $1::text
                     )
                     OR EXISTS (
                         SELECT 1
                         FROM jsonb_array_elements(COALESCE(sec->'coopAssignments', '[]'::jsonb)) ca
                         WHERE ca->>'targetAccountId' = $1::text
                           AND COALESCE(ca->>'status', 'pending') = 'pending'
                     )
              )
              OR EXISTS (
                  SELECT 1
                  FROM base_plans bp
                  JOIN base_plan_members bpm ON bpm.plan_id = bp.id AND bpm.accountid = $1::uuid
                  WHERE bp.empire_id = e.id
              )
          )
        """,
        accountid,
    )
    shared_sector_meta: Dict[str, Dict[str, Any]] = {}  # "{eid}:{sid}" -> meta
    shared_emp_sourcing_map: Dict[str, Dict[str, str]] = {}
    shared_emp_plan_sector_map: Dict[str, Dict[str, str]] = {}
    shared_emp_all_sectors_map: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for sr in shared_sector_emp_rows:
        seid = str(sr["id"])
        se_owner = str(sr["owner_accountid"])
        cs = _normalize_chain_settings(sr["chain_settings"])
        sourcing_rules = cs.get("inputSourcingRules") or {}
        shared_emp_sourcing_map[seid] = sourcing_rules
        ps_map = cs.get("planSectors") or {}
        shared_emp_plan_sector_map[seid] = ps_map
        shared_emp_all_sectors_map[seid] = {s["id"]: s for s in (cs.get("sectors") or [])}
        for sec in cs.get("sectors") or []:
            srole = get_sector_role_for_user(sec, accountid, se_owner)
            if srole is None:
                has_slot = any(
                    isinstance(c, dict)
                    and str(c.get("targetAccountId") or "") == str(accountid)
                    and str(c.get("status") or "pending") == "pending"
                    for c in (sec.get("coopAssignments") or [])
                )
                if has_slot:
                    srole = "viewer"
                else:
                    continue
            sid = sec["id"]
            shared_sector_meta[f"{seid}:{sid}"] = {
                "empire_id": seid,
                "sector": sec,
                "role": srole,
                "planSectors": ps_map,
                "empire_owner_id": se_owner,
                "inputSourcingRules": sourcing_rules,
                "planIds": [],
            }

    # Collect sector map for empires in user's dropdown
    sector_by_empire_and_id: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for e in empires:
        eid = e["id"]
        smap: Dict[str, Dict[str, Any]] = {}
        for sec in e["chain_settings"].get("sectors") or []:
            smap[sec["id"]] = sec
        sector_by_empire_and_id[eid] = smap

    # Collect every plan ID belonging to a shared sector where the user is owner/admin
    # so they are guaranteed to receive all plans in that sector.
    admin_sector_plan_ids: List[str] = []
    # Include live plans linked via coopAssignments in the user's OWN empires' sectors
    # (so cross-empire live plans linked by a collaborator/admin show up for the owner too!)
    for emp_obj in empires:
        for sec_obj in ((emp_obj.get("chain_settings") or {}).get("sectors") or []):
            for coop in (sec_obj.get("coopAssignments") or []):
                if isinstance(coop, dict) and coop.get("mode") == "live" and coop.get("planId"):
                    cpid = str(coop["planId"]).strip()
                    if cpid and cpid not in admin_sector_plan_ids:
                        admin_sector_plan_ids.append(cpid)
    for meta in shared_sector_meta.values():
        is_accepted_viewer = meta["role"] == "viewer" and any(
            str(m.get("accountid") or "") == str(accountid)
            and (m.get("status") or "accepted") == "accepted"
            for m in (meta["sector"].get("members") or [])
        )
        if meta["role"] in ("owner", "admin") or is_accepted_viewer:
            sid = meta["sector"]["id"]
            for pid, ps_sid in (meta["planSectors"] or {}).items():
                if ps_sid == sid and pid not in admin_sector_plan_ids:
                    admin_sector_plan_ids.append(str(pid))
            for coop in (meta["sector"].get("coopAssignments") or []):
                if isinstance(coop, dict) and coop.get("mode") == "live" and coop.get("planId"):
                    cpid = str(coop["planId"]).strip()
                    if cpid and cpid not in admin_sector_plan_ids:
                        admin_sector_plan_ids.append(cpid)

    plan_rows = await conn.fetch(
        """
        SELECT DISTINCT ON (bp.id)
            bp.*,
            e.name AS empire_name,
            e.primary_station AS empire_primary_station,
            e.cx_settings AS empire_cx_settings,
            COALESCE(ud.displayname, u.displayname, u.username, 'Owner') AS owner_name,
            CASE
                WHEN bp.owner_accountid = $1::uuid OR e.owner_accountid = $1::uuid THEN 'owner'
                WHEN bpm.role = 'editor' OR em.role = 'editor' THEN 'editor'
                ELSE 'viewer'
            END AS role,
            (bpm.accountid IS NOT NULL) AS is_direct_plan_member,
            (em.accountid IS NOT NULL) AS is_empire_member
        FROM base_plans bp
        JOIN empires e ON e.id = bp.empire_id
        JOIN users u ON u.accountid = bp.owner_accountid
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        LEFT JOIN base_plan_members bpm
            ON bpm.plan_id = bp.id AND bpm.accountid = $1::uuid
        LEFT JOIN empire_members em
            ON em.empire_id = e.id AND em.accountid = $1::uuid
        WHERE bp.owner_accountid = $1::uuid
           OR e.owner_accountid = $1::uuid
           OR bpm.accountid IS NOT NULL
           OR em.accountid IS NOT NULL
           OR bp.id::text = ANY($2::text[])
           OR EXISTS (
               SELECT 1
               FROM jsonb_array_elements(COALESCE(e.chain_settings->'sectors', '[]'::jsonb)) sec
               WHERE sec->>'id' = (e.chain_settings->'planSectors'->>bp.id::text)
                 AND (
                     sec->>'ownerAccountId' = $1::text
                     OR EXISTS (
                         SELECT 1
                         FROM jsonb_array_elements(COALESCE(sec->'members', '[]'::jsonb)) sm
                         WHERE sm->>'accountid' = $1::text
                           AND (
                               sm->>'role' = 'admin'
                               OR (
                                   sm->>'role' = 'viewer'
                                   AND COALESCE(sm->>'status', 'accepted') = 'accepted'
                               )
                           )
                     )
                 )
           )
        ORDER BY bp.id, bp.updated_at DESC
        """,
        accountid,
        admin_sector_plan_ids,
    )

    raw_plans = [_serialize_record(r) for r in plan_rows]
    # Enforce per-sector visibility:
    # - Sector owner/admin sees EVERY plan in that sector (gets editor role if not already owner)
    # - Accepted sector viewer sees EVERY plan in that sector as read-only (viewer role) so graphs & links match 1:1
    plans: List[Dict[str, Any]] = []
    accessible_plan_ids_by_sector: Dict[str, set] = {}
    for p in raw_plans:
        is_direct = bool(p.pop("is_direct_plan_member", False))
        is_emp_member = bool(p.pop("is_empire_member", False))
        eid = str(p.get("empire_id") or "")
        pid = str(p.get("id") or "")
        emp = empire_by_id.get(eid)
        is_plan_owner = str(p.get("owner_accountid") or "") == str(accountid)

        if emp is not None:
            e_owner = str(emp.get("owner_accountid") or "")
            plan_sec_id = (emp.get("chain_settings", {}).get("planSectors") or {}).get(pid)
            sec = sector_by_empire_and_id.get(eid, {}).get(plan_sec_id) if plan_sec_id else None
            is_owner_here = is_plan_owner or e_owner == str(accountid)
            if sec and not is_owner_here:
                srole = get_sector_role_for_user(sec, accountid, e_owner)
                if srole in ("owner", "admin"):
                    if p["role"] != "owner":
                        p["role"] = "editor"
                elif srole == "viewer":
                    if p["role"] not in ("owner", "editor"):
                        p["role"] = "viewer"
                elif not is_direct and not is_emp_member:
                    continue
            plans.append(p)
            if plan_sec_id:
                accessible_plan_ids_by_sector.setdefault(f"{eid}:{plan_sec_id}", set()).add(pid)
        else:
            # Plan belongs to an empire the user is NOT a member of (only shared via direct plan share or sector!)
            matched_key = None
            for key, meta in shared_sector_meta.items():
                is_in_plan_sectors = (
                    meta["empire_id"] == eid
                    and meta["planSectors"].get(pid) == meta["sector"]["id"]
                )
                is_linked_coop = any(
                    isinstance(c, dict) and c.get("mode") == "live" and str(c.get("planId") or "").strip() == pid
                    for c in (meta["sector"].get("coopAssignments") or [])
                )
                if is_in_plan_sectors or is_linked_coop:
                    matched_key = key
                    break
            if matched_key is None:
                # Also check if this cross-empire plan is linked via coopAssignments into one of the user's OWN empires' sectors
                own_linked_role = None
                for own_eid, sec_map in sector_by_empire_and_id.items():
                    own_owner = str(empire_by_id.get(own_eid, {}).get("owner_accountid") or "")
                    for own_sec in sec_map.values():
                        if any(
                            isinstance(c, dict) and c.get("mode") == "live" and str(c.get("planId") or "").strip() == pid
                            for c in (own_sec.get("coopAssignments") or [])
                        ):
                            sr = get_sector_role_for_user(own_sec, accountid, own_owner)
                            if sr in ("owner", "admin"):
                                own_linked_role = "editor"
                                break
                            elif sr == "viewer" and own_linked_role is None:
                                own_linked_role = "viewer"
                    if own_linked_role == "editor":
                        break
                if own_linked_role is not None:
                    if own_linked_role == "editor" and p["role"] != "owner":
                        p["role"] = "editor"
                    plans.append(p)
                    continue
            if matched_key is not None:
                meta = shared_sector_meta[matched_key]
                if meta["role"] in ("owner", "admin"):
                    if p["role"] != "owner":
                        p["role"] = "editor"
                elif meta["role"] == "viewer":
                    if p["role"] not in ("owner", "editor"):
                        p["role"] = "viewer"
                meta["planIds"].append(pid)
                plans.append(p)
            elif is_plan_owner or is_direct:
                # If this directly shared plan lives inside a sector, show that sector
                # (with ONLY this plan — never any other unshared plans in that sector!)
                plan_sid = (shared_emp_plan_sector_map.get(eid) or {}).get(pid)
                sec_obj = (shared_emp_all_sectors_map.get(eid) or {}).get(plan_sid) if plan_sid else None
                if plan_sid and sec_obj:
                    meta_key = f"{eid}:{plan_sid}"
                    if meta_key not in shared_sector_meta:
                        shared_sector_meta[meta_key] = {
                            "empire_id": eid,
                            "sector": sec_obj,
                            "role": "viewer",
                            "planSectors": shared_emp_plan_sector_map.get(eid) or {},
                            "empire_owner_id": str(sec_obj.get("ownerAccountId") or ""),
                            "inputSourcingRules": shared_emp_sourcing_map.get(eid) or {},
                            "planIds": [],
                        }
                    if pid not in shared_sector_meta[meta_key]["planIds"]:
                        shared_sector_meta[meta_key]["planIds"].append(pid)
                else:
                    # Truly standalone plan not in any sector
                    p["empire_name"] = "Shared"
                plans.append(p)

    # Filter visible sectors inside empires the user belongs to (non-owners only)
    for e in empires:
        eid = e["id"]
        e_owner = str(e.get("owner_accountid") or "")
        if e_owner == str(accountid):
            continue
        all_secs = e["chain_settings"].get("sectors") or []
        visible_secs = [
            sec for sec in all_secs
            if get_sector_role_for_user(sec, accountid, e_owner) is not None
            or len(accessible_plan_ids_by_sector.get(f"{eid}:{sec['id']}", ())) > 0
        ]
        visible_ids = {s["id"] for s in visible_secs}
        e["chain_settings"]["sectors"] = visible_secs
        e["chain_settings"]["planSectors"] = {
            k: v for k, v in (e["chain_settings"].get("planSectors") or {}).items()
            if v in visible_ids
        }

    # Build read-only summary stubs for teammate plans inside shared sectors that the viewer cannot open
    # (real name + builder name + multiplier ONLY — zero CapEx, profit, recipes, pricing, or storage!)
    if shared_sector_meta:
        shared_emp_ids = list({m["empire_id"] for m in shared_sector_meta.values()})
        coop_linked_by_pid: Dict[str, List[str]] = {}
        for mkey, meta in shared_sector_meta.items():
            for c in meta["sector"].get("coopAssignments") or []:
                if isinstance(c, dict) and c.get("mode") == "live" and c.get("planId"):
                    cpid = str(c["planId"]).strip()
                    if cpid:
                        coop_linked_by_pid.setdefault(cpid, []).append(mkey)
        stub_rows = await conn.fetch(
            """
            SELECT
                bp.id,
                bp.empire_id,
                bp.name,
                bp.planet_natural_id,
                bp.plan_data->'assignedOperators' AS assigned_operators,
                bp.plan_data->>'planMultiplier' AS plan_multiplier,
                COALESCE(ud.displayname, u.displayname, u.username, 'Builder') AS owner_name
            FROM base_plans bp
            JOIN users u ON u.accountid = bp.owner_accountid
            LEFT JOIN users_data ud ON ud.userid = u.userdataid
            WHERE bp.empire_id = ANY($1::uuid[])
               OR bp.id::text = ANY($2::text[])
            """,
            shared_emp_ids,
            list(coop_linked_by_pid.keys()),
        )
        added_locked: Dict[str, set] = {}
        accessible_plan_ids = {str(p.get("id") or "") for p in plans}
        for sr in stub_rows:
            spid = str(sr["id"])
            seid = str(sr["empire_id"])
            target_mkeys: List[str] = []
            ps_sid = (shared_emp_plan_sector_map.get(seid) or {}).get(spid)
            if ps_sid:
                target_mkeys.append(f"{seid}:{ps_sid}")
            for cmk in coop_linked_by_pid.get(spid, []):
                if cmk not in target_mkeys:
                    target_mkeys.append(cmk)
            if not target_mkeys:
                continue
            raw_ops = sr["assigned_operators"]
            if isinstance(raw_ops, str):
                try:
                    raw_ops = json.loads(raw_ops)
                except Exception:
                    raw_ops = []
            op_names = [
                str(o.get("name") or "").strip()
                for o in (raw_ops or [])
                if isinstance(o, dict) and str(o.get("name") or "").strip()
            ]
            builder_name = ", ".join(dict.fromkeys(op_names)) if op_names else str(sr["owner_name"] or "Builder")
            try:
                mult = max(1, int(round(float(sr["plan_multiplier"] or 1))))
            except (TypeError, ValueError):
                mult = 1
            for mkey in target_mkeys:
                meta = shared_sector_meta.get(mkey)
                if not meta or spid in meta["planIds"] or spid in accessible_plan_ids:
                    continue
                seen_for_meta = added_locked.setdefault(mkey, set())
                if spid in seen_for_meta:
                    continue
                seen_for_meta.add(spid)
                meta.setdefault("lockedPlans", []).append(
                    {
                        "id": f"locked:{spid}",
                        "name": sr["name"],
                        "planet_natural_id": sr["planet_natural_id"],
                        "builder_name": builder_name,
                        "planMultiplier": mult,
                    }
                )

    shared_sectors = [
        {
            "empire_id": meta["empire_id"],
            "sector": meta["sector"],
            "role": meta["role"],
            "planIds": meta["planIds"],
            "lockedPlans": meta.get("lockedPlans") or [],
            "inputSourcingRules": meta.get("inputSourcingRules") or {},
        }
        for meta in shared_sector_meta.values()
    ]

    plans.sort(key=lambda x: x.get("updated_at") or "", reverse=True)
    plan_members_map = await _fetch_plan_members_map(conn, [p["id"] for p in plans])
    for p in plans:
        p["members"] = plan_members_map.get(p["id"], [])
        eid = str(p.get("empire_id") or "")
        if eid in empire_by_id:
            p["shared_input_sourcing_rules"] = empire_by_id[eid]["chain_settings"].get("inputSourcingRules") or {}
        elif eid in shared_emp_sourcing_map:
            p["shared_input_sourcing_rules"] = shared_emp_sourcing_map[eid]
        else:
            p["shared_input_sourcing_rules"] = {}

    my_plans = [p for p in plans if p["role"] == "owner"]
    others_plans = [p for p in plans if p["role"] != "owner"]

    return {
        "hq": _serialize_record(hq_row, json_fields=()) if hq_row else None,
        "empires": empires,
        "my_plans": my_plans,
        "others_plans": others_plans,
        "shared_sectors": shared_sectors,
    }


async def repo_create_empire(
    conn,
    owner_accountid: str,
    name: str,
    home_planet_id: Optional[str],
    home_planet_natural_id: Optional[str],
    home_planet_name: Optional[str],
    home_system_id: Optional[str],
    primary_station: str,
    cx_settings: str,
) -> Dict[str, Any]:
    row = await conn.fetchrow(
        """
        INSERT INTO empires (
            owner_accountid, name, home_planet_id, home_planet_natural_id,
            home_planet_name, home_system_id, primary_station, cx_settings
        )
        VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8)
        RETURNING *
        """,
        owner_accountid,
        name.strip(),
        home_planet_id,
        home_planet_natural_id,
        home_planet_name,
        home_system_id,
        primary_station or "IC1",
        cx_settings if cx_settings in ("market", "corp") else "market",
    )
    out = _serialize_record(row, json_fields=())
    out["role"] = "owner"
    out["members"] = []
    out["owner_name"] = await repo_get_user_display_name(conn, owner_accountid)
    return out


async def repo_update_empire(
    conn,
    empire_id: str,
    name: Optional[str],
    home_planet_id: Optional[str],
    home_planet_natural_id: Optional[str],
    home_planet_name: Optional[str],
    home_system_id: Optional[str],
    primary_station: Optional[str],
    cx_settings: Optional[str],
    clear_home: bool = False,
) -> Optional[Dict[str, Any]]:
    current = await conn.fetchrow("SELECT * FROM empires WHERE id = $1::uuid", empire_id)
    if not current:
        return None
    row = await conn.fetchrow(
        """
        UPDATE empires
        SET name = $2,
            home_planet_id = $3,
            home_planet_natural_id = $4,
            home_planet_name = $5,
            home_system_id = $6,
            primary_station = $7,
            cx_settings = $8,
            updated_at = now()
        WHERE id = $1::uuid
        RETURNING *
        """,
        empire_id,
        name.strip() if name else current["name"],
        None if clear_home else (home_planet_id if home_planet_id is not None else current["home_planet_id"]),
        None if clear_home else (home_planet_natural_id if home_planet_natural_id is not None else current["home_planet_natural_id"]),
        None if clear_home else (home_planet_name if home_planet_name is not None else current["home_planet_name"]),
        None if clear_home else (home_system_id if home_system_id is not None else current["home_system_id"]),
        primary_station or current["primary_station"],
        cx_settings if cx_settings in ("market", "corp") else current["cx_settings"],
    )
    return _serialize_record(row, json_fields=())


async def repo_delete_empire(conn, empire_id: str) -> None:
    await conn.execute("DELETE FROM empires WHERE id = $1::uuid", empire_id)


async def repo_upsert_empire_member(conn, empire_id: str, accountid: str, role: str, invited_by: str) -> None:
    await conn.execute(
        """
        INSERT INTO empire_members (empire_id, accountid, role, invited_by)
        VALUES ($1::uuid, $2::uuid, $3, $4::uuid)
        ON CONFLICT (empire_id, accountid)
        DO UPDATE SET role = EXCLUDED.role, invited_by = EXCLUDED.invited_by
        """,
        empire_id,
        accountid,
        role,
        invited_by,
    )


async def repo_remove_empire_member(conn, empire_id: str, accountid: str) -> None:
    await conn.execute(
        "DELETE FROM empire_members WHERE empire_id = $1::uuid AND accountid = $2::uuid",
        empire_id,
        accountid,
    )


async def repo_get_plan(conn, plan_id: str, accountid: str) -> Optional[Dict[str, Any]]:
    row = await conn.fetchrow(
        """
        SELECT
            bp.*,
            e.name AS empire_name,
            e.primary_station AS empire_primary_station,
            e.cx_settings AS empire_cx_settings,
            e.chain_settings AS empire_chain_settings,
            COALESCE(ud.displayname, u.displayname, u.username, 'Owner') AS owner_name,
            CASE
                WHEN bp.owner_accountid = $2::uuid OR e.owner_accountid = $2::uuid THEN 'owner'
                WHEN bpm.role = 'editor' OR em.role = 'editor' THEN 'editor'
                WHEN EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(COALESCE(e.chain_settings->'sectors', '[]'::jsonb)) sec
                    WHERE (
                        sec->>'id' = (e.chain_settings->'planSectors'->>bp.id::text)
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(COALESCE(sec->'coopAssignments', '[]'::jsonb)) ca
                            WHERE ca->>'mode' = 'live' AND ca->>'planId' = bp.id::text
                        )
                    )
                      AND (
                          sec->>'ownerAccountId' = $2::text
                          OR EXISTS (
                              SELECT 1
                              FROM jsonb_array_elements(COALESCE(sec->'members', '[]'::jsonb)) sm
                              WHERE sm->>'accountid' = $2::text AND sm->>'role' = 'admin'
                          )
                      )
                ) OR EXISTS (
                    SELECT 1
                    FROM empires e2,
                         jsonb_array_elements(COALESCE(e2.chain_settings->'sectors', '[]'::jsonb)) sec2
                    WHERE EXISTS (
                        SELECT 1
                        FROM jsonb_array_elements(COALESCE(sec2->'coopAssignments', '[]'::jsonb)) ca2
                        WHERE ca2->>'mode' = 'live' AND ca2->>'planId' = bp.id::text
                    )
                      AND (
                          sec2->>'ownerAccountId' = $2::text
                          OR EXISTS (
                              SELECT 1
                              FROM jsonb_array_elements(COALESCE(sec2->'members', '[]'::jsonb)) sm2
                              WHERE sm2->>'accountid' = $2::text AND sm2->>'role' = 'admin'
                          )
                      )
                ) THEN 'editor'
                WHEN bpm.role = 'viewer' OR em.role = 'viewer' THEN 'viewer'
                WHEN EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(COALESCE(e.chain_settings->'sectors', '[]'::jsonb)) sec
                    WHERE (
                        sec->>'id' = (e.chain_settings->'planSectors'->>bp.id::text)
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(COALESCE(sec->'coopAssignments', '[]'::jsonb)) ca
                            WHERE ca->>'mode' = 'live' AND ca->>'planId' = bp.id::text
                        )
                    )
                      AND EXISTS (
                          SELECT 1
                          FROM jsonb_array_elements(COALESCE(sec->'members', '[]'::jsonb)) sm
                          WHERE sm->>'accountid' = $2::text
                            AND sm->>'role' = 'viewer'
                            AND COALESCE(sm->>'status', 'accepted') = 'accepted'
                      )
                ) OR EXISTS (
                    SELECT 1
                    FROM empires e2,
                         jsonb_array_elements(COALESCE(e2.chain_settings->'sectors', '[]'::jsonb)) sec2
                    WHERE EXISTS (
                        SELECT 1
                        FROM jsonb_array_elements(COALESCE(sec2->'coopAssignments', '[]'::jsonb)) ca2
                        WHERE ca2->>'mode' = 'live' AND ca2->>'planId' = bp.id::text
                    )
                      AND EXISTS (
                          SELECT 1
                          FROM jsonb_array_elements(COALESCE(sec2->'members', '[]'::jsonb)) sm2
                          WHERE sm2->>'accountid' = $2::text
                            AND sm2->>'role' = 'viewer'
                            AND COALESCE(sm2->>'status', 'accepted') = 'accepted'
                      )
                ) THEN 'viewer'
                WHEN bp.is_public = true THEN 'viewer'
                ELSE NULL
            END AS role
        FROM base_plans bp
        JOIN empires e ON e.id = bp.empire_id
        JOIN users u ON u.accountid = bp.owner_accountid
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        LEFT JOIN base_plan_members bpm ON bpm.plan_id = bp.id AND bpm.accountid = $2::uuid
        LEFT JOIN empire_members em ON em.empire_id = e.id AND em.accountid = $2::uuid
        WHERE bp.id = $1::uuid
        """,
        plan_id,
        accountid,
    )
    if not row or not row["role"]:
        return None
    out = _serialize_record(row)
    raw_cs = out.pop("empire_chain_settings", None)
    norm_cs = _normalize_chain_settings(raw_cs)
    out["shared_input_sourcing_rules"] = norm_cs.get("inputSourcingRules") or {}
    members_map = await _fetch_plan_members_map(conn, [out["id"]])
    out["members"] = members_map.get(out["id"], [])
    return out


async def repo_get_public_sector(conn, token: str) -> Optional[Dict[str, Any]]:
    """Return a read-only public sector view matching `publicShareToken`, anonymizing names if enabled."""
    rows = await conn.fetch(
        """
        SELECT id, name, primary_station, cx_settings, chain_settings
        FROM empires
        WHERE chain_settings IS NOT NULL
        """
    )
    matched_emp = None
    matched_sec = None
    chain_cfg: Dict[str, Any] = {}
    for row in rows:
        cfg = _normalize_chain_settings(row["chain_settings"])
        for sec in cfg.get("sectors") or []:
            if sec.get("publicShareToken") == token:
                matched_emp = row
                matched_sec = sec
                chain_cfg = cfg
                break
        if matched_sec:
            break
    if not matched_sec or not matched_emp:
        return None

    anonymize = bool(matched_sec.get("publicShareAnonymize"))
    hide_live = bool(matched_sec.get("publicShareHideLive"))
    anon_map: Dict[str, str] = {}

    def mask(raw_key: Any, fallback: str = "Player") -> str:
        if not anonymize:
            return str(raw_key or fallback)
        k = str(raw_key or "").strip()
        if not k:
            return fallback
        if k not in anon_map:
            anon_map[k] = f"Player {len(anon_map) + 1}"
        return anon_map[k]

    sid = matched_sec["id"]
    plan_sectors = chain_cfg.get("planSectors") or {}
    member_plan_ids = [pid for pid, psid in plan_sectors.items() if psid == sid]
    coop_list = matched_sec.get("coopAssignments") or []
    for c in coop_list:
        pid = str(c.get("planId") or "").strip()
        if pid and pid not in member_plan_ids:
            member_plan_ids.append(pid)

    primary_station = matched_emp["primary_station"] or "IC1"
    cx_settings = matched_emp["cx_settings"] or "market"

    plans_out: List[Dict[str, Any]] = []
    planet_ids_needed: set[str] = set()
    owner_id_by_plan_id: Dict[str, str] = {}
    owner_id_by_name: Dict[str, str] = {}
    if member_plan_ids:
        valid_uuids = []
        for pid in member_plan_ids:
            try:
                valid_uuids.append(uuid.UUID(pid))
            except ValueError:
                continue
        if valid_uuids:
            plan_rows = await conn.fetch(
                """
                SELECT bp.id, bp.empire_id, bp.name, bp.planet_id, bp.planet_natural_id, bp.planet_name,
                       bp.owner_accountid, bp.plan_data, u.displayname, u.username
                FROM base_plans bp
                LEFT JOIN users u ON u.accountid = bp.owner_accountid
                WHERE bp.id = ANY($1::uuid[])
                """,
                valid_uuids,
            )
            for pr in plan_rows:
                oid = str(pr["owner_accountid"])
                pid_key = str(pr["id"])
                owner_id_by_plan_id[pid_key] = oid
                if pr["displayname"]:
                    owner_id_by_name[str(pr["displayname"]).strip().lower()] = oid
                if pr["username"]:
                    owner_id_by_name[str(pr["username"]).strip().lower()] = oid
                raw_owner = pr["displayname"] or pr["username"] or oid
                pid_str = str(pr["planet_id"] or "").strip()
                if pid_str:
                    planet_ids_needed.add(pid_str)
                pd_clean = _parse_json(pr["plan_data"]) or {}
                if hide_live and isinstance(pd_clean, dict):
                    pd_clean = dict(pd_clean)
                    pd_clean["isLiveSync"] = False
                    for priv_k in ("workforceSatisfaction", "liveStorageLuxuries", "siteId", "missingInputs", "liveSyncedAt"):
                        pd_clean.pop(priv_k, None)
                plans_out.append({
                    "id": pid_key,
                    "empire_id": str(pr["empire_id"]),
                    "empire_cx_settings": cx_settings,
                    "empire_primary_station": primary_station,
                    "name": pr["name"],
                    "planet_id": pid_str,
                    "planet_natural_id": pr["planet_natural_id"],
                    "planet_name": pr["planet_name"],
                    "owner_name": mask(oid, raw_owner) if anonymize else raw_owner,
                    "plan_data": pd_clean,
                })

    planets_out: List[Dict[str, Any]] = []
    if planet_ids_needed:
        planet_rows = await conn.fetch(
            """
            WITH latest_phys AS (
                SELECT DISTINCT ON (planetid)
                    planetid, gravity, pressure, temperature, fertility, surface, sunlight
                FROM planet_physical_data
                WHERE planetid = ANY($1::text[])
                ORDER BY planetid, xata_updatedat DESC
            ),
            latest_res AS (
                SELECT DISTINCT ON (pr.planetid, pr.materialid)
                    pr.planetid,
                    m.ticker,
                    pr.type,
                    pr.factor
                FROM planet_resources pr
                JOIN materials m ON m.materialid = pr.materialid
                WHERE pr.planetid = ANY($1::text[])
                ORDER BY pr.planetid, pr.materialid, pr.xata_updatedat DESC
            ),
            res_agg AS (
                SELECT
                    planetid,
                    jsonb_agg(
                        jsonb_build_object(
                            'ticker', ticker,
                            'type', type,
                            'factor', factor
                        )
                        ORDER BY factor DESC NULLS LAST
                    ) AS resources
                FROM latest_res
                GROUP BY planetid
            )
            SELECT
                p.planetid,
                p.naturalid,
                p.name,
                p.systemid,
                COALESCE(p.temperature, ph.temperature) AS temperature,
                ph.gravity,
                ph.pressure,
                COALESCE(p.fertility, ph.fertility) AS fertility,
                COALESCE(p.surface, ph.surface) AS surface,
                COALESCE(p.sunlight, ph.sunlight) AS sunlight,
                p.cogc,
                COALESCE(ra.resources, '[]'::jsonb) AS resources
            FROM planets p
            LEFT JOIN latest_phys ph ON ph.planetid = p.planetid
            LEFT JOIN res_agg ra ON ra.planetid = p.planetid
            WHERE p.planetid = ANY($1::text[])
            """,
            list(planet_ids_needed),
        )
        for p in planet_rows:
            planets_out.append({
                "planetid": p["planetid"],
                "naturalid": p["naturalid"],
                "name": p["name"],
                "systemid": p["systemid"],
                "temperature": float(p["temperature"]) if p["temperature"] is not None else None,
                "gravity": float(p["gravity"]) if p["gravity"] is not None else None,
                "pressure": float(p["pressure"]) if p["pressure"] is not None else None,
                "fertility": float(p["fertility"]) if p["fertility"] is not None else None,
                "surface": p["surface"],
                "sunlight": float(p["sunlight"]) if p["sunlight"] is not None else None,
                "cogc": p["cogc"],
                "resources": _parse_json(p["resources"]) or [],
            })

    clean_coop = []
    for c in coop_list:
        c_copy = dict(c)
        if anonymize:
            pid_ref = str(c_copy.get("planId") or "").strip()
            raw_pname = str(c_copy.get("playerName") or "").strip().lower()
            raw_pcode = str(c_copy.get("playerCode") or "").strip().lower()
            key = (
                owner_id_by_plan_id.get(pid_ref)
                or c_copy.get("targetAccountId")
                or owner_id_by_name.get(raw_pname)
                or owner_id_by_name.get(raw_pcode)
                or c_copy.get("playerName")
                or c_copy.get("playerCode")
                or "Player"
            )
            masked = mask(key)
            c_copy["playerName"] = masked
            c_copy["playerCode"] = masked
            c_copy.pop("targetAccountId", None)
        clean_coop.append(c_copy)

    return {
        "sector": {
            "id": matched_sec["id"],
            "name": matched_sec["name"],
            "color": matched_sec.get("color", "#8b7cf6"),
            "anonymized": anonymize,
            "hideLive": hide_live,
            "sourcing": matched_sec.get("sourcing") or {},
            "guides": matched_sec.get("guides") or [],
            "recipeOverrides": matched_sec.get("recipeOverrides") or {},
            "plannedContracts": matched_sec.get("plannedContracts") or [],
            "coopAssignments": clean_coop,
            "nodePositions": matched_sec.get("nodePositions") or {},
        },
        "empireName": "Shared Sector" if anonymize else matched_emp["name"],
        "primaryStation": primary_station,
        "cxSettings": cx_settings,
        "plans": plans_out,
        "planets": planets_out,
    }


async def repo_get_public_plan(conn, plan_id: str) -> Optional[Dict[str, Any]]:
    row = await conn.fetchrow(
        """
        SELECT
            bp.id,
            bp.empire_id,
            bp.name,
            bp.description,
            bp.planet_id,
            bp.planet_natural_id,
            bp.planet_name,
            bp.is_public,
            bp.version,
            bp.plan_data,
            bp.created_at,
            bp.updated_at,
            e.name AS empire_name,
            e.primary_station AS empire_primary_station,
            e.cx_settings AS empire_cx_settings,
            COALESCE(ud.displayname, u.displayname, u.username, 'Owner') AS owner_name
        FROM base_plans bp
        JOIN empires e ON e.id = bp.empire_id
        JOIN users u ON u.accountid = bp.owner_accountid
        LEFT JOIN users_data ud ON ud.userid = u.userdataid
        WHERE bp.id = $1::uuid AND bp.is_public = true
        """,
        plan_id,
    )
    if not row:
        return None
    out = _serialize_record(row)
    out["role"] = "viewer"
    out["members"] = []
    return out


async def repo_create_plan(
    conn,
    empire_id: str,
    owner_accountid: str,
    name: str,
    planet_id: str,
    planet_natural_id: Optional[str],
    planet_name: Optional[str],
    description: Optional[str],
    plan_data: Dict[str, Any],
) -> Dict[str, Any]:
    owner_name = await repo_get_user_display_name(conn, owner_accountid)
    plan_json = json.dumps(plan_data or {})
    async with conn.transaction():
        row = await conn.fetchrow(
            """
            INSERT INTO base_plans (
                empire_id, owner_accountid, name, description,
                planet_id, planet_natural_id, planet_name,
                is_public, version, plan_data, last_saved_by
            )
            VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, false, 1, $8::jsonb, $2::uuid)
            RETURNING *
            """,
            empire_id,
            owner_accountid,
            name.strip(),
            (description or "").strip() or None,
            planet_id,
            planet_natural_id,
            planet_name,
            plan_json,
        )
        await conn.execute(
            """
            INSERT INTO base_plan_versions (
                plan_id, version, label, is_auto, summary, plan_data, saved_by_accountid, saved_by_name
            )
            VALUES ($1::uuid, 1, 'Initial Plan', false, 'Initial snapshot', $2::jsonb, $3::uuid, $4)
            """,
            row["id"],
            plan_json,
            owner_accountid,
            owner_name,
        )

    plan = await repo_get_plan(conn, str(row["id"]), owner_accountid)
    return plan or _serialize_record(row)


async def _record_plan_version(
    conn,
    plan_id: str,
    version: int,
    plan_json: str,
    save_mode: str,
    label: Optional[str],
    summary: Optional[str],
    accountid: str,
    saved_by_name: str,
) -> None:
    is_auto = save_mode == "autosave"
    latest = await conn.fetchrow(
        """
        SELECT id, is_auto, created_at
        FROM base_plan_versions
        WHERE plan_id = $1::uuid
        ORDER BY created_at DESC
        LIMIT 1
        """,
        plan_id,
    )

    if is_auto and latest and latest["is_auto"]:
        recent = await conn.fetchval(
            "SELECT $1::timestamptz > now() - ($2 || ' minutes')::interval",
            latest["created_at"],
            str(AUTOSAVE_COALESCE_MINUTES),
        )
        if recent:
            await conn.execute(
                """
                UPDATE base_plan_versions
                SET version = $2,
                    label = 'Auto-save',
                    summary = $3,
                    plan_data = $4::jsonb,
                    saved_by_accountid = $5::uuid,
                    saved_by_name = $6,
                    created_at = now()
                WHERE id = $1::uuid
                """,
                latest["id"],
                version,
                summary,
                plan_json,
                accountid,
                saved_by_name,
            )
            return

    resolved_label = label.strip() if label and label.strip() else ("Auto-save" if is_auto else "Saved")
    await conn.execute(
        """
        INSERT INTO base_plan_versions (
            plan_id, version, label, is_auto, summary, plan_data, saved_by_accountid, saved_by_name
        )
        VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb, $7::uuid, $8)
        """,
        plan_id,
        version,
        resolved_label,
        is_auto,
        summary,
        plan_json,
        accountid,
        saved_by_name,
    )

    # Cap total snapshots per plan to prevent DB bloat
    await conn.execute(
        """
        DELETE FROM base_plan_versions
        WHERE plan_id = $1::uuid
          AND id NOT IN (
              SELECT id
              FROM base_plan_versions
              WHERE plan_id = $1::uuid
              ORDER BY created_at DESC
              LIMIT $2
          )
        """,
        plan_id,
        MAX_VERSIONS_PER_PLAN,
    )


async def repo_save_plan(
    conn,
    plan_id: str,
    accountid: str,
    plan_data: Optional[Dict[str, Any]],
    expected_version: Optional[int],
    save_mode: str = "save",
    label: Optional[str] = None,
    summary: Optional[str] = None,
    name: Optional[str] = None,
    description: Optional[str] = None,
    is_public: Optional[bool] = None,
    can_manage_meta: bool = False,
) -> Dict[str, Any]:
    saved_by_name = await repo_get_user_display_name(conn, accountid)
    async with conn.transaction():
        current = await conn.fetchrow(
            "SELECT * FROM base_plans WHERE id = $1::uuid FOR UPDATE",
            plan_id,
        )
        if not current:
            return {"not_found": True}

        if expected_version is not None and current["version"] != expected_version:
            latest_plan = await repo_get_plan(conn, plan_id, accountid)
            return {
                "conflict": True,
                "current_version": current["version"],
                "plan": latest_plan,
            }

        new_version = current["version"] + 1
        next_data = plan_data if plan_data is not None else _parse_json(current["plan_data"])
        plan_json = json.dumps(next_data)
        next_name = name.strip() if (can_manage_meta and name and name.strip()) else current["name"]
        next_desc = (
            (description.strip() or None)
            if (can_manage_meta and description is not None)
            else current["description"]
        )
        next_public = is_public if (can_manage_meta and is_public is not None) else current["is_public"]

        await conn.execute(
            """
            UPDATE base_plans
            SET name = $2,
                description = $3,
                is_public = $4,
                plan_data = $5::jsonb,
                version = $6,
                last_saved_by = $7::uuid,
                updated_at = now()
            WHERE id = $1::uuid
            """,
            plan_id,
            next_name,
            next_desc,
            next_public,
            plan_json,
            new_version,
            accountid,
        )

        if plan_data is not None:
            await _record_plan_version(
                conn,
                plan_id,
                new_version,
                plan_json,
                save_mode,
                label,
                summary,
                accountid,
                saved_by_name,
            )

    updated = await repo_get_plan(conn, plan_id, accountid)
    return {"conflict": False, "plan": updated}


async def repo_delete_plan(conn, plan_id: str) -> None:
    await conn.execute("DELETE FROM base_plans WHERE id = $1::uuid", plan_id)


async def repo_upsert_plan_member(conn, plan_id: str, accountid: str, role: str, invited_by: str) -> None:
    await conn.execute(
        """
        INSERT INTO base_plan_members (plan_id, accountid, role, invited_by)
        VALUES ($1::uuid, $2::uuid, $3, $4::uuid)
        ON CONFLICT (plan_id, accountid)
        DO UPDATE SET role = EXCLUDED.role, invited_by = EXCLUDED.invited_by
        """,
        plan_id,
        accountid,
        role,
        invited_by,
    )


async def repo_remove_plan_member(conn, plan_id: str, accountid: str) -> None:
    await conn.execute(
        "DELETE FROM base_plan_members WHERE plan_id = $1::uuid AND accountid = $2::uuid",
        plan_id,
        accountid,
    )


async def repo_list_plan_versions(conn, plan_id: str) -> List[Dict[str, Any]]:
    rows = await conn.fetch(
        """
        SELECT id, plan_id, version, label, is_auto, summary, saved_by_accountid, saved_by_name, created_at
        FROM base_plan_versions
        WHERE plan_id = $1::uuid
        ORDER BY created_at DESC
        LIMIT $2
        """,
        plan_id,
        MAX_VERSIONS_PER_PLAN,
    )
    return [_serialize_record(r, json_fields=()) for r in rows]


async def repo_get_plan_version(conn, plan_id: str, version_id: str) -> Optional[Dict[str, Any]]:
    row = await conn.fetchrow(
        """
        SELECT id, plan_id, version, label, is_auto, summary, saved_by_accountid, saved_by_name, created_at, plan_data
        FROM base_plan_versions
        WHERE id = $1::uuid AND plan_id = $2::uuid
        """,
        version_id,
        plan_id,
    )
    if not row:
        return None
    return _serialize_record(row, json_fields=("plan_data",))


async def repo_restore_plan_version(conn, plan_id: str, version_id: str, accountid: str) -> Optional[Dict[str, Any]]:
    saved_by_name = await repo_get_user_display_name(conn, accountid)
    async with conn.transaction():
        ver = await conn.fetchrow(
            "SELECT * FROM base_plan_versions WHERE id = $1::uuid AND plan_id = $2::uuid",
            version_id,
            plan_id,
        )
        if not ver:
            return None

        current = await conn.fetchrow(
            "SELECT version FROM base_plans WHERE id = $1::uuid FOR UPDATE",
            plan_id,
        )
        if not current:
            return None

        new_version = current["version"] + 1
        restored_data = _parse_json(ver["plan_data"])
        plan_json = json.dumps(restored_data)

        await conn.execute(
            """
            UPDATE base_plans
            SET plan_data = $2::jsonb,
                version = $3,
                last_saved_by = $4::uuid,
                updated_at = now()
            WHERE id = $1::uuid
            """,
            plan_id,
            plan_json,
            new_version,
            accountid,
        )

        await _record_plan_version(
            conn,
            plan_id,
            new_version,
            plan_json,
            save_mode="checkpoint",
            label=f"Restored v{ver['version']}",
            summary=ver["summary"],
            accountid=accountid,
            saved_by_name=saved_by_name,
        )

    return await repo_get_plan(conn, plan_id, accountid)


async def repo_get_planets_catalog(conn) -> Dict[str, Any]:
    planet_rows = await conn.fetch(
        """
        WITH latest_phys AS (
            SELECT DISTINCT ON (planetid)
                planetid, gravity, pressure, temperature, fertility, surface, sunlight
            FROM planet_physical_data
            ORDER BY planetid, xata_updatedat DESC
        ),
        latest_res AS (
            SELECT DISTINCT ON (pr.planetid, pr.materialid)
                pr.planetid,
                m.ticker,
                pr.type,
                pr.factor
            FROM planet_resources pr
            JOIN materials m ON m.materialid = pr.materialid
            ORDER BY pr.planetid, pr.materialid, pr.xata_updatedat DESC
        ),
        res_agg AS (
            SELECT
                planetid,
                jsonb_agg(
                    jsonb_build_object(
                        'ticker', ticker,
                        'type', type,
                        'factor', factor
                    )
                    ORDER BY factor DESC NULLS LAST
                ) AS resources
            FROM latest_res
            GROUP BY planetid
        )
        SELECT
            p.planetid,
            p.naturalid,
            p.name,
            p.systemid,
            COALESCE(p.temperature, ph.temperature) AS temperature,
            ph.gravity,
            ph.pressure,
            COALESCE(p.fertility, ph.fertility) AS fertility,
            COALESCE(p.surface, ph.surface) AS surface,
            COALESCE(p.sunlight, ph.sunlight) AS sunlight,
            p.cogc,
            COALESCE(ra.resources, '[]'::jsonb) AS resources
        FROM planets p
        LEFT JOIN latest_phys ph ON ph.planetid = p.planetid
        LEFT JOIN res_agg ra ON ra.planetid = p.planetid
        ORDER BY p.naturalid ASC
        """
    )

    system_rows = await conn.fetch(
        """
        SELECT systemid, naturalid, name, positionx, positiony, positionz
        FROM systems
        """
    )

    connection_rows = await conn.fetch(
        """
        SELECT systemidorigin, systemiddestination
        FROM system_connections
        """
    )

    planets = [_serialize_record(r, json_fields=("resources",)) for r in planet_rows]
    systems = [_serialize_record(r, json_fields=()) for r in system_rows]
    connections = [[r["systemidorigin"], r["systemiddestination"]] for r in connection_rows]

    return {
        "planets": planets,
        "systems": systems,
        "connections": connections,
    }


_INFRA_TICKERS = {
    "HB1", "HB2", "HB3", "HB4", "HB5",
    "HBB", "HBC", "HBM", "HBL",
    "STO", "STA", "STE", "STV", "STW",
}


async def repo_sync_live_sites(conn, accountid: str, empire_id: str) -> Dict[str, Any]:
    """Synchronizes the user's owned active game sites 1:1 into read-only LIVE plans in the given empire."""
    userdataid = await conn.fetchval(
        "SELECT userdataid FROM users WHERE accountid = $1::uuid",
        accountid,
    )
    if not userdataid:
        return {"synced": 0, "deleted": 0}

    hq_info = await conn.fetchrow(
        """
        SELECT
            c.name AS faction,
            COALESCE(h.usedbasepermits, 1) AS used_permits,
            GREATEST(1, COALESCE(h.basepermits, 1) + COALESCE(h.additionalbasepermits, 0)) AS total_permits
        FROM company_data cd
        LEFT JOIN headquarters h ON h.headquartersid::text = cd.headquartersid::text
        LEFT JOIN countries c ON c.id::text = cd.countryid::text
        WHERE cd.userdataid = $1
        LIMIT 1
        """,
        userdataid,
    )
    hq_faction = (hq_info["faction"] if hq_info and hq_info["faction"] else None) or "No faction"
    hq_used_permits = int(hq_info["used_permits"] or 1) if hq_info else 1
    hq_total_permits = int(hq_info["total_permits"] or 1) if hq_info else 1

    site_rows = await conn.fetch(
        """
        SELECT
            s.siteid,
            s.addressplanetid AS planet_id,
            COALESCE(p.naturalid, s.addressplanetid) AS natural_id,
            COALESCE(p.name, p.naturalid, s.addressplanetid) AS planet_name,
            COALESCE(s.investedpermits, 1) AS invested_permits,
            p.cogc AS planet_cogc
        FROM sites s
        LEFT JOIN planets p ON p.planetid = s.addressplanetid
        WHERE s.userid = $1
          AND COALESCE(s.am_owner, true) = true
          AND EXISTS (SELECT 1 FROM site_platforms sp WHERE sp.siteid = s.siteid)
        ORDER BY p.naturalid ASC NULLS LAST, s.siteid ASC
        """,
        userdataid,
    )
    empire_cx_settings = await conn.fetchval(
        "SELECT cx_settings FROM empires WHERE id = $1::uuid",
        empire_id,
    ) or "market"

    site_ids = [r["siteid"] for r in site_rows]
    if not site_ids:
        del_res = await conn.execute(
            """
            DELETE FROM base_plans
            WHERE empire_id = $1::uuid
              AND (plan_data->>'isLiveSync') = 'true'
            """,
            empire_id,
        )
        return {"synced": 0, "deleted": int(del_res.split()[-1]) if del_res else 0}

    # 1. Exact building counts per site from site_platforms + buildings
    platform_rows = await conn.fetch(
        """
        SELECT
            sp.siteid,
            UPPER(b.ticker) AS ticker,
            LOWER(REGEXP_REPLACE(b.name, '\\s+', '', 'g')) AS norm_name,
            COUNT(*)::int AS cnt
        FROM site_platforms sp
        JOIN buildings b ON b.buildingid = sp.buildingid
        WHERE sp.siteid = ANY($1::text[])
          AND UPPER(b.ticker) <> 'CM'
        GROUP BY sp.siteid, UPPER(b.ticker), LOWER(REGEXP_REPLACE(b.name, '\\s+', '', 'g'))
        """,
        site_ids,
    )

    # 2. Map building normalized name -> ticker for production line matching
    bldg_rows = await conn.fetch(
        "SELECT buildingid, UPPER(ticker) AS ticker, LOWER(REGEXP_REPLACE(name, '\\s+', '', 'g')) AS norm_name FROM buildings"
    )
    name_to_ticker = {r["norm_name"]: r["ticker"] for r in bldg_rows}
    ticker_to_bid = {r["ticker"]: r["buildingid"] for r in bldg_rows}

    # 3. Map (reactorid, sorted_input_tickers, sorted_output_tickers) -> processid
    #    so multi-recipe outputs (e.g. AL with vs without FLX) match the EXACT recipe running in PrUn!
    proc_rows = await conn.fetch(
        """
        SELECT
            mp.processid::text AS processid,
            mp.reactorid,
            COALESCE(
                ARRAY_AGG(UPPER(m.ticker) ORDER BY UPPER(m.ticker))
                FILTER (WHERE io.iotype = 'INPUT'),
                '{}'::text[]
            ) AS in_tickers,
            COALESCE(
                ARRAY_AGG(UPPER(m.ticker) ORDER BY UPPER(m.ticker))
                FILTER (WHERE io.iotype = 'OUTPUT'),
                '{}'::text[]
            ) AS out_tickers
        FROM material_processes mp
        JOIN process_material_io io ON io.processid = mp.processid
        JOIN materials m ON m.materialid = io.materialid
        GROUP BY mp.processid, mp.reactorid
        """
    )
    proc_exact_lookup: Dict[tuple, str] = {}
    proc_lookup: Dict[tuple, str] = {}
    for pr in proc_rows:
        in_t = tuple(pr["in_tickers"] or [])
        out_t = tuple(pr["out_tickers"] or [])
        exact_key = (pr["reactorid"], in_t, out_t)
        if exact_key not in proc_exact_lookup:
            proc_exact_lookup[exact_key] = pr["processid"]
        key = (pr["reactorid"], out_t)
        if key not in proc_lookup:
            proc_lookup[key] = pr["processid"]

    # 4. Active / recurring orders per production line per site (both INPUT and OUTPUT factors)
    order_rows = await conn.fetch(
        """
        SELECT
            pl.siteid,
            LOWER(REGEXP_REPLACE(pl.type, '\\s+', '', 'g')) AS line_type_norm,
            po.orderid,
            po.recipeid,
            COALESCE(
                (SELECT ARRAY_AGG(UPPER(mi.ticker) ORDER BY UPPER(mi.ticker))
                 FROM production_recipe_input_factors pif
                 JOIN materials mi ON mi.materialid = pif.materialid
                 WHERE pif.productiontemplateid = po.recipeid
                   AND pif.productionlineid = pl.productionlineid),
                '{}'::text[]
            ) AS in_tickers,
            COALESCE(
                (SELECT ARRAY_AGG(UPPER(mo.ticker) ORDER BY UPPER(mo.ticker))
                 FROM production_recipe_output_factors pof
                 JOIN materials mo ON mo.materialid = pof.materialid
                 WHERE pof.productiontemplateid = po.recipeid
                   AND pof.productionlineid = pl.productionlineid),
                '{}'::text[]
            ) AS out_tickers
        FROM site_production_lines pl
        JOIN site_production_line_orders po
          ON po.productionlineid = pl.productionlineid
         AND (po.recurring = true OR po.completed = false)
        WHERE pl.siteid = ANY($1::text[])
        """,
        site_ids,
    )

    # 5. Experts per site
    expert_rows = await conn.fetch(
        """
        SELECT siteid, category, COALESCE(current, 0)::int AS current
        FROM site_experts
        WHERE siteid = ANY($1::text[])
        """,
        site_ids,
    )

    # 6. Active workforce luxury needs & overall satisfaction per site
    wf_sat_rows = await conn.fetch(
        """
        SELECT siteid, INITCAP(level) AS wf_level, COALESCE(satisfaction, 0)::float AS satisfaction
        FROM workforces
        WHERE siteid = ANY($1::text[])
        """,
        site_ids,
    )
    need_rows = await conn.fetch(
        """
        SELECT DISTINCT
            wf.siteid,
            INITCAP(wf.level) AS wf_level,
            UPPER(m.ticker) AS ticker,
            COALESCE(wn.satisfaction, 0)::float AS need_sat,
            COALESCE(wf.satisfaction, 0)::float AS wf_sat
        FROM workforces wf
        JOIN workforce_needs wn ON wn.workforceid = wf.workforceid
        JOIN materials m ON m.materialid = wn.materialid
        WHERE wf.siteid = ANY($1::text[])
          AND wn.essential = false
        """,
        site_ids,
    )
    # 7. Physical luxury consumables currently in each site's storage (for Auto needs mode)
    _LUX_TICKERS = ["PWO", "COF", "REP", "KOM", "ALE", "SC", "GIN", "VG", "WIN", "NST"]
    lux_stock_rows = await conn.fetch(
        """
        SELECT
            s.addressableid AS siteid,
            UPPER(m.ticker) AS ticker,
            SUM(COALESCE(si.quantity, 0))::float AS qty
        FROM storages s
        JOIN storage_items si ON si.storageid = s.storageid
        JOIN materials m ON m.materialid = si.materialid
        WHERE s.addressableid = ANY($1::text[])
          AND UPPER(COALESCE(s.type, '')) NOT IN ('SHIP_STORE', 'STL_FUEL_STORE', 'FTL_FUEL_STORE')
          AND UPPER(m.ticker) = ANY($2::text[])
          AND COALESCE(si.quantity, 0) > 0
        GROUP BY s.addressableid, UPPER(m.ticker)
        """,
        site_ids,
        _LUX_TICKERS,
    )

    # Group per siteid
    buildings_by_site: Dict[str, List[Dict[str, Any]]] = {}
    for r in platform_rows:
        buildings_by_site.setdefault(r["siteid"], []).append(
            {"ticker": r["ticker"], "cnt": r["cnt"]}
        )

    recipes_by_site_ticker: Dict[tuple, List[str]] = {}
    for r in order_rows:
        b_ticker = name_to_ticker.get(r["line_type_norm"])
        if not b_ticker:
            continue
        in_t = tuple(r["in_tickers"] or [])
        out_t = tuple(r["out_tickers"] or [])
        if not out_t:
            continue
        if b_ticker in ("EXT", "COL", "RIG"):
            rid = f"PLANET-EXT-{b_ticker}-{out_t[0]}"
        else:
            bid = ticker_to_bid.get(b_ticker)
            rid = proc_exact_lookup.get((bid, in_t, out_t)) if bid else None
            if not rid and bid:
                rid = proc_lookup.get((bid, out_t))
            if not rid and bid:
                # Fallback: match by first output ticker on same reactor
                for (rk, ot), pid in proc_lookup.items():
                    if rk == bid and out_t[0] in ot:
                        rid = pid
                        break
        if rid:
            recipes_by_site_ticker.setdefault((r["siteid"], b_ticker), []).append(rid)

    experts_by_site: Dict[str, Dict[str, int]] = {}
    for r in expert_rows:
        if r["category"]:
            cat_title = str(r["category"]).replace("_", " ").title()
            experts_by_site.setdefault(r["siteid"], {})[cat_title] = r["current"]

    wf_sat_by_site: Dict[str, Dict[str, float]] = {}
    for r in wf_sat_rows:
        if r["wf_level"]:
            wf_sat_by_site.setdefault(r["siteid"], {})[r["wf_level"]] = round(float(r["satisfaction"] or 0), 4)

    lux_stock_by_site: Dict[str, Dict[str, float]] = {}
    for r in lux_stock_rows:
        if r["ticker"]:
            lux_stock_by_site.setdefault(r["siteid"], {})[r["ticker"]] = round(float(r["qty"] or 0), 2)

    needs_by_site: Dict[str, Dict[str, Dict[str, bool]]] = {}
    for r in need_rows:
        sid = r["siteid"]
        lvl = r["wf_level"]
        tkr = r["ticker"]
        if not (lvl and tkr):
            continue
        need_sat = float(r["need_sat"] or 0)
        wf_sat = float(r["wf_sat"] or 0)
        in_stock = float(lux_stock_by_site.get(sid, {}).get(tkr, 0)) > 0
        # Turn luxury need ON if: need is actively satisfied, overall tier sat is 100%, or stock is sitting at base
        is_on = (need_sat > 0) or (wf_sat >= 0.99) or in_stock
        if is_on:
            needs_by_site.setdefault(sid, {}).setdefault(lvl, {})[tkr] = True

    synced = 0
    async with conn.transaction():
        # Remove orphaned or duplicate live plans for this empire
        del_orphan = await conn.execute(
            """
            DELETE FROM base_plans
            WHERE empire_id = $1::uuid
              AND (
                  (plan_data->>'isLiveSync') = 'true'
                  AND (
                      COALESCE(plan_data->>'siteId', '') = ''
                      OR (plan_data->>'siteId') <> ALL($2::text[])
                  )
              )
            """,
            empire_id,
            site_ids,
        )
        deleted_cnt = int(del_orphan.split()[-1]) if del_orphan else 0

        existing_rows = await conn.fetch(
            """
            SELECT id, plan_data->>'siteId' AS site_id
            FROM base_plans
            WHERE empire_id = $1::uuid
              AND (plan_data->>'isLiveSync') = 'true'
            ORDER BY created_at ASC
            """,
            empire_id,
        )
        existing_by_site: Dict[str, str] = {}
        dup_ids: List[str] = []
        for er in existing_rows:
            sid = er["site_id"]
            if sid in existing_by_site:
                dup_ids.append(str(er["id"]))
            else:
                existing_by_site[sid] = str(er["id"])
        if dup_ids:
            await conn.execute(
                "DELETE FROM base_plans WHERE id = ANY($1::uuid[])",
                dup_ids,
            )
            deleted_cnt += len(dup_ids)

        for s in site_rows:
            sid = s["siteid"]
            platforms: List[Dict[str, Any]] = []
            infrastructure: List[Dict[str, Any]] = []
            for b in buildings_by_site.get(sid, []):
                t = b["ticker"]
                if t in _INFRA_TICKERS:
                    infrastructure.append({"buildingTicker": t, "amount": b["cnt"]})
                else:
                    platforms.append(
                        {
                            "id": f"live-{t}",
                            "buildingTicker": t,
                            "amount": b["cnt"],
                            "activeRecipes": recipes_by_site_ticker.get((sid, t), []),
                        }
                    )

            plan_data = {
                "baseData": {
                    "platforms": platforms,
                    "infrastructure": infrastructure,
                    "permitLevel": int(s["invested_permits"] or 1),
                },
                "activeNeeds": needs_by_site.get(sid, {}),
                "needsMode": "auto",
                "workforceSatisfaction": wf_sat_by_site.get(sid, {}),
                "liveStorageLuxuries": lux_stock_by_site.get(sid, {}),
                "experts": experts_by_site.get(sid, {}),
                "activeCogc": s["planet_cogc"] or "NONE",
                "faction": hq_faction,
                "usedPermits": hq_used_permits,
                "totalPermits": hq_total_permits,
                "planDefaultPricing": empire_cx_settings,
                "isLiveSync": True,
                "siteId": sid,
            }
            plan_title = f"{s['natural_id']} (Live)"

            existing_id = existing_by_site.get(sid)
            if existing_id:
                await conn.execute(
                    """
                    UPDATE base_plans
                    SET name = $2,
                        planet_id = $3,
                        planet_natural_id = $4,
                        planet_name = $5,
                        plan_data = $6::jsonb,
                        updated_at = now()
                    WHERE id = $1::uuid
                    """,
                    existing_id,
                    plan_title,
                    s["planet_id"],
                    s["natural_id"],
                    s["planet_name"],
                    plan_data,
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO base_plans (
                        empire_id, owner_accountid, name, description,
                        planet_id, planet_natural_id, planet_name,
                        is_public, version, plan_data, last_saved_by
                    )
                    VALUES ($1::uuid, $2::uuid, $3, NULL, $4, $5, $6, false, 1, $7::jsonb, $2::uuid)
                    """,
                    empire_id,
                    accountid,
                    plan_title,
                    s["planet_id"],
                    s["natural_id"],
                    s["planet_name"],
                    plan_data,
                )
            synced += 1

    return {"synced": synced, "deleted": deleted_cnt}


async def repo_get_empire_chain_external_flows(
    conn,
    empire_id: str,
    requesting_accountid: str,
    days: int = 30,
    include_members: bool = False,
) -> Dict[str, Any]:
    """Read-only snapshot of CX orders/trades, contracts, storage totals, and material meta for an empire chain graph."""
    raw_days = int(days) if days is not None else 30
    is_all_time = raw_days <= 0
    safe_days = 0 if is_all_time else max(1, min(3650, raw_days))

    if include_members:
        user_rows = await conn.fetch(
            """
            SELECT DISTINCT
                u.accountid::text AS accountid,
                u.userdataid,
                COALESCE(ud.displayname, u.displayname, u.username, 'Player') AS displayname,
                cd.companycode
            FROM users u
            LEFT JOIN users_data ud ON ud.userid = u.userdataid
            LEFT JOIN company_data cd ON cd.userdataid = u.userdataid
            WHERE u.userdataid IS NOT NULL
              AND (
                  u.accountid = $2::uuid
                  OR u.accountid IN (SELECT owner_accountid FROM empires WHERE id = $1::uuid)
                  OR u.accountid IN (SELECT accountid FROM empire_members WHERE empire_id = $1::uuid)
              )
            """,
            empire_id,
            requesting_accountid,
        )
    else:
        user_rows = await conn.fetch(
            """
            SELECT DISTINCT
                u.accountid::text AS accountid,
                u.userdataid,
                COALESCE(ud.displayname, u.displayname, u.username, 'Player') AS displayname,
                cd.companycode
            FROM users u
            LEFT JOIN users_data ud ON ud.userid = u.userdataid
            LEFT JOIN company_data cd ON cd.userdataid = u.userdataid
            WHERE u.accountid = $1::uuid
              AND u.userdataid IS NOT NULL
            """,
            requesting_accountid,
        )

    scope_users: List[Dict[str, Any]] = []
    userdata_ids: List[str] = []
    user_meta: Dict[str, Dict[str, Any]] = {}
    for ur in user_rows:
        uid = str(ur["userdataid"])
        userdata_ids.append(uid)
        meta = {
            "accountid": ur["accountid"],
            "displayname": ur["displayname"],
            "companycode": ur["companycode"] or "",
        }
        user_meta[uid] = meta
        scope_users.append(meta)

    if not userdata_ids:
        return {
            "schemaVersion": 1,
            "empireId": empire_id,
            "days": safe_days,
            "isAllTime": is_all_time,
            "effectiveDays": 30,
            "generatedAt": datetime.utcnow().isoformat() + "Z",
            "scopeUsers": [],
            "cx": {"openOrders": [], "recentTrades": []},
            "contracts": [],
            "storageTotals": [],
            "materialMeta": {},
        }

    # 1. Open CX trade orders
    open_order_rows = await conn.fetch(
        """
        SELECT
            o.orderid,
            o.userid,
            COALESCE(ce.code, o.exchangeid, 'CX') AS exchange,
            UPPER(COALESCE(m.ticker, o.materialid)) AS ticker,
            CASE
                WHEN UPPER(o.type) IN ('SELL', 'SELLING') THEN 'SELL'
                WHEN UPPER(o.type) IN ('BUY', 'BUYING') THEN 'BUY'
                ELSE UPPER(COALESCE(o.type, 'OTHER'))
            END AS side,
            COALESCE(o.amount, 0)::float AS amount,
            COALESCE(o.initialamount, o.amount, 0)::float AS initial_amount,
            COALESCE(o.limitamount, 0)::float AS limit_amount,
            COALESCE(o.limitcurrency, 'ICA') AS currency,
            COALESCE(o.status, 'OPEN') AS status,
            o.created
        FROM comex_trade_orders o
        LEFT JOIN materials m ON m.materialid = o.materialid
        LEFT JOIN commodity_exchanges ce ON ce.id = o.exchangeid
        WHERE o.userid = ANY($1::text[])
          AND UPPER(COALESCE(o.status, '')) IN ('PLACED', 'PARTIALLY_FILLED', 'OPEN')
          AND UPPER(COALESCE(o.type, '')) IN ('BUY', 'BUYING', 'SELL', 'SELLING')
        ORDER BY o.created DESC NULLS LAST
        LIMIT 300
        """,
        userdata_ids,
    )

    open_orders = []
    tickers_seen = set()
    for r in open_order_rows:
        tkr = r["ticker"]
        if tkr:
            tickers_seen.add(tkr)
        um = user_meta.get(str(r["userid"]), {})
        open_orders.append(
            {
                "orderId": r["orderid"],
                "ownerName": um.get("displayname", "Player"),
                "companyCode": um.get("companycode", ""),
                "exchange": r["exchange"],
                "ticker": tkr,
                "side": r["side"],
                "amount": round(float(r["amount"] or 0), 2),
                "initialAmount": round(float(r["initial_amount"] or 0), 2),
                "limitAmount": round(float(r["limit_amount"] or 0), 4),
                "currency": r["currency"],
                "status": r["status"],
                "created": r["created"].isoformat() if isinstance(r["created"], datetime) else None,
            }
        )

    # 2. Recent CX filled trades aggregated per (exchange, ticker, side, currency)
    trade_rows = await conn.fetch(
        """
        SELECT
            COALESCE(ce.code, o.exchangeid, 'CX') AS exchange,
            UPPER(COALESCE(m.ticker, o.materialid)) AS ticker,
            CASE
                WHEN UPPER(o.type) IN ('SELL', 'SELLING') THEN 'SELL'
                WHEN UPPER(o.type) IN ('BUY', 'BUYING') THEN 'BUY'
                ELSE 'OTHER'
            END AS side,
            COALESCE(t.pricecurrency, o.limitcurrency, 'ICA') AS currency,
            SUM(COALESCE(t.amount, 0))::float AS total_qty,
            SUM(COALESCE(t.amount, 0) * COALESCE(t.priceamount, 0))::float AS total_value,
            COUNT(*)::int AS trade_count,
            MAX(t.tradetime) AS last_trade_at
        FROM comex_trade_orders_trades t
        JOIN comex_trade_orders o ON o.orderid = t.orderid
        LEFT JOIN materials m ON m.materialid = o.materialid
        LEFT JOIN commodity_exchanges ce ON ce.id = o.exchangeid
        WHERE o.userid = ANY($1::text[])
          AND UPPER(COALESCE(o.type, '')) IN ('BUY', 'BUYING', 'SELL', 'SELLING')
          AND ($2::int = 0 OR t.tradetime >= NOW() - make_interval(days => $2::int))
        GROUP BY 1, 2, 3, 4
        ORDER BY total_value DESC NULLS LAST
        LIMIT 300
        """,
        userdata_ids,
        safe_days,
    )

    if is_all_time:
        min_trade_dt = await conn.fetchval(
            """
            SELECT MIN(t.tradetime)
            FROM comex_trade_orders_trades t
            JOIN comex_trade_orders o ON o.orderid = t.orderid
            WHERE o.userid = ANY($1::text[])
              AND UPPER(COALESCE(o.type, '')) IN ('BUY', 'BUYING', 'SELL', 'SELLING')
            """,
            userdata_ids,
        )
        if isinstance(min_trade_dt, datetime):
            now_cmp = datetime.now(min_trade_dt.tzinfo) if min_trade_dt.tzinfo else datetime.utcnow()
            effective_days = max(1, int(round((now_cmp - min_trade_dt).total_seconds() / 86400.0)))
        else:
            effective_days = 30
    else:
        effective_days = safe_days

    recent_trades = []
    for r in trade_rows:
        tkr = r["ticker"]
        if tkr:
            tickers_seen.add(tkr)
        total_qty = float(r["total_qty"] or 0)
        total_val = float(r["total_value"] or 0)
        recent_trades.append(
            {
                "exchange": r["exchange"],
                "ticker": tkr,
                "side": r["side"],
                "currency": r["currency"],
                "totalQty": round(total_qty, 2),
                "dailyAvgQty": round(total_qty / effective_days, 2),
                "avgPrice": round(total_val / total_qty, 4) if total_qty > 0 else 0.0,
                "totalValue": round(total_val, 2),
                "tradeCount": int(r["trade_count"] or 0),
                "lastTradeAt": r["last_trade_at"].isoformat() if isinstance(r["last_trade_at"], datetime) else None,
            }
        )

    # 3. Active & recent material trade contracts grouped with counterparty name/code
    contract_rows = await conn.fetch(
        """
        WITH ContractPayments AS (
            SELECT
                cc.contractid,
                cc.contractparty,
                SUM(COALESCE(cc.amountmoney, 0))::float AS total_payment,
                MAX(cc.currencymoney) AS currency
            FROM contract_conditions cc
            WHERE cc.type = 'PAYMENT'
              AND cc.amountmoney IS NOT NULL
            GROUP BY cc.contractid, cc.contractparty
        ),
        ContractMatCounts AS (
            SELECT
                cc.contractid,
                cc.contractparty,
                COUNT(DISTINCT cm.materialid)::int AS mat_count
            FROM contract_conditions cc
            JOIN contract_materials cm
              ON cm.contractconditionid = cc.id
             AND cm.contractparty = cc.contractparty
            WHERE cc.type IN ('PROVISION_SHIPMENT', 'DELIVERY', 'PROVISION', 'COMEX_PURCHASE_PICKUP', 'PICKUP_SHIPMENT')
            GROUP BY cc.contractid, cc.contractparty
        )
        SELECT
            c.id AS contract_id,
            c.localid,
            c.name,
            c.userid,
            COALESCE(NULLIF(TRIM(c.partnername), ''), NULLIF(TRIM(c.partnercode), ''), 'Unknown Partner') AS partner_name,
            COALESCE(NULLIF(TRIM(c.partnercode), ''), '') AS partner_code,
            c.status AS contract_status,
            c.date AS contract_date,
            c.duedate,
            CASE
                WHEN cc.type IN ('PROVISION_SHIPMENT', 'DELIVERY', 'PROVISION') AND cc.party = c.party THEN 'SELL'
                WHEN cc.type IN ('PROVISION_SHIPMENT', 'DELIVERY', 'PROVISION') AND cc.party != c.party THEN 'BUY'
                WHEN cc.type IN ('COMEX_PURCHASE_PICKUP', 'PICKUP_SHIPMENT') THEN 'BUY'
                ELSE 'OTHER'
            END AS direction,
            UPPER(COALESCE(m.ticker, cm.materialid)) AS ticker,
            SUM(COALESCE(cm.amount, 0))::float AS amount,
            SUM(COALESCE(cm.pickedupamount, 0))::float AS picked_up_amount,
            COALESCE(cp.total_payment, 0)::float AS total_payment,
            COALESCE(cp.currency, 'ICA') AS currency,
            COALESCE(cmc.mat_count, 1)::int AS mat_count
        FROM contracts c
        JOIN contract_conditions cc
          ON cc.contractid = c.id
         AND cc.contractparty = c.party
        JOIN contract_materials cm
          ON cm.contractconditionid = cc.id
         AND cm.contractparty = cc.contractparty
        LEFT JOIN materials m ON m.materialid = cm.materialid
        LEFT JOIN ContractPayments cp
          ON cp.contractid = c.id AND cp.contractparty = c.party
        LEFT JOIN ContractMatCounts cmc
          ON cmc.contractid = c.id AND cmc.contractparty = c.party
        WHERE c.userid = ANY($1::text[])
          AND cc.type IN ('PROVISION_SHIPMENT', 'DELIVERY', 'PROVISION', 'COMEX_PURCHASE_PICKUP', 'PICKUP_SHIPMENT')
          AND (
              UPPER(c.status) IN ('OPEN', 'CLOSED', 'PARTIALLY_FULFILLED')
              OR (UPPER(c.status) = 'FULFILLED' AND ($2::int = 0 OR c.date >= NOW() - make_interval(days => $2::int)))
          )
        GROUP BY
            c.id, c.localid, c.name, c.userid, c.partnername, c.partnercode,
            c.status, c.date, c.duedate, direction,
            UPPER(COALESCE(m.ticker, cm.materialid)),
            cp.total_payment, cp.currency, cmc.mat_count
        ORDER BY c.date DESC NULLS LAST
        LIMIT 400
        """,
        userdata_ids,
        safe_days,
    )

    contracts_out = []
    for r in contract_rows:
        direction = r["direction"]
        if direction not in ("BUY", "SELL"):
            continue
        tkr = r["ticker"]
        if tkr:
            tickers_seen.add(tkr)
        um = user_meta.get(str(r["userid"]), {})
        amount = float(r["amount"] or 0)
        picked = float(r["picked_up_amount"] or 0)
        remaining = max(0.0, amount - picked)
        status_upper = str(r["contract_status"] or "").upper()
        is_active = status_upper in ("OPEN", "CLOSED", "PARTIALLY_FULFILLED")
        is_fulfilled = status_upper == "FULFILLED"

        c_date = r["contract_date"]
        due_date = r["duedate"]
        if isinstance(c_date, datetime) and isinstance(due_date, datetime) and due_date > c_date:
            term_days = max(1, int(round((due_date - c_date).total_seconds() / 86400.0)))
        else:
            term_days = 7

        # Estimate daily rate (active contracts over term; fulfilled contracts amortized over effective window)
        denom_days = max(1, term_days) if is_active else max(1, effective_days)
        daily_rate = amount / denom_days

        total_payment = float(r["total_payment"] or 0)
        mat_count = int(r["mat_count"] or 1)
        unit_price = (total_payment / amount) if (mat_count == 1 and amount > 0 and total_payment > 0) else None

        contracts_out.append(
            {
                "contractId": str(r["contract_id"]),
                "localId": r["localid"] or "",
                "name": r["name"] or "",
                "ownerName": um.get("displayname", "Player"),
                "companyCode": um.get("companycode", ""),
                "partnerName": r["partner_name"],
                "partnerCode": r["partner_code"],
                "direction": direction,
                "status": status_upper,
                "ticker": tkr,
                "amount": round(amount, 2),
                "pickedUpAmount": round(picked, 2),
                "remainingAmount": round(remaining, 2),
                "dailyRate": round(daily_rate, 2),
                "unitPrice": round(unit_price, 4) if unit_price is not None else None,
                "currency": r["currency"],
                "termDays": term_days,
                "dueDate": due_date.isoformat() if isinstance(due_date, datetime) else None,
                "isActive": is_active,
                "isFulfilled": is_fulfilled,
            }
        )

    # 4. Physical storage totals across bases & warehouses (excludes ships & fuel stores)
    storage_rows = await conn.fetch(
        """
        SELECT
            UPPER(COALESCE(m.ticker, si.materialid)) AS ticker,
            SUM(COALESCE(si.quantity, 0))::float AS quantity,
            COUNT(DISTINCT s.storageid)::int AS store_count,
            SUM(COALESCE(si.totalvolume, 0))::float AS total_volume,
            SUM(COALESCE(si.totalweight, 0))::float AS total_weight
        FROM storages s
        JOIN storage_items si ON si.storageid = s.storageid
        LEFT JOIN materials m ON m.materialid = si.materialid
        WHERE s.userid = ANY($1::text[])
          AND UPPER(COALESCE(s.type, '')) NOT IN ('SHIP_STORE', 'STL_FUEL_STORE', 'FTL_FUEL_STORE')
          AND COALESCE(si.quantity, 0) > 0
        GROUP BY 1
        ORDER BY quantity DESC
        LIMIT 500
        """,
        userdata_ids,
    )

    storage_totals = []
    for r in storage_rows:
        tkr = r["ticker"]
        if tkr:
            tickers_seen.add(tkr)
        storage_totals.append(
            {
                "ticker": tkr,
                "quantity": round(float(r["quantity"] or 0), 2),
                "storeCount": int(r["store_count"] or 0),
                "totalVolume": round(float(r["total_volume"] or 0), 2),
                "totalWeight": round(float(r["total_weight"] or 0), 2),
            }
        )

    # 5. Material metadata for colors & freight math
    material_meta: Dict[str, Dict[str, Any]] = {}
    if tickers_seen:
        meta_rows = await conn.fetch(
            """
            SELECT
                UPPER(ticker) AS ticker,
                COALESCE(category, '') AS category,
                COALESCE(name, ticker) AS name,
                COALESCE(weight, 0.5)::float AS weight,
                COALESCE(volume, 0.5)::float AS volume
            FROM materials
            WHERE UPPER(ticker) = ANY($1::text[])
            """,
            sorted(tickers_seen),
        )
        for mr in meta_rows:
            material_meta[mr["ticker"]] = {
                "category": mr["category"],
                "name": mr["name"],
                "weight": float(mr["weight"] or 0.5),
                "volume": float(mr["volume"] or 0.5),
            }

    return {
        "schemaVersion": 1,
        "empireId": empire_id,
        "days": safe_days,
        "isAllTime": is_all_time,
        "effectiveDays": effective_days,
        "generatedAt": datetime.utcnow().isoformat() + "Z",
        "scopeUsers": scope_users,
        "cx": {
            "openOrders": open_orders,
            "recentTrades": recent_trades,
        },
        "contracts": contracts_out,
        "storageTotals": storage_totals,
        "materialMeta": material_meta,
    }
