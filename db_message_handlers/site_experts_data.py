import logging
from typing import Any, Dict, List

from helpers.db import _upsert_records

logger = logging.getLogger(__name__)


async def handle_site_experts_data_message(db, raw_payload: Dict[str, Any]) -> Dict[str, Any]:
    """Handles EXPERTS_EXPERTS batch message by upserting rows into site_experts."""
    records: List[Dict[str, Any]] = (
        raw_payload.get("data", []) if isinstance(raw_payload, dict) else []
    )
    if not isinstance(records, list) or not records:
        return {"success": True, "inserted": 0}

    try:
        async with db.pool.acquire() as con:
            async with con.transaction():
                await _upsert_records(con, "site_experts", records, ["id"])
        return {"success": True, "upserted": len(records)}
    except Exception as e:
        logger.error(f"Failed to upsert site_experts: {e}", exc_info=True)
        return {"success": False, "message": str(e)}
