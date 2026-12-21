import uuid

from fastapi import APIRouter, HTTPException, Request

from app.db.dependencies import get_db
from repositories.planner_repo import repo_get_public_plan, repo_get_public_sector

planner_public_router = APIRouter()


@planner_public_router.get("/plans/{plan_id}")
async def get_public_plan(plan_id: str, request: Request):
    try:
        pid = str(uuid.UUID(str(plan_id)))
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid plan_id format")

    db = get_db(request)
    async with db.pool.acquire() as conn:
        plan = await repo_get_public_plan(conn, pid)
        if not plan:
            raise HTTPException(status_code=404, detail="Public plan not found or sharing is disabled")
    return {"success": True, "plan": plan}


@planner_public_router.get("/sectors/{token}")
async def get_public_sector(token: str, request: Request):
    tok = str(token or "").strip()
    if len(tok) < 8 or len(tok) > 64:
        raise HTTPException(status_code=400, detail="Invalid sector share token")

    db = get_db(request)
    async with db.pool.acquire() as conn:
        data = await repo_get_public_sector(conn, tok)
        if not data:
            raise HTTPException(status_code=404, detail="Public sector not found or sharing is disabled")
    return {"success": True, **data}
