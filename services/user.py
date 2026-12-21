from fastapi import HTTPException

from models.user import UserSettingsUpdate

_prunplanner_column_ensured = False


async def ensure_prunplanner_apikey_column(conn):
    global _prunplanner_column_ensured
    if _prunplanner_column_ensured:
        return
    await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS prunplannerapikey TEXT;")
    _prunplanner_column_ensured = True


async def get_user_settings(db, user_id: str):
    async with db.pool.acquire() as conn:
        await ensure_prunplanner_apikey_column(conn)
        query = """
            SELECT u.username, COALESCE(ud.displayname, u.displayname) AS displayname, 
                   cd.companyname, cd.companycode, u.isverified, u.is_synchronized, 
                   u.fioapikey, u.prunplannerapikey
            FROM users u
            LEFT JOIN users_data ud ON ud.userid = u.userdataid
            LEFT JOIN company_data cd ON cd.userdataid = ud.userid
            WHERE u.accountid = $1
        """
        user = await conn.fetchrow(query, user_id)
        if not user:
            raise HTTPException(status_code=404, detail="User not found")

        return {
            "username": user["username"],
            "displayName": user.get("displayname"),
            "companyName": user.get("companyname"),
            "companyCode": user.get("companycode"),
            "isVerified": user["isverified"],
            "isSynchronized": user["is_synchronized"],
            "fioApiKey": user.get("fioapikey"),
            "prunplannerApiKey": user.get("prunplannerapikey"),
        }


async def update_user_settings(db, user_id: str, update: UserSettingsUpdate):
    async with db.pool.acquire() as conn:
        await ensure_prunplanner_apikey_column(conn)
        async with conn.transaction():
            # Fetch existing user
            existing = await conn.fetchrow("SELECT is_synchronized FROM users WHERE accountid = $1", user_id)
            if not existing:
                raise HTTPException(status_code=404, detail="User not found")

            # Update fioapikey and prunplannerapikey (empty string clears the key cleanly)
            fio_val = None if update.fioApiKey is None else (update.fioApiKey.strip() or None)
            prun_val = None if update.prunplannerApiKey is None else (update.prunplannerApiKey.strip() or None)
            if update.fioApiKey is not None:
                await conn.execute(
                    "UPDATE users SET fioapikey = $2 WHERE accountid = $1",
                    user_id,
                    fio_val,
                )
            if update.prunplannerApiKey is not None:
                await conn.execute(
                    "UPDATE users SET prunplannerapikey = $2 WHERE accountid = $1",
                    user_id,
                    prun_val,
                )

            # Optionally update displayName if not synchronized
            if update.displayName and not existing["is_synchronized"]:
                await conn.execute(
                    """
                    UPDATE users
                    SET displayname = $1
                    WHERE accountid = $2
                    """,
                    update.displayName,
                    user_id,
                )
