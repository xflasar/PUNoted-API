# tasks.py
import asyncio
import inspect
import json
import logging
import time
from typing import Any, Dict, List

from cachetools import TTLCache

import converters as data_converter
import db_message_handlers.accounting_currency_balance_data
import db_message_handlers.accounting_data
import db_message_handlers.cash_bookings_data



import db_message_handlers.commodity_exchanges
import db_message_handlers.company_data
import db_message_handlers.contracts_data
import db_message_handlers.corporation_data
import db_message_handlers.corporation_shareholder_holdings
import db_message_handlers.cx_broker_data
import db_message_handlers.cx_data_order_added
import db_message_handlers.cx_data_order_removed
import db_message_handlers.cx_data_order_updated
import db_message_handlers.cx_data_orders
import db_message_handlers.gateway
import db_message_handlers.leaderboards_data
import db_message_handlers.material_categories
import db_message_handlers.material_recipes
import db_message_handlers.planet_data
import db_message_handlers.planet_government
import db_message_handlers.planet_motions
import db_message_handlers.planet_infrastructure_data
import db_message_handlers.planet_population_data
import db_message_handlers.production_line_order_added
import db_message_handlers.production_line_order_removed
import db_message_handlers.production_line_order_update
import db_message_handlers.production_lines_data
import db_message_handlers.production_line_updated
import db_message_handlers.sectors_data
import db_message_handlers.ship_data
import db_message_handlers.ship_flights_data
import db_message_handlers.site_available_reserve_population_data
import db_message_handlers.site_data
import db_message_handlers.site_experts_data
import db_message_handlers.site_platform_updated
import db_message_handlers.sites_data
import db_message_handlers.stations_data
import db_message_handlers.storage_data
import db_message_handlers.system_data
import db_message_handlers.systems_data
import db_message_handlers.user_data
import db_message_handlers.warehouse_data
import db_message_handlers.workforce_data
import db_message_handlers.workforces_updated
import db_message_handlers.world_data

import converters.blueprints
import db_message_handlers.blueprints_data
import converters.ship_routes
import db_message_handlers.ship_routes_data

logger = logging.getLogger(__name__)

processed_message_ids_cache = TTLCache(maxsize=1000, ttl=60)
_seen_unhandled_converters = set()
_seen_unhandled_messages = set()

# Dictionary to map message types to the converter functions
CONVERTER_HANDLERS = {
    "USER_DATA": data_converter.convert_users_data_table,
    "WORLD_MATERIAL_CATEGORIES": data_converter.convert_world_materials_data,
    "PLANET_DATA": data_converter.convert_planets_data,
    "planets": data_converter.convert_planets_data,
    "STORAGE_STORAGES": data_converter.convert_full_refresh_storage_data,
    "STORAGE_CHANGE": data_converter.convert_storages_data,
    "COMPANY_DATA": data_converter.convert_company_data,
    "SITE_SITES": data_converter.convert_sites_data,
    "SITE_SITE": data_converter.convert_site_data,
    "WAREHOUSE_STORAGES": data_converter.convert_warehouses_data,
    "WAREHOUSE_STORAGE": data_converter.convert_warehouse_data,
    "SHIP_SHIPS": data_converter.convert_ships_data,
    "SHIP_DATA": data_converter.convert_ships_data,
    "COMEX_TRADER_ORDERS": data_converter.convert_comex_trade_orders_data,
    "COMEX_TRADER_ORDER_ADDED": data_converter.convert_comex_trade_order_added_data,
    "COMEX_TRADER_ORDER_UPDATED": data_converter.convert_comex_trade_order_update_data,
    "COMEX_TRADER_ORDER_REMOVED": data_converter.convert_comex_trade_order_remove,
    "COMEX_BROKER_DATA": data_converter.convert_comex_broker_data,
    "COMEX_EXCHANGE_BROKER_LIST": data_converter.convert_comex_exchange_broker_list,
    "ACCOUNTING_CASH_BALANCES": data_converter.convert_user_currency_accounts_data,
    "ACCOUNTING_BOOKINGS": data_converter.convert_accounting_data,
    "ACCOUNTING_CASH_BOOKINGS": data_converter.convert_cash_bookings_data,


    "WORLD_SECTORS": data_converter.convert_sectors_data,
    "SYSTEM_STARS_DATA": data_converter.convert_systems_data,
    "POPULATION_AVAILABLE_RESERVE_WORKFORCE": data_converter.convert_site_available_population_data,
    "PRODUCTION_SITE_PRODUCTION_LINES": data_converter.convert_production_lines_data,
    "PRODUCTION_PRODUCTION_LINES": data_converter.convert_multi_site_production_lines,
    "PRODUCTION_PRODUCTION_LINE_UPDATED": data_converter.convert_single_production_line_updated,
    "stations": data_converter.convert_stations_data,
    "populations": data_converter.convert_planet_population_data,
    "populations_projects": data_converter.convert_planet_infrastructure_project,
    "systems": data_converter.convert_system_data,
    "CORPORATION_DATA": data_converter.convert_corporations_data,
    "CORPORATION_SHAREHOLDER_HOLDINGS": data_converter.convert_corporation_shareholder_holdings_data,
    "WORLD_MATERIAL_DATA": data_converter.convert_world_material_data,
    "WORLD_REACTOR_DATA": data_converter.convert_world_reactor_data,
    "PRODUCTION_ORDER_ADDED": data_converter.convert_production_line_added,
    "PRODUCTION_ORDER_REMOVED": data_converter.convert_production_line_removed,
    "PRODUCTION_ORDER_UPDATED": data_converter.convert_production_line_updated,
    "SHIP_FLIGHT_FLIGHTS": data_converter.convert_flight_records,
    "SHIP_FLIGHT_FLIGHT": data_converter.convert_flight_record,
    "SHIP_FLIGHT_FLIGHT_ENDED": data_converter.convert_flight_ended_record,
    "SITE_PLATFORM_UPDATED": data_converter.convert_site_platform_updated,
    "EXPERTS_EXPERTS": converters.sites.convert_site_experts_data,
    "WORKFORCE_WORKFORCES": data_converter.convert_workforces_data,
    "WORKFORCE_WORKFORCES_UPDATED": data_converter.convert_workforces_updated_data,
    "CONTRACTS_CONTRACTS": converters.contracts.convert_contracts_payload,
    "CONTRACTS_CONTRACT": converters.contracts.convert_contracts_payload,
    "admincenter_motion": converters.planet_motions.convert_planet_motion,
    "admincenter_motions": converters.planet_motions.convert_planet_motions,
    "admincenter_term": converters.planet_government.convert_planet_government_term,
    "admincenter_terms": converters.planet_government.convert_planet_government_terms,
    "gateways": data_converter.convert_gateway_data,
    "STORAGE_REMOVED": data_converter.convert_storage_removed,
    'commodityexchanges': data_converter.convert_commodity_exchanges_data,
    'users': data_converter.convert_public_user_data,
    'LEADERBOARD_SCORES': converters.leaderboard.convert_leaderboard_scores if hasattr(converters, 'leaderboard') else data_converter.convert_leaderboard_scores,
    "BLUEPRINT_BLUEPRINTS": converters.blueprints.convert_blueprints_data,
    "SHIPYARD_PROJECTS": data_converter.convert_shipyard_projects_payload,
    "COUNTRY_REGISTRY_COUNTRIES": data_converter.convert_country_registry_countries,
    "SHIP_ROUTES_ROUTES": converters.ship_routes.convert_ship_routes_payload,
    "SHIP_ROUTES_ROUTE": converters.ship_routes.convert_ship_routes_payload,
    "SHIP_ROUTES_ASSIGN_ROUTE": converters.ship_routes.convert_assign_route_payload,
    "SHIP_ROUTES_DELETE_ROUTE": converters.ship_routes.convert_delete_route_payload,
    "SHIP_ROUTES_EXECUTION": converters.ship_routes.convert_ship_routes_execution_payload,
    "SHIP_ROUTES_EXECUTIONS": converters.ship_routes.convert_ship_routes_execution_payload,
}


def converter_router(argument, data):
    """
    Routes an argument to the correct data converter function.
    """
    # Acknowledged messages: Handled silently (no converter needed)
    # COMEX_BROKER_PRICES & COMEX_BROKER_NEW_PRICE: Live chart candlestick intervals sent when viewing CX graphs; PUNoted calculates its own daily history snapshot.
    # COMEX_TRADER_ORDER_DELETION_TERMS: Order deletion fee preview; not needed in DB.
    # FOREX_TRADER_ORDERS & SIMULATION_DATA: Stored/processed later when forex & simulation modules are live.
    if argument in (
        "SERVER_CONNECTION_OPENED",
        "AUTH_AUTHENTICATED",
        "FOREX_TRADER_ORDERS",
        "SIMULATION_DATA",
        "COMEX_BROKER_PRICES",
        "COMEX_BROKER_NEW_PRICE",
        "COMEX_TRADER_ORDER_DELETION_TERMS",
        "SHIP_ROUTES_ADD_WAYPOINT",
        "SHIP_ROUTES_EDIT_WAYPOINT",
        "SHIP_ROUTES_REMOVE_WAYPOINT",
        "SHIP_ROUTES_ADD_STEP",
        "SHIP_ROUTES_EDIT_LOAD_STEP",
        "SHIP_ROUTES_EDIT_REFUEL_STEP",
        "SHIP_ROUTES_EDIT_WAIT_STEP",
        "SHIP_ROUTES_REMOVE_STEP",
    ):
        return []

    handler = CONVERTER_HANDLERS.get(argument)
    if handler:
        return handler(data)
    else:
        payload = data.get("payload") if isinstance(data, dict) else None
        p_keys = list(payload.keys()) if isinstance(payload, dict) else [type(payload).__name__]

        has_data = bool(payload) and (not isinstance(payload, (dict, list)) or len(payload) > 0)

        if has_data and argument not in _seen_unhandled_converters:
            _seen_unhandled_converters.add(argument)
            log_entry = {
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "missing": "CONVERTER_HANDLER",
                "messageType": argument,
                "payload_keys": p_keys,
                "raw_sample": payload if (isinstance(payload, dict) or (isinstance(payload, list) and len(payload) <= 5)) else (payload[:2] if isinstance(payload, list) else None),
            }
            try:
                with open("unhandled_converters.jsonl", "a", encoding="utf-8") as f:
                    f.write(json.dumps(log_entry, default=str) + "\n")
            except Exception as file_err:
                logger.debug(f"Could not write to unhandled_converters.jsonl: {file_err}")

        logger.info(f"ℹ️ [CATCH-ALL] No CONVERTER_HANDLER for '{argument}', payload keys: {p_keys[:8]}")
        return []



MESSAGE_HANDLERS = {
    "BLUEPRINT_BLUEPRINTS": db_message_handlers.blueprints_data.handle_blueprints_data_message,
    "USER_DATA": db_message_handlers.user_data.handle_user_data_message,
    "WORLD_MATERIAL_CATEGORIES": db_message_handlers.material_categories.handle_material_categories_message,
    "PLANET_DATA": db_message_handlers.planet_data.handle_planet_data_message,
    "planets": db_message_handlers.planet_data.handle_planet_data_message,
    "STORAGE_STORAGES": db_message_handlers.storage_data.handle_storage_data_message,
    "STORAGE_CHANGE": db_message_handlers.storage_data.handle_storage_data_message,
    "COMPANY_DATA": db_message_handlers.company_data.handle_company_data_message,
    "SITE_SITES": db_message_handlers.sites_data.handle_sites_data_message,
    "SITE_SITE": db_message_handlers.site_data.handle_site_data_message,
    "WAREHOUSE_STORAGES": db_message_handlers.warehouse_data.handle_warehouse_data_message,
    "WAREHOUSE_STORAGE": db_message_handlers.warehouse_data.handle_warehouse_data_message,
    "SHIP_SHIPS": db_message_handlers.ship_data.handle_ship_data_message,
    "SHIP_DATA": db_message_handlers.ship_data.handle_ship_data_message,
    "SHIPYARD_PROJECTS": db_message_handlers.ship_data.handle_shipyard_projects_message,
    "COMEX_TRADER_ORDERS": db_message_handlers.cx_data_orders.handle_comex_orders_data_message,
    "COMEX_TRADER_ORDER_ADDED": db_message_handlers.cx_data_order_added.handle_comex_order_added_message,
    "COMEX_TRADER_ORDER_UPDATED": db_message_handlers.cx_data_order_updated.handle_comex_order_updated_message,
    "COMEX_TRADER_ORDER_REMOVED": db_message_handlers.cx_data_order_removed.handle_comex_order_removed_message,
    "COMEX_BROKER_DATA": db_message_handlers.cx_broker_data.handle_cx_broker_data_message,
    "COMEX_EXCHANGE_BROKER_LIST": db_message_handlers.cx_broker_data.handle_cx_exchange_broker_list_message,
    "ACCOUNTING_CASH_BALANCES": db_message_handlers.accounting_currency_balance_data.handle_accounting_currency_balance_data_message,
    "ACCOUNTING_BOOKINGS": db_message_handlers.accounting_data.handle_accounting_data_message,
    "ACCOUNTING_CASH_BOOKINGS": db_message_handlers.cash_bookings_data.handle_cash_bookings_data_message,


    "WORLD_SECTORS": db_message_handlers.sectors_data.handle_sectors_message,
    "SYSTEM_STARS_DATA": db_message_handlers.systems_data.handle_systems_data,
    "POPULATION_AVAILABLE_RESERVE_WORKFORCE": db_message_handlers.site_available_reserve_population_data.handle_site_available_reserve_population_data_message,
    "PRODUCTION_SITE_PRODUCTION_LINES": db_message_handlers.production_lines_data.handle_production_lines_data_message,
    "PRODUCTION_PRODUCTION_LINES": db_message_handlers.production_lines_data.handle_multi_site_production_lines_message,
    "PRODUCTION_PRODUCTION_LINE_UPDATED": db_message_handlers.production_line_updated.handle_single_production_line_updated_message,
    "stations": db_message_handlers.stations_data.handle_stations_data_message,
    "populations": db_message_handlers.planet_population_data.handle_planet_population_data_message,
    "populations_projects": db_message_handlers.planet_infrastructure_data.handle_planet_infrastructure_project,
    "systems": db_message_handlers.system_data.handle_system_data,
    "CORPORATION_DATA": db_message_handlers.corporation_data.handle_corporation_data_message,
    "CORPORATION_SHAREHOLDER_HOLDINGS": db_message_handlers.corporation_shareholder_holdings.handle_corporation_shareholder_holdings_data_message,
    "WORLD_MATERIAL_DATA": db_message_handlers.world_data.handle_game_data_message,
    "WORLD_REACTOR_DATA": db_message_handlers.world_data.handle_game_data_message,
    "PRODUCTION_ORDER_ADDED": db_message_handlers.production_line_order_added.handle_production_line_order_add_message,
    "PRODUCTION_ORDER_REMOVED": db_message_handlers.production_line_order_removed.handle_production_line_order_remove_message,
    "PRODUCTION_ORDER_UPDATED": db_message_handlers.production_line_order_update.handle_production_line_order_update_message,
    "SHIP_FLIGHT_FLIGHTS": db_message_handlers.ship_flights_data.handle_ship_flights_data_message,
    "SHIP_FLIGHT_FLIGHT": db_message_handlers.ship_flights_data.handle_ship_flights_data_message,
    "SITE_PLATFORM_UPDATED": db_message_handlers.site_platform_updated.handle_site_platform_updated_message,
    "EXPERTS_EXPERTS": db_message_handlers.site_experts_data.handle_site_experts_data_message,
    "WORKFORCE_WORKFORCES": db_message_handlers.workforce_data.handle_workforce_data_message,
    "WORKFORCE_WORKFORCES_UPDATED": db_message_handlers.workforces_updated.handle_workforces_updated_message,
    "CONTRACTS_CONTRACTS": db_message_handlers.contracts_data.handle_contracts_data_message,
    "CONTRACTS_CONTRACT": db_message_handlers.contracts_data.handle_contracts_data_message,
    "admincenter_motion": db_message_handlers.planet_motions.handle_planet_motion_message,
    "admincenter_motions": db_message_handlers.planet_motions.handle_planet_motions_message,
    "admincenter_term": db_message_handlers.planet_government.handle_planet_government_term_message,
    "admincenter_terms": db_message_handlers.planet_government.handle_planet_government_terms_message,
    "gateways": db_message_handlers.gateway.handle_gateway_data_message,
    "STORAGE_REMOVED": db_message_handlers.storage_data.handle_storage_removed_message,
    'commodityexchanges': db_message_handlers.commodity_exchanges.handle_commodity_exchanges_message,
    'COUNTRY_REGISTRY_COUNTRIES': db_message_handlers.commodity_exchanges.handle_country_registry_countries_message,
    'users': db_message_handlers.user_data.handle_public_user_data_message,
    'LEADERBOARD_SCORES': db_message_handlers.leaderboards_data.handle_leaderboard_scores,
    "SHIP_ROUTES_ROUTES": db_message_handlers.ship_routes_data.handle_ship_routes_data_message,
    "SHIP_ROUTES_ROUTE": db_message_handlers.ship_routes_data.handle_ship_routes_data_message,
    "SHIP_ROUTES_ASSIGN_ROUTE": db_message_handlers.ship_routes_data.handle_ship_routes_assign_message,
    "SHIP_ROUTES_DELETE_ROUTE": db_message_handlers.ship_routes_data.handle_ship_routes_delete_message,
    "SHIP_ROUTES_EXECUTION": db_message_handlers.ship_routes_data.handle_ship_routes_execution_message,
    "SHIP_ROUTES_EXECUTIONS": db_message_handlers.ship_routes_data.handle_ship_routes_execution_message,
}


async def handle_message_data_router(db, messageType, payload) -> Any:
    """
    Routes an incoming message to the correct handler
    """
    handler = MESSAGE_HANDLERS.get(messageType)
    if handler:
        if inspect.iscoroutinefunction(handler):
            logger.debug(f"Awaiting async handler for message type: {messageType}")
            response = await handler(db, payload)
        else:
            logger.debug(f"Running synchronous handler in thread for message type: {messageType}")
            response = await asyncio.to_thread(handler, db, payload)

        if isinstance(response, tuple) and len(response) == 2:
            return response
        else:
            return response, 200
    if messageType in (
        "SERVER_CONNECTION_OPENED",
        "AUTH_AUTHENTICATED",
        "FOREX_TRADER_ORDERS",
        "SIMULATION_DATA",
        "COMEX_BROKER_PRICES",
        "COMEX_BROKER_NEW_PRICE",
        "COMEX_TRADER_ORDER_DELETION_TERMS",
        "SHIP_ROUTES_ADD_WAYPOINT",
        "SHIP_ROUTES_EDIT_WAYPOINT",
        "SHIP_ROUTES_REMOVE_WAYPOINT",
        "SHIP_ROUTES_ADD_STEP",
        "SHIP_ROUTES_EDIT_LOAD_STEP",
        "SHIP_ROUTES_EDIT_REFUEL_STEP",
        "SHIP_ROUTES_EDIT_WAIT_STEP",
        "SHIP_ROUTES_REMOVE_STEP",
    ):
        logger.debug(f"Acknowledged message: {messageType}")
        return {"success": True, "message": f"Acknowledged {messageType}"}, 200

    raw_payload = payload.get("rawPayload") if isinstance(payload, dict) else None
    keys_preview = []
    if isinstance(raw_payload, dict):
        keys_preview = list(raw_payload.keys())
    elif isinstance(raw_payload, list) and raw_payload and isinstance(raw_payload[0], dict):
        keys_preview = [f"list[{len(raw_payload)}]"] + list(raw_payload[0].keys())

    has_data = bool(raw_payload) and (not isinstance(raw_payload, (dict, list)) or len(raw_payload) > 0)

    if has_data and messageType not in _seen_unhandled_messages:
        _seen_unhandled_messages.add(messageType)
        log_entry = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "messageType": messageType,
            "userId": payload.get("userId") if isinstance(payload, dict) else None,
            "context": payload.get("context") if isinstance(payload, dict) else None,
            "payload_keys": keys_preview,
            "raw_sample": raw_payload if (isinstance(raw_payload, dict) or (isinstance(raw_payload, list) and len(raw_payload) <= 5)) else (raw_payload[:2] if isinstance(raw_payload, list) else None),
        }

        try:
            with open("unhandled_messages.jsonl", "a", encoding="utf-8") as f:
                f.write(json.dumps(log_entry, default=str) + "\n")
        except Exception as file_err:
            logger.debug(f"Could not write to unhandled_messages.jsonl: {file_err}")

    logger.warning(
        f"🔍 [CATCH-ALL UNHANDLED] No MESSAGE_HANDLER for '{messageType}' "
        f"(user: {payload.get('userId')}, context: {payload.get('context')}, keys: {keys_preview[:8]})"
    )
    return {"warning": f"Unhandled message type: {messageType}"}, 200



async def process_data_batch_task(items_to_process: List[Dict[str, Any]], user_id: str, db):
    """
    Synchronous task wrapper that runs the async logic.
    """
    timeout_duration = 120
    task_start_time = time.perf_counter()
    try:
        await asyncio.wait_for(
            _process_data_batch_coroutine(items_to_process, user_id, db),
            timeout=timeout_duration,
        )
    except asyncio.TimeoutError:
        logger.error(f"Task for user '{user_id}' timed out after {timeout_duration} seconds.")

    except Exception as e:
        logger.error(f"Task for user '{user_id}' failed with an exception: {e}", exc_info=True)
    task_end_time = time.perf_counter()
    logger.debug(f"Finished for user_id: '{user_id}' in {task_end_time - task_start_time:.2f} seconds.")
    return {"status": "completed", "total_processed": len(items_to_process)}


async def _process_data_batch_coroutine(items_to_process, user_id, db):
    for item in items_to_process:
        if "message" not in item or item["message"] is None:
            logger.warning(f"Item {item.get('id', 'N/A')}: 'message' key is missing or None. Skipping.")
            continue

        message_payload = item.get("message")

        if not isinstance(message_payload, dict):
            try:
                message_payload = json.loads(message_payload)
            except (json.JSONDecodeError, TypeError):
                logger.error(
                    f"Invalid message payload format for item {item.get('id', 'N/A')}: {message_payload}. Skipping.",
                    exc_info=True,
                )
                continue

        message_id = item.get("id")
        if message_id in processed_message_ids_cache:
            logger.debug(f"Message ID '{message_id}' already processed in this batch, skipping.")
            continue

        processed_message_ids_cache[message_id] = True

        try:
            message_type = message_payload.get("messageType")
            if message_type == "DATA_DATA":
                if (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "planets"
                    and len(message_payload["payload"]["path"]) < 3
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "stations"
                    and len(message_payload["payload"]["path"]) < 3
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "populations"
                    and len(message_payload["payload"]["path"]) < 3
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "populations"
                    and len(message_payload["payload"]["path"]) == 4
                ):
                    message_type = message_payload["payload"]["path"][0] + "_" + message_payload["payload"]["path"][2]
                    populationid = message_payload["payload"]["path"][1]
                    message_payload["payload"] = message_payload["payload"].get("body")
                    message_payload["payload"]["populationid"] = populationid
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "systems"
                    and len(message_payload["payload"]["path"]) < 3
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "gateways"
                    and len(message_payload["payload"]["path"]) < 3
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "commodityexchanges"
                    and len(message_payload["payload"]["path"]) == 1
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "admincenters"
                    and len(message_payload["payload"]["path"]) in (3, 4)
                    and message_payload["payload"]["path"][2] in ("motions", "terms")
                ):
                    admin_center_id = message_payload["payload"]["path"][1]
                    sub_path = message_payload["payload"]["path"][2]
                    path_len = len(message_payload["payload"]["path"])
                    if sub_path == "terms":
                        message_type = "admincenter_term" if path_len == 4 else "admincenter_terms"
                    else:
                        message_type = "admincenter_motion" if path_len == 4 else "admincenter_motions"

                    message_payload["payload"] = message_payload["payload"].get("body")
                    if isinstance(message_payload["payload"], dict):
                        message_payload["payload"]["adminCenterId"] = admin_center_id
                    elif isinstance(message_payload["payload"], list):
                        message_payload["payload"] = {
                            "adminCenterId": admin_center_id,
                            "motions": message_payload["payload"] if sub_path == "motions" else [],
                            "terms": message_payload["payload"] if sub_path == "terms" else [],
                        }
                elif (
                    message_payload.get("payload", {}).get("path", [])
                    and message_payload["payload"]["path"][0] == "users"
                    and len(message_payload["payload"]["path"]) == 2
                ):
                    message_type = message_payload["payload"]["path"][0]
                    message_payload["payload"] = message_payload["payload"].get("body")
                else:
                    logger.warning(
                        f"Message {message_id}: messageType is None and not a recognized special case. Skipping."
                    )
                    continue

            db_start_time = time.perf_counter()
            received_context = item.get("context") or message_payload.get("context")
            if received_context:
                logger.info(f"[DEBUG EXTENSION CONTEXT] User '{user_id}' sending message '{message_type}' in context: '{received_context}'")

            response = await handle_message_data_router(
                db,
                messageType=message_type,
                payload={
                    "userId": user_id,
                    "context": received_context,
                    "rawPayload": message_payload.get("payload"),
                    "data": converter_router(message_type, message_payload),
                },
            )

            log_message = (
                response[0].get("message", "No message")
                if isinstance(response, tuple) and response and isinstance(response[0], dict)
                else "No response info"
            )
            logger.debug(f"Processed message ID '{message_id}' for type '{message_type}' with response: {log_message}")
            db_end_time = time.perf_counter()
            logger.debug(f"Processing request took {db_end_time - db_start_time:.4f} seconds.")
        except Exception as e:
            logger.error(f"Error processing message ID '{message_id}': {e}", exc_info=True)

    if user_id and items_to_process:
        try:
            await db.execute(
                """
                UPDATE users 
                SET messages_sent_count = COALESCE(messages_sent_count, 0) + $1 
                WHERE accountid::text = $2 OR userdataid = $2;
                """,
                len(items_to_process),
                str(user_id),
            )
            logger.debug(f"Updated user '{user_id}' messages_sent_count by +{len(items_to_process)}")
        except Exception as e:
            logger.warning(f"Could not update user messages_sent_count for {user_id}: {e}")

    # EVENT-DRIVEN NOTIFICATION EVALUATION TRIGGER FOR THIS SPECIFIC USER
    try:
        from services.notification_evaluator import evaluate_user_telemetry_notifications
        await evaluate_user_telemetry_notifications(db.pool, user_id)
        logger.info(f"Event-driven notification evaluation completed for user {user_id}")
    except Exception as e:
        logger.error(f"Error executing event-driven notification evaluation for user {user_id}: {e}", exc_info=True)
