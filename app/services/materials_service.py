from collections import defaultdict

from app.schemas.internal_planner import InputRecipeDTO, InternalMaterialDTO, RecipeIODTO


class MaterialsService:
    def __init__(self, repository):
        self.repo = repository

    async def get_planner_materials(self) -> list[InternalMaterialDTO]:
        materials_raw = await self.repo.get_all_materials() or []
        processes_raw = await self.repo.get_all_processes() or []
        io_raw = await self.repo.get_all_process_io() or []

        processes_map = {}
        for p in processes_raw:
            pid = str(p['processid'])
            processes_map[pid] = {
                "processid": pid,
                "name": f"Process {pid[:6]}",
                "durationmillis": p['durationmillis'] or 1000,
                "madeIn": p['madein_ticker'],
                "inputs": [],
                "outputs": []
            }

        for io in io_raw:
            pid = str(io['processid'])
            if pid in processes_map:
                io_obj = RecipeIODTO(ticker=io['ticker'], amount=float(io['amount']))
                if str(io['iotype']).upper() == 'INPUT':
                    processes_map[pid]['inputs'].append(io_obj)
                elif str(io['iotype']).upper() == 'OUTPUT':
                    processes_map[pid]['outputs'].append(io_obj)

        material_input_recipes = defaultdict(list)
        material_seen_recipe_ids = defaultdict(set)
        material_required_for = defaultdict(list)
        material_primary_building = {}

        for pid, proc in processes_map.items():
            primary_out = proc['outputs'][0].ticker if proc['outputs'] else "Unknown"
            proc['name'] = f"Make {primary_out}"

            recipe_dto = InputRecipeDTO(**proc)

            for out in proc['outputs']:
                ticker = out.ticker
                if pid not in material_seen_recipe_ids[ticker]:
                    material_seen_recipe_ids[ticker].add(pid)
                    material_input_recipes[ticker].append(recipe_dto)
                if ticker not in material_primary_building:
                    material_primary_building[ticker] = proc['madeIn']

            for inp in proc['inputs']:
                ticker = inp.ticker
                material_required_for[ticker].append(pid)

        dtos = []
        for m in materials_raw:
            ticker = m['ticker']
            is_resource = bool(m['resource'])

            if not ticker:
                continue

            recipes = list(material_input_recipes.get(ticker, []))

            # --- SYNTHETIC EXTRACTION RECIPE FOR ALL EXTRACTABLE RESOURCES ---
            # Include dual-source resources (e.g. SIO) that also have manufacturing recipes.
            has_ext_recipe = any(
                (r.madeIn or "").upper() in ("EXT", "RIG", "COL")
                for r in recipes
            )
            if is_resource and not has_ext_recipe:

                # Determine the building type based on material category and base runtime
                cat = (m.get('category') or "").upper()
                bldg = "EXT" # Default solid extractor
                dur_ms = 43200000 # 12.0 hours
                if "LIQUID" in cat:
                    bldg = "RIG"
                    dur_ms = 17280000 # 4.8 hours
                elif "GAS" in cat:
                    bldg = "COL"
                    dur_ms = 21600000 # 6.0 hours

                if ticker not in material_primary_building:
                    material_primary_building[ticker] = bldg

                synthetic_recipe = InputRecipeDTO(
                    processid=f"ext-{ticker}",
                    name=f"Extract {m['name'] or ticker}",
                    durationmillis=dur_ms,
                    madeIn=bldg,
                    inputs=[],
                    outputs=[RecipeIODTO(ticker=ticker, amount=1.0)]
                )
                recipes.append(synthetic_recipe)

            dtos.append(InternalMaterialDTO(
                ticker=ticker,
                name=m['name'] or ticker,
                resource=is_resource,
                category=m.get('category'),
                inputRecipes=recipes,
                requiredFor=material_required_for.get(ticker, []),
                production_building=material_primary_building.get(ticker)
            ))

        return dtos
