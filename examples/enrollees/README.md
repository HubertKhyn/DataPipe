# Scénář `enrollees` — ukázkové pipeline nad větším CSV datasetem

Tento adresář obsahuje ukázkové pipeline pro `datapipe` nad reálným datasetem uchazečů o práci (`enrollees.csv`, 19 158 datových řádků, 13 sloupců, ~1,8 MB). Dataset obsahuje chybějící hodnoty (prázdné buňky CSV, které `CsvSource` převádí na `None`), což umožňuje demonstrovat rozdíl mezi předběžným filtrováním (`is_not_null`), režimem `skip`, režimem `strict` i vlastním pluginem.

## Struktura složky

- `enrollees.csv` — vstupní dataset (19 158 záznamů, 123 unikátních měst).
- `pipeline.yaml` — analyticko-agregační pipeline používající pouze vestavěné kroky (`mode: strict`) → výstup `result.json`.
- `pipeline_plugin_skip.yaml` — kategorizace uchazečů pomocí pluginu v režimu `mode: skip` → výstup `result_categories_skip.json`.
- `pipeline_plugin_strict.yaml` — stejná pipeline jako `pipeline_plugin_skip.yaml`, ale v režimu `mode: strict` (negativní ukázka selhání na neúplných datech) → cílový soubor `result_categories_strict.json` nevznikne.
- `plugins/experience_category.py` — vlastní plugin `@register("categorize_experience")`, který převádí číselnou praxi (`experience`) na textovou kategorii.

---

## 1. `pipeline.yaml` — Top 10 měst podle indexu rozvoje (čistě vestavěné kroky)

### Spuštění

```bash
.venv/bin/python -m datapipe examples/enrollees/pipeline.yaml
```

### Průběh kroků

1. `filter` (`is_not_null`) odstraní řádky s chybějícími hodnotami ve sloupcích `city_development_index`, `training_hours` a `experience`, aby běh v `mode: strict` nespadl na `None`.
2. `select` zúží záznamy na sloupce `city`, `city_development_index`, `experience`, `training_hours`, `target`.
3. `map` přetypuje `experience` na `int` (`to_int`) a `city_development_index`, `training_hours`, `target` na `float` (`to_float`, protože `target` má hodnoty `0.0` / `1.0`).
4. `calculate` vytvoří sloupec `target_pct` výrazem `target * 100`.
5. `group` (`by: city`) + `aggregate` spočítají pro každé město:
   - `enrollees` (`count`)
   - `cdi` (`max` z `city_development_index` — každé město v datasetu má konstantní CDI; použití `max` eliminuje drobný IEEE 754 šum z opakovaného sčítání v `average`, který by jinak narušil sekundární řazení podle `enrollees`)
   - `avg_experience` (`average`)
   - `avg_training_hours` (`average`)
   - `job_change_pct` (`average` z `target_pct`)
6. `filter` (`enrollees >= 50`) odfiltruje malá města s nedostatečným vzorkem.
7. `sort` seřadí sestupně podle `[cdi, enrollees]` a `limit` ponechá prvních 10 měst.

### Výsledek (`result.json`)

- **Stdout:** `OK output=.../examples/enrollees/result.json written=10 skipped=0`
- **Návratový kód:** `0`

| Pořadí | `city` | `enrollees` | `cdi` | `avg_experience` | `avg_training_hours` | `job_change_pct` |
|---:|---|---:|---:|---:|---:|---:|
| 1 | `city_98` | 74 | 0.949 | 12.85 | 75.27 | 9.46 % |
| 2 | `city_75` | 279 | 0.939 | 12.73 | 64.06 | 8.96 % |
| 3 | `city_28` | 177 | 0.939 | 10.41 | 62.50 | 7.91 % |
| 4 | `city_114` | 1240 | 0.926 | 11.70 | 60.89 | 9.92 % |
| 5 | `city_97` | 95 | 0.925 | 12.23 | 70.65 | 7.37 % |
| 6 | `city_89` | 64 | 0.925 | 8.84 | 76.80 | 25.00 % |
| 7 | `city_104` | 281 | 0.924 | 11.35 | 64.68 | 9.25 % |
| 8 | `city_83` | 128 | 0.923 | 10.90 | 73.40 | 16.41 % |
| 9 | `city_103` | 4088 | 0.920 | 11.76 | 65.79 | 21.55 % |
| 10 | `city_160` | 793 | 0.920 | 11.02 | 67.63 | 24.59 % |

---

## 2. `pipeline_plugin_skip.yaml` — Kategorizace praxe pomocí pluginu (`mode: skip`)

### Spuštění

```bash
.venv/bin/python -m datapipe examples/enrollees/pipeline_plugin_skip.yaml
```

### Průběh kroků

1. Načte pluginy z `plugins_dir: plugins` ([plugins/experience_category.py](plugins/experience_category.py)).
2. `select` vybere `enrollee_id`, `city`, `experience`, `training_hours`, `target`.
3. `map` převede `experience` (`to_int`), `training_hours` (`to_float`) a `target` (`to_float`) **bez předchozího filtru `is_not_null`**. Neúplné řádky tak v režimu `skip` zachytí `DataError` a přeskočí je.
4. `calculate` spočítá `target_pct: target * 100`.
5. Vlastní plugin `categorize_experience` přiřadí novému sloupci `experience_category` textovou úroveň podle let praxe:
   - `0–2` roky: `Začátečník`
   - `3–7` let: `Mírně pokročilý`
   - `8–15` let: `Pokročilý`
   - `16+` let: `Expert`
6. `group` (`by: experience_category`) + `aggregate` spočítají počty uchazečů, průměrnou praxi, průměrné hodiny školení a podíl zájemců o změnu práce (`job_change_pct`).
7. `sort` seřadí skupiny sestupně podle `enrollees`.

### Výsledek (`result_categories_skip.json`)

- **Stdout:** `OK output=.../examples/enrollees/result_categories_skip.json written=4 skipped=828`
- **Stderr:** 828 řádků `SKIP ... reason=null_value` a souhrn `SKIPPED total=828 by_step=2:map:65,3:map:763` (65 řádků přeskočeno kvůli chybějící `experience`, dalších 763 řádků kvůli chybějícím `training_hours`; celkem zpracováno 18 330 platných záznamů).
- **Návratový kód:** `0`

| `experience_category` | `enrollees` | `avg_experience` | `avg_training_hours` | `job_change_pct` |
|---|---:|---:|---:|---:|
| `Mírně pokročilý` | 6172 | 4.87 | 65.70 | 30.99 % |
| `Pokročilý` | 5353 | 11.09 | 65.64 | 20.77 % |
| `Expert` | 4691 | 19.20 | 64.64 | 15.56 % |
| `Začátečník` | 2114 | 1.29 | 63.58 | 38.41 % |

---

## 3. `pipeline_plugin_strict.yaml` — Demonstrace selhání v režimu `mode: strict`

### Spuštění

```bash
.venv/bin/python -m datapipe examples/enrollees/pipeline_plugin_strict.yaml
```

### Průběh a výsledek

Pipeline má totožné kroky jako `pipeline_plugin_skip.yaml`, pouze používá `mode: strict`. Protože před `map` nefiltruje `is_not_null`, zastaví se na prvním neúplném záznamu v `enrollees.csv` (řádek `37`, kde chybí hodnota `training_hours`):

- **Stderr:** `ERROR DataError: Cannot apply 'to_float' to null value`
- **Návratový kód:** `1`
- **Výstup:** soubor `result_categories_strict.json` se nevytvoří (ani případný existující soubor se nepřepíše).
