# Scénář `countries` — ekonomické ukazatele států

Vstupem je [Country-data.csv](Country-data.csv) (167 států, 10 sloupců, bez prázdných hodnot).

## `pipeline.yaml` — Agregace podle příjmových skupin (s pluginem)

```bash
.venv/bin/python -m datapipe examples/countries/pipeline.yaml
```

- **Co se děje:** Přetypuje číselné sloupce (`to_int`, `to_float`), přes `calculate` dopočítá obchodní bilanci (`exports - imports`) a výdaje na zdravotnictví na obyvatele (`gdpp * health / 100`). Sdílený plugin `classify_income_tier` ([../common/plugins/classify_income_tier.py](../common/plugins/classify_income_tier.py)) zařadí státy podle `gdpp` do skupin `Low`, `Lower-Middle`, `Upper-Middle` a `High`. Poté `group` + `aggregate` spočítají průměry za každou skupinu a `sort` je seřadí podle `avg_gdpp` sestupně.
- **Výsledek (`result.json`):** `written=4 skipped=0` — od skupiny `High` (30 zemí, průměrný věk dožití 80,3 let, dětská úmrtnost 5,2) po `Low` (49 zemí, 61,0 let, dětská úmrtnost 84,0).

## `pipeline_deflation.yaml` — Výběr států v deflaci (čistě vestavěné kroky)

```bash
.venv/bin/python -m datapipe examples/countries/pipeline_deflation.yaml
```

- **Co se děje:** Přetypuje `inflation`, `gdpp` a `life_expec`, krokem `filter` (`inflation lt 0`) vybere pouze státy se zápornou inflací, zúží tabulku přes `select` a seřadí vzestupně podle inflace do CSV.
- **Výsledek (`result_deflation.csv`):** `written=8 skipped=0` — 8 států v deflaci od `Seychelles` (`-4.21`) po `Singapore` (`-0.046`), včetně `Czech Republic` (`-1.43`).
