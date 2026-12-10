# Scénář `diabetes` — klinická data a čištění nulových měření

Vstupem je [diabetes2.csv](diabetes2.csv) (768 pacientek, 9 sloupců). V CSV nejsou prázdné buňky `null`, ale chybějící lékařská měření jsou zakódována jako `0` (`Glucose`, `BloodPressure`, `BMI` nemohou být fyziologicky nulové).

## `pipeline.yaml` — WHO kategorie BMI a podíl diabetu (`mode: skip`)

```bash
.venv/bin/python -m datapipe examples/diabetes/pipeline.yaml
```

- **Co se děje:**
  1. `map` přetypuje `Pregnancies`, `Glucose`, `BloodPressure`, `Age`, `Outcome` (`to_int`) a `BMI` (`to_float`).
  2. `filter` (`gt 0`) odstraní fyziologicky neplatné nuly u `Glucose` (5 řádků) a `BloodPressure` (35 řádků).
  3. `calculate` spočítá `outcome_pct: Outcome * 100` pro procentuální agregaci.
  4. Sdílený plugin `classify_bmi` ([../common/plugins/classify_bmi.py](../common/plugins/classify_bmi.py)) rozdělí `BMI` do WHO kategorií (`Underweight`, `Normal`, `Overweight`, `Obese`) a při `BMI <= 0` vyhodí `DataError` (`reason="invalid_bmi"`).
  5. `group` + `aggregate` spočítají statistiky podle `bmi_category` a `sort` je seřadí podle výskytu diabetu (`diabetes_pct`).
- **Výsledek (`result.json`):** `written=4 skipped=4` (4 zbývající záznamy s `BMI = 0` přeskočil plugin, ostatní `BMI = 0` měly zároveň nulový tlak/glukózu a vypadly už ve `filter`). Podíl diabetu klesá od `Obese` (`45.03 %`, 453 pacientek) přes `Overweight` (`22.22 %`) a `Normal` (`7.29 %`) po `Underweight` (`0.0 %`).
