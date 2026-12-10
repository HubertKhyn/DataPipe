# Scénář `coffee_shop` — denní tržby kavárny a detekce anomálie

Vstupem je [coffee_shop_revenue.csv](coffee_shop_revenue.csv) (2 000 dnů, 7 číselných sloupců). Na řádku `1753` obsahuje chybnou zápornou tržbu `Daily_Revenue = -58.95`.

## `pipeline_skip.yaml` — Výpočet efektivity směn v režimu `skip`

```bash
.venv/bin/python -m datapipe examples/coffee_shop/pipeline_skip.yaml
```

- **Co se děje:** Přetypuje všechny sloupce (`to_int`, `to_float`) a sdílený plugin `require_non_negative` ([../common/plugins/require_non_negative.py](../common/plugins/require_non_negative.py)) zkontroluje `Daily_Revenue >= 0`. Anomálii na řádku `1753` v režimu `skip` přeskočí. Následně `calculate` spočítá `expected_gross`, `revenue_per_employee` a `conversion_ratio` (bezpečné dělení přes AST bez `eval()`), a `group` + `aggregate` data seskupí podle počtu zaměstnanců (`Number_of_Employees`).
- **Výsledek (`result_skip.json`):** `written=13 skipped=1` (`SKIP step=8:require_non_negative at=...:1753 reason=negative_value`) — 13 skupin seřazených podle průměrné tržby na zaměstnance sestupně.

## `pipeline_strict.yaml` — Zastavení na anomálii v režimu `strict`

```bash
.venv/bin/python -m datapipe examples/coffee_shop/pipeline_strict.yaml
```

- **Co se děje:** Stejná validace pluginem `require_non_negative`, ale v režimu `mode: strict`.
- **Výsledek:** Na řádku `1753` se běh okamžitě zastaví (`ERROR DataError: Column 'Daily_Revenue' must be non-negative, got -58.95`, návratový kód `1`) a `result_strict.json` nevznikne.
