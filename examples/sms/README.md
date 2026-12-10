# Scénář `sms` — JSONL textová pipeline vs. nevalidní TSV vstup

Adresář obsahuje původní soubor [sms.csv](sms.csv) (5 574 řádků oddělených tabulátorem bez hlavičky) a jeho čistý převod do JSON Lines [sms.jsonl](sms.jsonl).

## `pipeline_jsonl.yaml` — Zpracování JSONL a extrakce příznaků (s pluginem)

```bash
.venv/bin/python -m datapipe examples/sms/pipeline_jsonl.yaml
```

- **Co se děje:** `JsonlSource` streamuje všech 5 574 JSON objektů. Krok `map` normalizuje `label` (`lower`) a `message` (`strip`). Sdílený plugin `extract_sms_features` ([../common/plugins/extract_sms_features.py](../common/plugins/extract_sms_features.py)) doplní délku zprávy (`msg_length`) a příznak výskytu číslic (`has_digits` jako `0`/`1`). `calculate` převede příznak na procenta (`has_digits * 100`), `group` + `aggregate` porovnají `ham` a `spam`.
- **Výsledek (`result_jsonl.json`):** `written=2 skipped=0` — `ham` (4 827 zpráv, průměrná délka 71,4 znaků, číslice v `15.66 %` zpráv) vs. `spam` (747 zpráv, průměrná délka 138,6 znaků, číslice v `94.78 %` zpráv).

## `pipeline_invalid_csv.yaml` — Ukázka fatální chyby `InputError`

```bash
.venv/bin/python -m datapipe examples/sms/pipeline_invalid_csv.yaml
```

- **Co se děje:** Pokusí se načíst syrový [sms.csv](sms.csv) jako standardní čárkou oddělené CSV (přestože jde o TSV bez hlavičky a s neescapovanými uvozovkami) v režimu `mode: skip` s `limit: 1000`.
- **Výsledek:** Řádky s odlišným počtem čárek se nejprve přeskakují jako `step=0:input reason=bad_length`, ale na řádku `1939` narazí `csv.reader(..., strict=True)` na neuzavřenou uvozovku. Protože jde o porušenou syntaxi souboru, **ani režim `skip` ji nepřeskočí** — běh skončí fatální chybou `ERROR InputError: Cannot read CSV record from .../sms.csv at line 1939: ',' expected after '"'` (návratový kód `1`) a `result_invalid_csv.json` nevznikne.
