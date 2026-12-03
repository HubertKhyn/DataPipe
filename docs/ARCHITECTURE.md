# Architektura projektu

## Návrhová rozhodnutí a jejich odůvodnění

- **Směr závislostí jádra:** `model` → `errors` → `runtime` → `config`/`transforms.base`, `errors` → `registry` — acyklický základ bez závislosti na runneru, I/O a CLI.
- **Nemutovatelný `Record` a oddělený `Origin` (`model.py`):** data se kopírují do read-only pohledu, rovnost rozlišuje typy (`1`, `1.0`, `True`) i pořadí klíčů a metadata původu (1-based, ne-bool) nejsou sloupce — brání vedlejším efektům mezi kroky i úniku metadat do výstupu.
- **Hierarchie výjimek (`errors.py`):** `DataPipeError` odděluje skipovatelnou řádkovou `DataError` od fatálních chyb (`ConfigError`, `PlanError`, `PluginError`, `InputError`, `OutputError`); model sám používá `TypeError`/`ValueError`, protože nezná vrstvu volajícího.
- **Per-run `RunContext` a úzký skip (`runtime.py`):** statistiky a reporter existují pouze v instanci jednoho běhu (`finish_summary` vrací nemutovatelný snapshot); v líném `process_records` leží `next(upstream)` i `yield` mimo `try/except DataError`, aby lokální `skip` nezachytával chyby upstreamu ani spotřebitele.
- **Pure root konfigurace a klonovatelný registr (`config.py`, `registry.py`):** `parse_config` validuje jen kořen bez I/O a předává `steps` beze změny validátoru plánu; `TransformRegistry.clone_for_run()` izoluje pluginy na jeden běh a chrání vestavěné názvy.
- **Bezpečná aritmetika přes AST allowlist (`transforms/expression.py`):** `parse_expression` bez `eval`/`exec` povoluje pouze `+`, `-`, `*`, `/`, unární `-`, konečné číselné literály a ne-dunder identifikátory (vše ostatní selže před daty jako `PlanError`); sdílené helpery `checked_*`/`require_finite_number` odmítají `bool`/`None`/`str`, `/0`, `NaN`/`inf` i `OverflowError` jako `DataError` a zachovávají `int` u `+ - *`.

## Známá omezení (aktuální stav)

- `process_records` zavírá `upstream` v `finally` až po zahájení iterace (vlastnost Python generátorů); uzavření i nespouštěných kroků řetězce zajistí až `Execution.close()` v A3.
