# Architektura projektu

DataPipe je rozdělený do vrstev, které na sebe navazují jedním směrem. Jádro (`model`, `errors`, `runtime`, `registry`) nezávisí na runneru, souborech ani CLI.

| Vrstva | Moduly | Úkol |
|---|---|---|
| Jádro | `model.py`, `errors.py`, `runtime.py`, `registry.py` | záznam a jeho původ, chyby, kontext běhu, registr kroků |
| Konfigurace a plán | `config.py`, `plan/`, `transforms/expression.py` | načtení YAML, kontrola kroků a výrazů, odvození výstupních sloupců |
| Vstupy | `sources/` | líné čtení CSV a JSON Lines |
| Transformace | `transforms/` | jednotlivé kroky pipeline |
| Výstupy | `sinks/` | zápis CSV a JSON přes dočasný soubor |
| Pluginy | `plugins/` | vlastní kroky uživatele |
| Řízení | `execution.py`, `cli.py`, `__main__.py` | sestavení a spuštění běhu, příkazová řádka |

## Průchod jednoho běhu

1. `cli.main` načte YAML (`config.load_config`, jen `yaml.safe_load`) a předá ho `Runner.execute`.
2. Runner vytvoří `RunContext` a kopii registru vestavěných kroků.
3. Je-li zadané `plugins_dir`, `load_plugins` do této kopie naimportuje pluginy.
4. `PlanBuilder` zkontroluje kroky, výrazy i pořadí `group` → `aggregate`. Žádný datový soubor zatím není otevřený.
5. Runner odmítne stejný vstup a výstup a sestaví `Execution`, líný řetězec zdroj → kroky.
6. `Execution.output_schema()` odvodí výstupní sloupce z kroků, případně z hlavičky CSV.
7. Sink vytvoří dočasný soubor a **tahá** záznamy po jednom. Teprve tím se čte vstup.
8. Na konci sink soubor zavře, nahradí jím cíl (`os.replace`) a CLI vypíše `OK ...`.
9. V `finally` se zavře celý řetězec až ke zdroji, při úspěchu, `limit` i chybě.

## Návrhová rozhodnutí

### Datový model a chyby

- `Record` je nemutovatelný: data se kopírují do pohledu jen pro čtení, takže si kroky nemohou navzájem měnit záznamy. Rovnost rozlišuje typy (`1`, `1.0`, `True`).
- `Origin` (soubor a řádek, od 1) není sloupec a nikdy se nezapíše do výstupu.
- `DataPipeError` odděluje chybu jednoho záznamu (`DataError`, v režimu `skip` přeskočitelná) od fatálních chyb `ConfigError`, `PlanError`, `PluginError`, `InputError` a `OutputError`.
- `RunContext` patří jednomu běhu a drží režim, reporter a statistiky. V `process_records` leží `next(upstream)` i `yield` mimo `try`, takže `skip` nezachytí cizí chybu.

### Konfigurace a registr kroků

- `parse_config` kontroluje jen kořen YAML a `steps` předává beze změny validaci plánu.
- `TransformRegistry.clone_for_run()` dá každému běhu vlastní kopii registru. Pluginy tak platí jen pro jeden běh a nemohou přepsat vestavěný krok.

### Výrazy v `calculate` bez `eval`

- `parse_expression` rozebere výraz modulem `ast` a povolí jen `+ - * /`, unární `-`, konečná čísla a názvy sloupců. Cokoli jiného je `PlanError` ještě před čtením dat.
- Pomocné funkce `checked_*` odmítnou `bool`, `None`, text, dělení nulou, `NaN`/`inf` i přetečení jako `DataError`. `+ - *` zachovávají celá čísla.

### Runner a CLI

- `Runner.execute` dodržuje pevné pořadí z [průchodu běhu](#průchod-jednoho-běhu) a jako jediné místo spojuje `group` + `aggregate` do jednoho kroku.
- Návratové kódy CLI: `0` úspěch (`OK` na stdout, `SKIP` a `SKIPPED` na stderr), `1` očekávaná chyba (`ERROR <kategorie>` bez tracebacku), `2` chybné argumenty.

### Vstupy

- `DataSource` odděluje `header()` od líného `read(context)`, takže `limit: 0` datový proud vůbec neotevře.
- `CsvSource` nepřevádí typy (`""` → `None`, jinak text) a čte přes `csv.reader(strict=True)`. U víceřádkové buňky si pamatuje rozsah řádků.
- `JsonlSource` zachová typy z JSON a odmítne duplicitní klíče, vnořené hodnoty, jiný kořen než objekt a `NaN`/`Infinity`.
- Chyby souboru, neplatné UTF-8, vadná hlavička a rozbité uvozovky jsou fatální `InputError`. Vadný řádek je `DataError` hlášená v kontextu `0:input`.

### Plán, schéma a transformace

- `PlanBuilder` vrací nemutovatelné kroky a hlídá stavy `ROWS → GROUPED → ROWS`.
- `derive_output_schema` odvodí výstupní sloupce bez čtení dat. Po pluginu je schéma neznámé (`None`).
- `filter`, `select`, `rename`, `map`, `calculate` a `limit` zpracují záznam a hned ho pošlou dál. `remove_duplicates` také, ale pamatuje si viděné klíče.
- `sort` a `group` + `aggregate` musí přečíst celý vstup. `sort` před uložením ověří klíče, `group` drží jen akumulátory skupin.

Podrobnosti o algoritmech a paměti jsou v [ALGORITHMS.md](./ALGORITHMS.md).

### Atomický zápis výstupu

- Výstup se píše do dočasného souboru `.<cíl>.<náhodné>.tmp` ve stejné složce. Cíl se nahradí přes `os.replace` až po úspěšném zavření.
- Při chybě se dočasný soubor smaže a původní cíl zůstane beze změny.
- `OSError` se mění na `OutputError` s původní příčinou, ostatní chyby si zachovají svou kategorii.
- Dočasný soubor vzniká přes `os.open` s `O_EXCL`, ne `tempfile.mkstemp`, aby výstup dostal běžná práva místo `0600`. Na Windows `O_BINARY` brání převodu `\n` na `\r\n`.
- Cílová složka se nezakládá.

### Výstup CSV a JSON

- Oba sinky implementují `DataSink.write_stream(records, schema, context)` a skipy hlásí v kontextu `0:output`. V `try` je jen příprava jednoho řádku.
- **CSV:** známé schéma je hlavička a zapíše se hned, takže prázdný výsledek má aspoň hlavičku. Neznámé schéma určí první záznam a další musí mít stejné sloupce. Prázdný výsledek bez známých sloupců je `OutputError`.
- **JSON:** pole objektů zapisované po prvcích, prázdný výsledek `[]`, původní typy i pořadí klíčů. Čárka se zapíše až s hotovým prvkem, takže přeskočený záznam nenechá stopu.
- Hodnota, kterou nejde zapsat (celé číslo nad 4300 číslic), je `DataError` záznamu. U agregace jde o jeden skip za skupinu, ne za každý vstupní řádek.

### Pluginy

- `@register(name)` zapisuje jen do registru právě běžícího `load_plugins` (přes `ContextVar`). Mimo načítání je to `PluginError`, žádný skrytý globální seznam.
- `load_plugins` načte přímé soubory `*.py` podle abecedy (bez `_*`, `.*` a podsložek) pod soukromým jménem modulu a po importu uklidí `sys.modules`.
- Chybný soubor, duplicitní jméno nebo přepsání vestavěného kroku zahodí celou kopii registru, i když pipeline plugin nepoužívá.
- Plugin musí vrátit nový `Record` se stejným `Origin`. Jeho `DataError` se řídí režimem `strict`/`skip`, jiná chyba nebo špatná návratová hodnota je vždy fatální `PluginError`.

## Známá omezení

- **CSV vstup:** v režimu `skip` se přeskočí jen záznam se špatným počtem sloupců. Neuzavřená nebo porušená uvozovka je vždy fatální `InputError`.
- **JSON Lines vstup:** prázdný soubor je platný prázdný vstup, ale prázdný řádek uvnitř souboru je chybný záznam.
- **Paměť:** `sort` drží celý vstup, `group` + `aggregate` a `remove_duplicates` rostou s počtem různých klíčů. Konstantní paměť celé pipeline program neslibuje.
- **Atomický zápis:** chrání jeden soubor, ne více souborů najednou. Nevolá `fsync`, takže po výpadku proudu může nový obsah chybět.
- **Pluginy:** nejsou v sandboxu a běží s právy programu. Nemohou importovat sousední pomocné soubory a jejich načítání není určené pro více vláken.
