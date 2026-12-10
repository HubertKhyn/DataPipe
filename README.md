# DataPipe

DataPipe je nástroj pro příkazovou řádku, který podle konfiguračního souboru YAML načte data z CSV nebo JSON Lines, provede je řadou kroků (filtrování, výběr a přejmenování sloupců, převody typů, výpočty, odstranění duplicit, řazení, seskupení s agregací, omezení počtu) a výsledek zapíše do CSV nebo JSON. Uživatel nepíše žádný Python; vlastní krok může doplnit jako plugin.

Jádro je napsané nad standardní knihovnou Pythonu. Externí závislosti jsou jen PyYAML (načtení konfigurace přes `yaml.safe_load`) a pytest (testy).

## Požadavky

- Python 3.12 nebo novější (tým vyvíjí na 3.13, viz `.python-version`)
- `pip`; internet pro první instalaci závislostí

## Instalace

V kořeni repozitáře:

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1 (PowerShell) nebo .venv\Scripts\activate (cmd)
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

`-e` nainstaluje balíček `datapipe` v režimu pro vývoj, `[dev]` přidá pytest. Ověření instalace:

```bash
python -m datapipe --help
```

## Spuštění

```bash
python -m datapipe <cesta/k/pipeline.yaml>
```

Po instalaci funguje i zkrácený příkaz `datapipe <cesta/k/pipeline.yaml>`.

Relativní cesty v YAML (vstup, výstup, `plugins_dir`) se počítají od složky, ve které leží `pipeline.yaml`, ne od aktuální složky. Program je proto možné spouštět odkudkoli.

| Výsledek | Návratový kód | Co se vypíše |
|---|---|---|
| úspěch | `0` | na stdout jeden řádek `OK output=<cesta> written=<N> skipped=<N>` |
| chyba konfigurace, dat, pluginu, vstupu nebo výstupu | `1` | na stderr jeden řádek `ERROR <kategorie>: <popis>`, bez tracebacku |
| špatné argumenty příkazové řádky | `2` | `usage:` a popis chyby od `argparse` |

V režimu `skip` se každý přeskočený záznam hned vypíše na stderr jako `SKIP step=<index>:<krok> at=<soubor>:<řádek> reason=<důvod>` a na konci přibude souhrn `SKIPPED total=<N> by_step=<index>:<krok>:<počet>,...`.

## Ukázkové scénáře

Složka `examples/` obsahuje tři referenční scénáře s pevnými vstupy a očekávanými výsledky:

| Scénář | Vstup | Co dělá | Výstup | Očekávaný výsledek |
|---|---|---|---|---|
| `sales` | `sales.csv` | jen objednávky z CZ, převod ceny a množství na čísla, `total = price * quantity`, součet podle produktu | `result.json` | `expected.json`: A = 600, B = 600 (celá čísla) |
| `logs` | `logs.csv` | jen řádky s úrovní `ERROR`, počet podle služby | `result.json` | `expected.json`: api = 2, worker = 2 |
| `people` | `people.jsonl` | jen dospělí (`age >= 18`), sloupce `name` a `email`, plugin `normalize_email` | `result.csv` | `expected.csv`: John Doe a Jana Svobodova s e-maily malými písmeny |

```bash
python -m datapipe examples/sales/pipeline.yaml
python -m datapipe examples/logs/pipeline.yaml
python -m datapipe examples/people/pipeline.yaml
```

Každý příkaz vypíše například:

```text
OK output=<repozitář>/examples/sales/result.json written=2 skipped=0
```

Výsledek se zapíše vedle `pipeline.yaml` (`result.json` nebo `result.csv`). Soubory `expected.*` se nikdy nepřepisují. Vygenerované `result.*` jsou výstupy běhu a do Gitu nepatří.

Scénář `people` používá vlastní krok `normalize_email` ze složky `examples/common/plugins/` (viz [Vlastní pluginy](#vlastní-pluginy)).

## Ukázka chybného vstupu

Chování při chybných datech si nejlépe vyzkoušíte na kopii scénáře `sales`, ve které jednu hodnotu pokazíte. Originál v `examples/` tak zůstane beze změny.

1. Zkopírujte scénář mimo repozitář:

   ```bash
   cp -r examples/sales /tmp/sales_chyba                        # Linux/macOS
   Copy-Item -Recurse examples\sales $env:TEMP\sales_chyba        # Windows PowerShell
   ```

   Na Windows pak v dalších příkazech místo `/tmp/sales_chyba` pište `$env:TEMP\sales_chyba`.

2. V kopii `sales.csv` změňte na řádku 4 cenu `200` na `abc`, takže řádek bude `2026-01-04,CZ,B,abc,3`.

**Režim `strict`** (výchozí, kopie `pipeline.yaml` ho už obsahuje) skončí u první vadné řádky. Výstupní soubor nevznikne a případný starší výsledek zůstane beze změny:

```text
$ python -m datapipe /tmp/sales_chyba/pipeline.yaml
ERROR DataError: Cannot parse integer from string 'abc'
```

Návratový kód je `1`.

**Režim `skip`**: v kopii `pipeline.yaml` přepište `mode: strict` na `mode: skip`. Program vadnou řádku nahlásí, přeskočí a pokračuje:

```text
$ python -m datapipe /tmp/sales_chyba/pipeline.yaml
SKIP step=2:map at=/tmp/sales_chyba/sales.csv:4 reason=invalid_conversion
OK output=/tmp/sales_chyba/result.json written=1 skipped=1
SKIPPED total=1 by_step=2:map:1
```

Návratový kód je `0`. Řádek 4 byl jediný český nákup produktu B, takže `result.json` obsahuje jen produkt A se součtem 600.

## Konfigurace

```yaml
source:
  type: csv            # csv | jsonl
  file: sales.csv

mode: strict           # strict (výchozí) | skip

plugins_dir: ../common/plugins   # nepovinné, jen pokud pipeline používá pluginy

steps:
  - filter:
      column: country
      operator: eq
      value: CZ

output:
  type: json           # csv | json
  file: result.json
```

Povinné klíče jsou `source`, `steps` a `output`. Celá konfigurace i parametry všech kroků se zkontrolují dřív, než se otevře vstupní soubor. Překlep v názvu kroku nebo chybějící parametr tedy skončí chybou `PlanError` hned na začátku.

CSV vstup nedělá žádný automatický převod typů: všechny buňky jsou text a prázdná buňka je `null`. Na čísla je převádí krok `map`. JSON Lines zachovává typy z JSON.

### Kroky

Kroky se provádějí v pořadí, jak jsou zapsané. Index kroku ve výpisech (`step=1:map`) se počítá od 1.

| Krok | Parametry | Příklad |
|---|---|---|
| `filter` | `column`, `operator` (`eq`, `ne`, `lt`, `le`, `gt`, `ge`, `is_null`, `is_not_null`), `value` (ne u `is_null`/`is_not_null`) | `{column: age, operator: ge, value: 18}` |
| `select` | `columns`: seznam sloupců ve výstupním pořadí | `{columns: [name, email]}` |
| `rename` | `column`, `to` | `{column: qty, to: quantity}` |
| `map` | `column`, `operation` (`to_int`, `to_float`, `to_string`, `lower`, `upper`, `strip`) | `{column: price, operation: to_int}` |
| `calculate` | `column` (nový sloupec), `expression` se sloupci, čísly, `+ - * /`, závorkami a unárním `-` | `{column: total, expression: price * quantity}` |
| `remove_duplicates` | nepovinně `by`: seznam sloupců (bez něj se porovnává celý záznam; bez parametrů se píše `remove_duplicates: {}`) | `{by: [email]}` |
| `sort` | `by`: seznam sloupců, nepovinně `direction` (`asc` výchozí, `desc`); hodnoty nesmí být `null` a sloupec musí obsahovat buď jen čísla, nebo jen texty | `{by: [total], direction: desc}` |
| `group` | `by`: sloupec nebo seznam sloupců; hned za ním musí být `aggregate` | `{by: product}` |
| `aggregate` | `operation` (`count`, `sum`, `min`, `max`, `average`), `column` (ne u `count`), nepovinně `as`; nebo `operations:` se seznamem více agregací | `{column: total, operation: sum, as: total}` |
| `limit` | `count` (celé číslo ≥ 0) | `{count: 10}` |

Výrazy v `calculate` se nikdy nespouštějí přes `eval`: program je rozebere modulem `ast` a povolí jen uvedené operace.

### Režimy `strict` a `skip`

- `strict`: první vadný záznam ukončí běh s kódem `1`.
- `skip`: vadný záznam (`DataError`) se nahlásí a přeskočí, běh pokračuje.

Přeskočit jde jen chybu konkrétního záznamu. Chyby konfigurace (`ConfigError`), plánu (`PlanError`), pluginu (`PluginError`), čtení vstupu (`InputError`) a zápisu výstupu (`OutputError`) ukončí běh v obou režimech. Odfiltrovaný záznam (krok `filter`) není chyba a nepočítá se mezi přeskočené.

### Výstupní formáty

- **JSON:** UTF-8 pole objektů s původními typy (čísla zůstanou čísly, diakritika se nepřevádí na `\u` kódy). Prázdný výsledek je `[]`.
- **CSV:** UTF-8 s hlavičkou. `null` se zapíše jako prázdná buňka, `true`/`false` malými písmeny, ostatní hodnoty jako text. Když jsou sloupce známé předem (např. po `select` nebo `aggregate`), prázdný výsledek obsahuje jen hlavičku. Když známé nejsou (JSON Lines bez `select` nebo po pluginu), hlavičku určí první zapsaný záznam a každý další musí mít stejné sloupce. Prázdný výsledek s neznámými sloupci skončí chybou `OutputError`.

Výstup se nikdy nezapisuje přímo do cílového souboru. Program píše do dočasného souboru ve stejné složce a cíl jím nahradí (`os.replace`) až po úspěšném dokončení. Když běh selže, starý výsledek zůstane beze změny a dočasný soubor se smaže. Ochrana platí pro jeden soubor. Proti výpadku proudu ji program nezaručuje (nevolá `fsync`). Cílová složka musí existovat, program ji nezakládá.

## Vlastní pluginy

Plugin je funkce v souboru `.py` ve složce uvedené v `plugins_dir`. Program načte všechny soubory `*.py` přímo v této složce (podle abecedy). Vynechá soubory začínající `_` nebo `.` a podsložky.

Zjednodušená podoba pluginu z `examples/common/plugins/normalize_email.py`:

```python
from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


@register("normalize_email")
def normalize_email(record: Record, *, column: str) -> Record:
    value = record.data.get(column)
    if not isinstance(value, str):
        raise DataError(f"Column {column!r} must contain text", reason="invalid_type",
                        origin=record.origin)
    return record.with_data({**record.data, column: value.strip().lower()})
```

V YAML se pak plugin používá jako každý jiný krok:

```yaml
plugins_dir: ../common/plugins
steps:
  - normalize_email:
      column: email
```

Pravidla, která program kontroluje:

- První parametr je záznam, všechny další parametry jsou za `*` (jen pojmenované) a odpovídají klíčům v YAML. Neznámý nebo chybějící parametr je chyba plánu.
- Funkce vrací **nový** `Record` přes `record.with_data(...)`. Ten zachová původ záznamu, takže chybová hlášení ukazují na správný řádek vstupu.
- `DataError` z pluginu je obyčejná chyba záznamu a v režimu `skip` se přeskočí. Jiná výjimka nebo špatná návratová hodnota je chyba pluginu (`PluginError`) a ukončí běh vždy.
- Název pluginu musí být jedinečný a nesmí přepsat vestavěný krok.
- Chybný soubor v `plugins_dir` ukončí běh, i když ho pipeline nepoužívá.

Plugin je obyčejný Python kód a běží se stejnými právy jako program. Do `plugins_dir` patří jen kód, kterému věříte.

## Testy

```bash
python -m pytest                    # všechny testy
python -m pytest tests/unit         # jednotkové testy modulů
python -m pytest tests/integration  # celé pipeline uvnitř jednoho procesu
python -m pytest tests/acceptance   # skutečné spuštění `python -m datapipe` v novém procesu
```

Testy pracují v dočasných složkách a soubory v `examples/` nepřepisují.

## Struktura projektu

```text
src/datapipe/
├── __main__.py, cli.py      příkazová řádka a formát výpisů
├── config.py                načtení a kontrola YAML
├── model.py, errors.py      záznam (Record, Origin) a hierarchie chyb
├── runtime.py               kontext běhu, strict/skip, statistiky
├── registry.py, plan/       registr kroků, kontrola plánu, odvození výstupních sloupců
├── execution.py             sestavení a spuštění pipeline (Runner)
├── sources/                 líné čtení CSV a JSON Lines
├── transforms/              jednotlivé kroky a bezpečné výrazy
├── sinks/                   zápis CSV a JSON přes dočasný soubor
└── plugins/                 dekorátor @register a načítání pluginů
examples/                    ukázkové scénáře a plugin normalize_email
tests/                       unit, integration, acceptance a kontrola zlatých dat
docs/                        architektura, algoritmy a využití AI
```

## Další dokumentace

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): architektura a hlavní návrhová rozhodnutí
- [docs/ALGORITHMS.md](docs/ALGORITHMS.md): algoritmy kroků, paměťová náročnost a typová pravidla
- [docs/AI_USAGE.md](docs/AI_USAGE.md): jak tým používal nástroje AI
- [docs/ACCEPTANCE_VERIFICATION.md](docs/ACCEPTANCE_VERIFICATION.md): ověření akceptační matice (54 testovacích ID) a čisté instalace

## Autoři

| Část | Člen týmu | Odpovědnost |
|---|---|---|
| A | Hubert Khýn | model záznamu, chyby, běhový kontext, výrazy, konfigurace, runner, CLI |
| B | Patrik Šimončík | kontrola plánu, odvození schématu, transformace a agregace |
| C | Jan Grill | čtení CSV a JSON Lines, testovací pomůcky, zlatá data |
| D | Antonín Sedláček | atomický zápis výstupů, pluginy, scénář `people`, dokumentace |
