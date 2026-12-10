# Využití umělé inteligence v projektu

## Použité modely a nástroje
Kimi K3.1 + Continue agent
Antigravity
- Gemini 4 Hydrogen Medium
- Gemini 4 Hydrogen High
- Gemini 4 Neon Medium
- Gemini 4 Neon High

Claude (claude.ai, model Claude Opus 5.5)
## K čemu jsme AI využívali
### Příprava projektu a pomoc s vytvořením plánu
Na začátku jsme s pomocí AI vyhodnotili klíčová rozhodnutí týkající se vypracování projektu, jako například jakou zvolit architekturu, nebo jak bude fungovat konfigurace. AI nám nabídla a popsala různé možnosti a díky tomu jsme mohli zvolit tu, která byla vzhledem k našemu cíli a prioritám nejvhodnější.
### Rozdělení rolí v týmu a úkolů
AI nám pomohla si smysluplně určit role v týmu tak, aby každý pracoval na nějakém logickém celku.
### Implementace sdíleného základu (A1)
AI pomohla s kritickou revizí hraničních případů kontraktu A1 (validace `Origin`, rozlišení `bool` vs. `int`, rozsah `try` v `process_records`, výjimky a klonování `TransformRegistry`), implementací modulů `model`, `errors`, `runtime`, `config`, `registry`, `transforms.base` a návrhem unit testů.
### Bezpečný aritmetický interpret a numerické helpery (A2)
AI pomohla s návrhem AST allowlist validátoru bez `eval`, ošetřením hranic (`__...__` identifikátory, `OverflowError`, `CalculateStepProtocol` pro B1), implementací `transforms/expression.py` a unit testy pro T05/E03.
### Testovací harness, zlatá data a streaming vstupy (C1–C3)
Agent v Antigravity pomohl s návrhem sdílených testovacích pomůcek (`CountingIterator`, `FakeSource`, `SpyReporter`, `SpySink`), přípravou zlatých scénářů `examples/` a implementací líných zdrojů `CsvSource` a `JsonlSource` včetně unit testů pro hraniční stavy a L08 hranice zachycení `DataError`.
### Packaging, YAML loader, orchestrace a CLI (A3)
AI pomohla s přechodem balíčku na `datapipe` v `pyproject.toml`, doplněním `load_config` přes `yaml.safe_load`, implementací `SourceFactory`/`SinkFactory`/`Execution`/`Runner`, CLI (`cli.py`, `__main__.py`) a unit/subprocess testy pro E01, E13 a E14.
### První CSV vertikála a integrace M2 (A4)
AI pomohla s dohledáním nesouladu signatury `make_group_aggregate_transform` po merge B4 v `execution.py` a napsáním integračních testů `tests/integration/test_vertical_csv.py` (L01, CSV→JSON/CSV, `strict`/`skip`, `limit: 0`/`2`, ochrana cíle).
### Integrační behaviorální důkazy lazy/skip/close (A5)
AI pomohla s napsáním integračních testů `test_lazy_runtime.py`, `test_skip_boundaries.py` a `test_aggregate_identity.py` pokrývajících L03, L06, L08 a L09 v celém řetězci.
### Validace plánu, derivace schématu, transformace, agregace a dokumentace algoritmů (B1–B7)
AI pomohla s návrhem a implementací validace kroků a čisté derivace schématu (`plan/`), řádkových a stavových transformací (`row_steps.py`, `value_steps.py`, `dedup.py`, `sort_step.py`), přepisem `group_step.py` na paměťově úsporné transakční akumulátory napojené na A2 numerické helpery, doplněním integračních a behaviorálních testů (`test_schema_integration.py`, `test_behavior_proofs.py` pro T01–T13, E02, E05, E07, E08, L02, L04–L06, L08) a sepsáním technické dokumentace algoritmů v `docs/ALGORITHMS.md`.
### Atomické výstupy, pluginy a scénář people (D1–D5)
Claude podle osobního plánu D a společného kontraktu navrhl a napsal atomický zápis výstupu (`sinks/atomic.py`), CSV a JSON sinky se známým i dynamickým schématem (`sinks/`), plugin API s dekorátorem `@register` a per-run načítáním pluginů (`plugins/`), plugin `normalize_email` a unit a integrační testy (`test_atomic.py`, `test_sinks.py`, `test_plugin_discovery.py`, `test_plugin_contract.py`, `test_sink_integration.py`, `test_people.py`). Výstupy jsme ověřovali spuštěním celé sady testů, typovou kontrolou `mypy --strict` nad `sinks/` a `plugins/` a tím, že jsme klíčová místa kódu schválně rozbili (např. vypnutí kontroly `Origin` pluginu, zápis do sdíleného registru místo klonu, chybný oddělovač v JSON) a zkontrolovali, že testy začnou padat.
### Procesní testy výstupů a pluginů a dokumentace (D6, D7)
Claude pomohl napsat integrační testy `tests/acceptance/test_output_plugin_acceptance.py` a integrační testy `tests/integration/test_output_plugin_boundaries.py` (E10–E12, E15, E16, P02, P03, A08, A10 a výstupní strana E08/L09), README a doplnění `docs/ARCHITECTURE.md` o průchod běhu, sinky a pluginy. Chyby disku a zamčený cíl testy simulují v samostatném procesu, protože skutečná práva souborů v testech spolehlivě nasimulovat nejde. README jsme ověřili čistou instalací do nového virtuálního prostředí přesně podle návodu. Procesní testy D6 narazily na stejný nesoulad čísla kroku v syntetickém `Origin`, který opravila integrace A4.
## Situace, kdy návrh AI nebyl použitelný
- V původním plánu A1 byla nepřesná formulace „odmítnout `True` jako číslo“ v kontextu `Record`, přestože `bool` je platný `Scalar` v datech záznamu; navíc v návrhu rozhraní chyběly veřejné read-only vlastnosti na `RunContext` (`mode`, `step_index`, `step_name`) a přesná specifikace výjimek u `Record`, `Origin` a `TransformRegistry.get`. Tyto mezery bylo nutné před implementací ručně vyjasnit a sjednotit.
- Při implementaci testovacího harnessu (C1) jsem zpočátku pracoval s modelem Gemini 4 Hydrogen (High), který u `FakeSource.read()` uvedl návratový typ `Iterator[T]`, ale v unit testu nad výsledným objektem volal metodu `stream.close()`, kterou obecný `Iterator` nedeklaruje. Po kontrole v IDE a přepnutí na Gemini 4 Neon (Medium) jsme chybu opravili vrácením konkrétního typu `_FakeSourceStream[T]` s explicitní metodou `close()` a podporou context manageru.
- V unit testu víceřádkového CSV (C2) AI zapsala testovací soubor přes `Path.write_text(..., encoding="utf-8")` bez parametru `newline="\n"`, což na Windows zapsalo `CRLF` a způsobilo pád porovnání vnořeného `\n` v uvozovkách; test bylo nutné opravit explicitním `newline="\n"`.
- První prototyp `group_step.py` a `sort_step.py` z B3 porušil schválený kontrakt: `group_step.py` ukládal celé `list[Record]`, vynechal povinný parametr `group_position` v `Record.synthetic()`, v testu kontroloval neexistující atribut `Record.is_synthetic` a tiše přeskakoval `None` v číselných agregacích; `sort_step.py` zase akceptoval `None` a míchal čísla s řetězci. Při B4 a B6 bylo nutné oba moduly podle kontraktu přepracovat na transakční akumulátory a striktní typovou kontrolu před změnou stavu.
- Plán D navrhoval pro dočasný výstupní soubor `tempfile.mkstemp`. Ten ale soubor zakládá s právy `0600`, takže výsledné CSV by ostatní uživatelé nepřečetli. Dočasný soubor proto vytváříme přes `os.open` s `O_EXCL` a náhodným jménem (práva pak určí umask) a na Windows přidáváme `O_BINARY`, aby se `\n` nezměnilo na `\r\n`.
- První verze `load_plugins` od AI odmítala vnořené načítání pluginů (volání `load_plugins` z plugin souboru) jen tehdy, když vnitřní adresář obsahoval nějaký soubor; s prázdným adresářem vnoření prošlo. Odhalil to unit test a kontrolu jsme přesunuli na začátek `load_plugins`.
- Typová kontrola (`mypy --strict`) našla v návrhu sinků porovnání `KeysView` s `frozenset | None` a volání `close()` na objektu typovaném jako obecný `Iterator`; opravili jsme to pomocnou funkcí `same_columns` a návratovým typem `Generator`.