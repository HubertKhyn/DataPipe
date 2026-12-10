# Využití umělé inteligence v projektu

## Použité modely a nástroje
Kimi K3.1 + Continue agent
Antigravity
- Gemini 4 Hydrogen Medium
- Gemini 4 Hydrogen High
- Gemini 4 Neon Medium
- Gemini 4 Neon High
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
## Situace, kdy návrh AI nebyl použitelný
- V původním plánu A1 byla nepřesná formulace „odmítnout `True` jako číslo“ v kontextu `Record`, přestože `bool` je platný `Scalar` v datech záznamu; navíc v návrhu rozhraní chyběly veřejné read-only vlastnosti na `RunContext` (`mode`, `step_index`, `step_name`) a přesná specifikace výjimek u `Record`, `Origin` a `TransformRegistry.get`. Tyto mezery bylo nutné před implementací ručně vyjasnit a sjednotit.
- Při implementaci testovacího harnessu (C1) jsem zpočátku pracoval s modelem Gemini 4 Hydrogen (High), který u `FakeSource.read()` uvedl návratový typ `Iterator[T]`, ale v unit testu nad výsledným objektem volal metodu `stream.close()`, kterou obecný `Iterator` nedeklaruje. Po kontrole v IDE a přepnutí na Gemini 4 Neon (Medium) jsme chybu opravili vrácením konkrétního typu `_FakeSourceStream[T]` s explicitní metodou `close()` a podporou context manageru.
- V unit testu víceřádkového CSV (C2) AI zapsala testovací soubor přes `Path.write_text(..., encoding="utf-8")` bez parametru `newline="\n"`, což na Windows zapsalo `CRLF` a způsobilo pád porovnání vnořeného `\n` v uvozovkách; test bylo nutné opravit explicitním `newline="\n"`.
- První prototyp `group_step.py` a `sort_step.py` z B3 porušil schválený kontrakt: `group_step.py` ukládal celé `list[Record]`, vynechal povinný parametr `group_position` v `Record.synthetic()`, v testu kontroloval neexistující atribut `Record.is_synthetic` a tiše přeskakoval `None` v číselných agregacích; `sort_step.py` zase akceptoval `None` a míchal čísla s řetězci. Při B4 a B6 bylo nutné oba moduly podle kontraktu přepracovat na transakční akumulátory a striktní typovou kontrolu před změnou stavu.
