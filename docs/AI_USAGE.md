# Využití umělé inteligence v projektu

## Použité modely a nástroje
Kimi K3.1 + Continue agent
Antigravity
- Gemini 4 Hydrogen Medium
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
## Situace, kdy návrh AI nebyl použitelný
- V původním plánu A1 byla nepřesná formulace „odmítnout `True` jako číslo“ v kontextu `Record`, přestože `bool` je platný `Scalar` v datech záznamu; navíc v návrhu rozhraní chyběly veřejné read-only vlastnosti na `RunContext` (`mode`, `step_index`, `step_name`) a přesná specifikace výjimek u `Record`, `Origin` a `TransformRegistry.get`. Tyto mezery bylo nutné před implementací ručně vyjasnit a sjednotit.
