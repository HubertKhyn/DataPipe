# Algoritmy, paměťové charakteristiky a typová pravidla (B7)

Tento dokument popisuje **skutečnou implementaci** validační a transformační vrstvy v `src/datapipe/plan/` a `src/datapipe/transforms/` spolu s chováním ověřeným unit a integračními testy. Neobsahuje nepodložené rychlostní benchmarky ani slib konstantní paměti celé aplikace.

---

## 1. Přehled kroků, paměti a tahového chování

| Krok | Modul | Režim toku | Paměťová náročnost navíc | Ověřený důkaz v testech |
| --- | --- | --- | --- | --- |
| `filter`, `select`, `rename`, `map`, `calculate`, `limit` | `transforms/row_steps.py`, `value_steps.py`, `expression.py` | Průběžný (streaming) | `O(additional step state)` — konstantní lokální stav kroku (např. čítač `emitted` v `limit`, předkompilovaný AST v `calculate`) mimo velikost právě zpracovávaného `Record`u | `L02` (`test_behavior_proofs.py`), `L06` (`test_behavior_proofs.py`, `test_skip_boundaries.py`), `L01` (`test_vertical_csv.py`) |
| `remove_duplicates` | `transforms/dedup.py` | Průběžný (streaming) | `O(u)` historie typovaných klíčů v množině `seen` (`u` = počet unikátních klíčů, nejvýše `n`) | `T06` / `L05` (`test_behavior_proofs.py`) |
| `sort` | `transforms/sort_step.py` | Blokující do EOF | `O(n)` uložených vstupních záznamů (`keyed` list) + režie klíčových n-tic a Timsort bufferu | `T07` / `L04` (`test_sort_step.py`, `test_behavior_proofs.py`) |
| `group + aggregate` | `transforms/group_step.py` | Blokující do EOF | `O(g)` skupin × (velikost klíče + pevný počet skalárních akumulátorů), kde `g` = počet skupin (nejvýše `n`) | `T09–T12` / `E08` / `L05` (`test_group_steps.py`, `test_behavior_proofs.py`) |

> **Proč neslibujeme absolutní `O(1)` pro celou aplikaci:** i u čistě řádkové pipeline závisí reálná paměť na velikosti jednoho `Record`u (počtu a délce řetězců v řádku), I/O bufferech a runtime režii Pythonu; jakmile pipeline obsahuje `remove_duplicates`, `sort` nebo `group + aggregate`, paměť roste s `u`, `n` nebo `g`.

### Naměřené počty tahů `next` z instrumentovaných testů
- **Časné ukončení `filter → limit` nad nekonečným generátorem (`L02`):** `test_b6_l02_filter_with_downstream_limit_stops_on_infinite_generator` filtruje sudá ID (`id = 1, 2, 3, …`) s `limit: 3` → skončí přesně po `6` tazích `next` (vydá `2, 4, 6`, ID `7` nikdy netáhne) a zavře upstream; `limit: 0` provede `0` tahů `next`.
- **Kombinace skipů a `limit` (`L06`):** `test_b6_l06_unit_source_skip_map_skip_calculate_limit_never_pulls_26` na vstupu `[18, source chyba, "bad", 25, 26]` s `map(to_int) → calculate → limit(2)` vytáhne přesně 4 položky, nahlásí 1 skip `0:input` a 1 skip `1:map`, vrátí `18` a `25` a položku `"26"` nikdy nečte.
- **Průběžná deduplikace vs. blokování (`L04`, `L05`):**
  - `remove_duplicates` vydá první unikátní záznam po `1` tahu `next` (`exhausted is False`) a druhý unikátní záznam po přeskočení duplicity při `3` tazích `next` bez vyčerpání zbytku vstupu.
  - `sort` nad 3 (resp. 4) záznamy vyčerpá před prvním výstupem celý vstup včetně `StopIteration` (`4`, resp. `5` tahů `next`, `exhausted is True`).
  - `group + aggregate` vyčerpá celý vstup až po EOF ještě před vydáním první skupiny.

---

## 2. Fúze `group + aggregate` a transakční akumulátory

V `ValidatedPlan` (`plan/builder.py`) zůstávají `GroupStep` a `AggregateStep` jako dva sousední kroky (kvůli stavovému automatu `ROWS → GROUPED → ROWS` a zachování původních 1-based indexů pro reportování skipů). Při kompilaci v `execution.py` se spojí do jediného vykonávaného uzlu `make_group_aggregate_transform`.

### Proč akumulátory místo ukládání `list[Record]` pro každou skupinu
1. **Paměť `O(g)` místo `O(n)`:** pro každou skupinu drží `groups: dict[_GroupKey, tuple[tuple[Scalar, ...], tuple[_Accumulator, ...]]]` pouze typovaný klíč, zobrazitelné hodnoty klíče a n-tici nemutovatelných akumulátorů (`_CountAcc`, `_SumAcc`, `_MinAcc`, `_MaxAcc`, `_AverageAcc`). Při velkém počtu řádků rozdělených do malého počtu skupin (`g << n`) není nutné držet v paměti všechny vstupní řádky.
2. **Transakční `skip` režim (`E08`):** pro každý příchozí záznam se nejprve ve skupinovém kontextu (`group_step_index:group`) ověří klíč a následně se v agregačním kontextu (`aggregate_step_index:aggregate`) spočítají nové stavy **všech** deklarovaných akumulátorů do lokálních proměnných. Teprve po úspěchu všech agregací se jednou zapíše nová n-tice do `groups[gkey]`. Pokud selže např. druhá agregace, zahodí se celý řádek, původní akumulátory zůstanou nezměněné a pro dosud neexistující skupinu nevznikne prázdný záznam.
3. **Syntetická identita po EOF:** po skončení vstupu se skupiny vydávají v pořadí prvního platného výskytu jako `Record.synthetic(row_out, step_index=aggregate_step_index, group_position=1..g)`, nikoli s `Origin` některého vstupního řádku.

Obdobná transakční zásada platí i pro `sort` (`transforms/sort_step.py`): před zápisem do `expected_categories` a bufferu `keyed` se u každého řádku ověří existence, nenullovost, zákaz `bool`, konečnost a typová kompatibilita všech řadicích sloupců s již přijatými hodnotami. Samotné seřazení po EOF využívá stabilní Timsort s deterministickým tie-breakerem (`(key, index)` pro `asc`, `(key, -index)` s `reverse=True` pro `desc`).

---

## 3. Typované klíče, `bool` vs. číslo a kontrola konečnosti

### Proč nestačí přirozená rovnost v Pythonu (`True == 1`)
V Pythonu dědí `bool` od `int`, takže platí `True == 1 == 1.0`, `False == 0 == 0.0` i rovnost jejich hashů (`hash(True) == hash(1) == hash(1.0)`). Kdyby `dict` v `group_step.py` nebo `set` v `dedup.py` používaly syrové hodnoty, sloučily by `True`, `1` a `1.0` do jedné skupiny / duplicity.

- **`group_step.py` a `dedup.py`:** každá část klíče je obalena do typovaného tokenu `(type(val).__qualname__, val)` (u celořádkové deduplikace `by=None` navíc s názvem sloupce `(col, type(val).__qualname__, val)` v přesném pořadí klíčů). `1`, `1.0`, `True`, `False`, `0`, `0.0`, `"1"` a `None` jsou tak spolehlivě oddělené klíče a `Origin` do klíče nevstupuje.
- **`filter` (`row_steps.py`):** před kontrolou `isinstance(val, (int, float))` se vždy explicitně vylučuje `bool`. Pro `eq`/`ne` jsou kompatibilní dvojice `str/str`, `bool/bool` a čísla `int/float` (`1 == 1.0`); pro `lt`/`le`/`gt`/`ge` jen dvě čísla nebo dva řetězce. `None` je povoleno výhradně u `is_null`/`is_not_null`.
- **Konečnost a typy v aritmetice a agregacích:** `group_step.py` přímo využívá sdílené A2 helpery `require_finite_number`, `checked_add` a `checked_divide` z `transforms/expression.py`:
  - odmítají `bool`, `None`, `str` (`invalid_number`) a `NaN`/`±inf` (`non_finite_number`),
  - u `sum` zachovávají přesný `int` pro `int + int` (např. scénář `sales` vrací `600` jako `int`), zatímco jakákoli kombinace s `float` přejde na `float`,
  - u `min`/`max` je prázdný stav akumulátoru odlišen hodnotou `None`, nikdy nulou `0`, takže záporné řady vracejí skutečné minimum/maximum,
  - u `average` se drží `(total, count)` a dělení `checked_divide(total, count)` probíhá až při finalizaci (`count > 0`, dělení nulou nemůže nastat),
  - každá operace kontroluje `OverflowError` i `math.isfinite(result)` po výpočtu (např. `1e308 + 1e308 → DataError(reason="non_finite_result")`).

---

## 4. Bezpečná aritmetika přes AST allowlist, odmítnuté alternativy a omezení

### Proč AST allowlist místo `eval`/`exec`
Krok `calculate` parsuje výraz jednou před otevřením dat v `parse_expression` (`transforms/expression.py`) pomocí `ast.parse(expr, mode="eval")` a rekurzivně povoluje výhradně:
- binární operátory `+`, `-`, `*`, `/`,
- unární `-`,
- konečné číselné literály (`int`, konečný `float`; nikdy `bool` ani `str`),
- jednoduché ne-dunder identifikátory sloupců (`ast.Name` bez `__…__`).

Cokoli jiného (volání funkcí, atributy, `__import__`, mocnění `**`, indexování, řetězcové literály) selže před čtením dat jako fatální `PlanError` (`E03`) a nikdy se nepřeskakuje v režimu `skip`.

### Odmítnuté alternativy
- **`eval`/`exec` pro `calculate`:** bezpečnostní riziko libovolného kódu i nechtěná Python sémantika (`True + 1 == 2`, zřetězení řetězců přes `+`).
- **Hotové ETL / tabulkové knihovny (`pandas`, `polars`):** v rozporu se zadáním vlastního transformačního jádra i s vyžadovanou kontrolou líného řádkového zpracování a lokálních hranic `skip`.
- **Materializace skupin jako `list[Record]`:** zbytečná paměť `O(n)` a nemožnost transakčního skipování řádku uvnitř agregace.

### Známá omezení
- **`sort` je čistě in-memory (`O(n)`):** neprovádí externí řazení na disk; u dat větších než dostupná RAM není vhodný.
- **Kardinalita `group` a `remove_duplicates`:** při počtu unikátních klíčů blížícím se počtu řádků (`g ≈ n`, `u ≈ n`) roste paměť až na `O(n)`.
- **Žádný obecný filter pushdown ani paralelismus:** pořadí vyhodnocení kroků přesně odpovídá deklarovanému pořadí v YAML (např. filtrace řádků před `map` ve scénáři `sales` je vlastnost zapsané pipeline, ne skrytá optimalizace).
