# DataPipe — ověření akceptační matice a čisté instalace (C7a / R03)

## 1. Evidence čisté instalace (R03)

- **Ověřený commit SHA:** `fbb9a9f` (`main`, po mergi D7a / PR #29)
- **Prostředí:** Windows, Python `3.14.7`, čisté virtuální prostředí `.venv-verify` mimo kořen repozitáře
- **Nainstalované balíčky (`pip install -e ".[dev]"` podle `README.md`):**
  - `datapipe==0.1.0` (`datapipe.__file__` → `.../DataPipe/src/datapipe/__init__.py`)
  - `pyyaml==6.0.4`
  - `pytest==9.2.0`

### Provedené příkazy a skutečné výsledky

| Kontrola | Příkaz | Výsledek |
|---|---|---|
| CLI nápověda | `python -m datapipe --help` | Exit `0`, vypsána nápověda `usage: datapipe [-h] config` |
| Celá sada testů | `python -m pytest tests -q --strict-markers` | Exit `0`, **`650 passed in 20.46s`** (`0 failed`, `0 skipped`, `0 xfailed`) |
| Scénář `sales` (kopie v čisté složce) | `python -m datapipe .../sales/pipeline.yaml` | Exit `0`, `OK output=.../sales/result.json written=2 skipped=0` |
| Scénář `logs` (kopie v čisté složce) | `python -m datapipe .../logs/pipeline.yaml` | Exit `0`, `OK output=.../logs/result.json written=2 skipped=0` |
| Scénář `people` + plugin (kopie v čisté složce) | `python -m datapipe .../people/pipeline.yaml` | Exit `0`, `OK output=.../people/result.csv written=2 skipped=0` |
| Chybný vstup (neexistující YAML) | `python -m datapipe .../nonexistent.yaml` | Exit `1`, `ERROR ConfigError: Cannot read configuration file ...` (bez tracebacku) |

---

## 2. Mapa všech 54 ID akceptační matice (`A01–R03`)

Primární vlastnictví odpovídá společnému plánu (§4.3). Každé ID je mapováno na skutečný, spuštěný `pytest` uzel (případně doplněný o dokumentaci `D`).

### Scénáře a formáty (`A01–A10`)

| ID | Primární úkol | Skutečný test (`nodeID`) | Dokumentace (`D`) | Stav |
|---|---|---|---|---|
| A01 | C4 | `tests/integration/test_sales.py::test_sales_scenario_runner_produces_exact_golden_json`, `tests/acceptance/test_cli_reproducibility.py::test_a01_sales_subprocess_from_foreign_cwd` | `README.md` | PASS |
| A02 | C4 | `tests/integration/test_logs.py::test_logs_scenario_runner_produces_exact_golden_json`, `tests/acceptance/test_cli_reproducibility.py::test_a02_logs_subprocess_from_foreign_cwd` | `README.md` | PASS |
| A03 | D5 | `tests/integration/test_people.py::test_people_scenario_matches_golden_csv`, `tests/integration/test_people.py::test_people_cli_from_foreign_cwd` | `README.md` | PASS |
| A04 | C2 | `tests/unit/test_csv_source.py::test_csv_source_parses_quotes_delimiters_multiline_unicode_and_empty_cells`, `tests/integration/test_vertical_csv.py::test_csv_vertical_to_csv_from_foreign_cwd_via_cli` | — | PASS |
| A05 | C6 | `tests/acceptance/test_cli_errors_and_formats.py::test_a05_csv_to_json_and_jsonl_to_csv_native_types_subprocess` | — | PASS |
| A06 | C2 | `tests/unit/test_csv_source.py::test_csv_source_parses_quotes_delimiters_multiline_unicode_and_empty_cells`, `tests/unit/test_csv_source.py::test_csv_source_bad_row_length_strict_vs_skip` | — | PASS |
| A07 | C3 | `tests/unit/test_jsonl_source.py::test_jsonl_source_empty_file_yields_zero_records`, `tests/unit/test_jsonl_source.py::test_jsonl_source_invalid_lines_strict_vs_skip` | — | PASS |
| A08 | D2 | `tests/unit/test_sinks.py::test_csv_empty_stream_with_known_schema_is_header_only`, `tests/unit/test_sinks.py::test_csv_empty_stream_with_unknown_schema_is_output_error_without_file`, `tests/integration/test_schema_integration.py::test_b5_a08_empty_dynamic_jsonl_to_csv_raises_output_error_without_target` | — | PASS |
| A09 | C5 | `tests/acceptance/test_cli_reproducibility.py::test_a09_relative_source_output_and_plugins_dir_from_foreign_cwd` | `README.md` | PASS |
| A10 | D3 | `tests/integration/test_sink_integration.py::test_same_input_and_output_file_is_rejected_before_reading`, `tests/integration/test_sink_integration.py::test_jsonl_to_csv_writes_flat_scalars_as_text`, `tests/acceptance/test_output_plugin_acceptance.py::test_same_input_and_output_is_rejected_and_input_kept` | — | PASS |

### Transformace a agregace (`T01–T13`)

| ID | Primární úkol | Skutečný test (`nodeID`) | Dokumentace (`D`) | Stav |
|---|---|---|---|---|
| T01 | B3 | `tests/unit/test_row_steps.py::test_b3_t01_filter_all_binary_operators_and_type_categories`, `tests/unit/test_row_steps.py::test_b3_t01_filter_is_null_and_is_not_null`, `tests/unit/test_plan.py::test_b1_t01_rejects_invalid_filter_configs` | — | PASS |
| T02 | B2 | `tests/unit/test_row_steps.py::test_b2_t02_rename_and_select_preserve_data_and_origin`, `tests/unit/test_row_steps.py::test_b2_t02_select_rejects_missing_column_strict_and_skip`, `tests/unit/test_plan.py::test_b1_t02_rejects_empty_or_duplicate_select_columns` | — | PASS |
| T03 | B2 | `tests/unit/test_row_steps.py::test_b2_t03_rename_noop_and_collision_and_missing_column` | — | PASS |
| T04 | B2 | `tests/unit/test_value_steps.py::test_b2_t04_map_to_int_converts_valid_values`, `tests/unit/test_value_steps.py::test_b2_t04_map_to_float_rejects_integer_overflow`, `tests/unit/test_value_steps.py::test_b2_t04_map_to_string_rejects_non_strings`, `tests/unit/test_value_steps.py::test_b2_t04_map_text_operations` | — | PASS |
| T05 | A2 | `tests/unit/test_expression.py::test_parse_and_evaluate_valid_arithmetic_expressions`, `tests/unit/test_expression.py::test_make_calculate_transform_collision_and_errors_in_strict_and_skip` | `docs/ALGORITHMS.md` | PASS |
| T06 | B3 | `tests/unit/test_behavior_proofs.py::test_b6_t06_dedup_full_record_and_multi_key_typed_keys_ignore_origin` | — | PASS |
| T07 | B3 | `tests/unit/test_sort_step.py::test_sort_asc_and_desc_with_stability`, `tests/unit/test_sort_step.py::test_sort_multi_key_lexicographic_order_and_empty_input`, `tests/unit/test_sort_step.py::test_sort_rejects_null_bool_mixed_types_and_missing_column_in_strict_and_skip` | — | PASS |
| T08 | B3 | `tests/unit/test_row_steps.py::test_b2_t03_t08_limit_keeps_at_most_requested_and_handles_n_greater_than_length`, `tests/unit/test_plan.py::test_b1_e04_t08_rejects_invalid_limit_count` | — | PASS |
| T09 | B4 | `tests/unit/test_group_steps.py::test_b4_t09_single_and_multi_key_grouping_preserves_first_occurrence_order`, `tests/unit/test_group_steps.py::test_b4_t09_null_group_key_and_typed_keys_distinguish_int_float_bool_str`, `tests/unit/test_group_steps.py::test_b4_t09_empty_input_emits_no_groups_and_no_fake_zero_count` | — | PASS |
| T10 | B4 | `tests/unit/test_group_steps.py::test_b4_t10_count_counts_all_rows_and_forbids_column_before_source_next` | — | PASS |
| T11 | B4 | `tests/unit/test_group_steps.py::test_b4_t11_sum_min_max_average_individually_types_negatives_and_single_item`, `tests/unit/test_group_steps.py::test_b4_t11_numeric_aggregations_reject_non_numeric_and_null`, `tests/unit/test_group_steps.py::test_b4_t11_missing_aggregate_column_and_overflow_use_aggregate_context` | — | PASS |
| T12 | B4 | `tests/unit/test_group_steps.py::test_b4_t12_multiple_aggregations_order_aliases_and_collisions_before_next` | — | PASS |
| T13 | B5 | `tests/integration/test_schema_integration.py::test_b5_t13_group_aggregate_sort_select_limit_preserves_order_and_types`, `tests/integration/test_schema_integration.py::test_b5_t13_post_aggregation_continues_with_rows_steps_including_plugin_and_regroup` | — | PASS |

### Chyby, režimy a výstupní bezpečnost (`E01–E16`)

| ID | Primární úkol | Skutečný test (`nodeID`) | Dokumentace (`D`) | Stav |
|---|---|---|---|---|
| E01 | A3 | `tests/unit/test_cli.py::test_cli_e01_invalid_config_returns_1_without_traceback_or_output`, `tests/acceptance/test_cli_errors_and_formats.py::test_e01_to_e04_config_and_plan_errors_fail_before_source_open` | — | PASS |
| E02 | B1 | `tests/unit/test_plan.py::test_b1_e02_rejects_unknown_steps_and_malformed_step_shapes`, `tests/acceptance/test_cli_errors_and_formats.py::test_e01_to_e04_config_and_plan_errors_fail_before_source_open[e02_unknown_step-yaml_text2-ERROR PlanError:]` | — | PASS |
| E03 | A2 | `tests/unit/test_expression.py::test_parse_expression_rejects_disallowed_or_invalid_constructs_e03`, `tests/acceptance/test_cli_errors_and_formats.py::test_e01_to_e04_config_and_plan_errors_fail_before_source_open[e03_forbidden_expression-yaml_text3-ERROR PlanError:]` | `docs/ALGORITHMS.md` | PASS |
| E04 | B1 | `tests/unit/test_plan.py::test_b1_e02_rejects_invalid_group_aggregate_sequences`, `tests/acceptance/test_cli_errors_and_formats.py::test_e01_to_e04_config_and_plan_errors_fail_before_source_open[e04_aggregate_without_group-yaml_text4-ERROR PlanError:]` | — | PASS |
| E05 | B6 | `tests/unit/test_behavior_proofs.py::test_b6_e05_missing_column_across_every_operation_strict_and_skip`, `tests/unit/test_behavior_proofs.py::test_b6_e05_missing_column_in_runner_strict_no_target_skip_exact_summary` | — | PASS |
| E06 | C6 | `tests/acceptance/test_cli_errors_and_formats.py::test_e06_csv_bad_length_and_jsonl_bad_line_strict_vs_skip_subprocess` | — | PASS |
| E07 | B6 | `tests/unit/test_behavior_proofs.py::test_b6_e07_conversions_types_and_div_zero_match_run_summary_in_skip`, `tests/acceptance/test_cli_errors_and_formats.py::test_e07_conversion_and_division_by_zero_strict_vs_skip_subprocess` | — | PASS |
| E08 | B6 | `tests/unit/test_behavior_proofs.py::test_b6_e08_sort_discards_invalid_rows_before_locking_categories_or_buffering`, `tests/unit/test_behavior_proofs.py::test_b6_e08_group_aggregate_snapshot_unchanged_after_bad_row_skip`, `tests/unit/test_group_steps.py::test_b4_e08_transactional_skip_preserves_accumulators_and_first_valid_order` | — | PASS |
| E09 | C6 | `tests/acceptance/test_cli_errors_and_formats.py::test_e09_fatal_missing_input_invalid_utf8_and_unwritable_output_even_in_skip` | — | PASS |
| E10 | D4 | `tests/unit/test_plugin_discovery.py::test_broken_file_is_fatal_even_when_unused`, `tests/unit/test_plugin_discovery.py::test_duplicate_name_in_one_file_is_plugin_error`, `tests/unit/test_plugin_discovery.py::test_plugin_cannot_override_builtin_step`, `tests/acceptance/test_output_plugin_acceptance.py::test_plugin_loading_errors_stop_before_the_source_is_opened` | — | PASS |
| E11 | D4 | `tests/unit/test_plugin_contract.py::test_plugin_data_error_fails_in_strict`, `tests/unit/test_plugin_contract.py::test_plugin_data_error_is_skipped_once_at_plugin_step_in_skip`, `tests/acceptance/test_output_plugin_acceptance.py::test_plugin_data_error_in_skip_reports_plugin_step_and_input_line` | — | PASS |
| E12 | D1 | `tests/unit/test_atomic.py::test_replaces_old_content_completely`, `tests/unit/test_atomic.py::test_replace_failure_keeps_old_target_and_removes_temp`, `tests/acceptance/test_output_plugin_acceptance.py::test_injected_output_fault_keeps_old_target` | `docs/ARCHITECTURE.md` | PASS |
| E13 | A3 | `tests/unit/test_cli.py::test_cli_success_and_skip_reporting_format_e13`, `tests/acceptance/test_cli_reproducibility.py::test_e13_exit_codes_0_skip_1_expected_error_and_2_argparse` | `README.md` | PASS |
| E14 | A3 | `tests/unit/test_cli.py::test_cli_e14_does_not_swallow_unexpected_internal_exception`, `tests/acceptance/test_cli_errors_and_formats.py::test_e01_to_e04_config_and_plan_errors_fail_before_source_open` | — | PASS |
| E15 | D2 | `tests/unit/test_sinks.py::test_csv_changed_columns_after_first_record_fail_in_strict`, `tests/unit/test_sinks.py::test_csv_skip_mode_reports_each_bad_record_once_and_keeps_header`, `tests/acceptance/test_output_plugin_acceptance.py::test_changed_columns_in_skip_skip_exactly_those_records` | — | PASS |
| E16 | D4 | `tests/unit/test_plugin_contract.py::test_contract_violation_is_fatal_plugin_error_in_both_modes`, `tests/acceptance/test_output_plugin_acceptance.py::test_plugin_contract_violation_is_fatal_in_both_modes` | — | PASS |

### Pluginy, línost a reprodukovatelnost (`P01–P03`, `L01–L09`, `R01–R03`)

| ID | Primární úkol | Skutečný test (`nodeID`) | Dokumentace (`D`) | Stav |
|---|---|---|---|---|
| P01 | D5 | `tests/integration/test_people.py::test_people_scenario_matches_golden_csv`, `tests/integration/test_people.py::test_people_cli_from_foreign_cwd` | `README.md` | PASS |
| P02 | D4 | `tests/unit/test_plugin_discovery.py::test_only_direct_public_py_files_are_loaded`, `tests/unit/test_plugin_discovery.py::test_files_are_imported_in_name_order`, `tests/unit/test_plugin_discovery.py::test_empty_existing_directory_is_valid_and_returns_a_new_registry`, `tests/unit/test_plugin_discovery.py::test_missing_directory_is_plugin_error` | `docs/ARCHITECTURE.md` | PASS |
| P03 | D4 | `tests/unit/test_plugin_contract.py::test_plugin_returns_new_record_with_same_origin`, `tests/unit/test_plugin_contract.py::test_plugin_between_group_and_aggregate_is_rejected_before_data` | `docs/ARCHITECTURE.md` | PASS |
| L01 | A4 | `tests/integration/test_vertical_csv.py::test_l01_lazy_limit_2_stops_without_exhausting_upstream`, `tests/integration/test_vertical_csv.py::test_l01_limit_0_reads_zero_data_rows_and_allows_csv_header`, `tests/integration/test_vertical_csv.py::test_l01_real_csv_source_limit_2_does_not_read_remaining_rows` | — | PASS |
| L02 | B6 | `tests/unit/test_behavior_proofs.py::test_b6_l02_filter_with_downstream_limit_stops_on_infinite_generator` | — | PASS |
| L03 | A5 | `tests/integration/test_lazy_runtime.py::test_l03_runner_closes_instrumented_source_for_all_four_endings`, `tests/integration/test_lazy_runtime.py::test_l03_real_file_handles_close_across_four_endings_and_repeated_runs`, `tests/integration/test_lazy_runtime.py::test_l03_execution_close_is_idempotent_before_and_after_iteration` | — | PASS |
| L04 | B6 | `tests/unit/test_behavior_proofs.py::test_b6_l04_sort_blocks_until_full_eof_before_first_output`, `tests/unit/test_sort_step.py::test_sort_l04_exhausts_counting_iterator_before_first_yield` | `docs/ALGORITHMS.md`, `docs/ARCHITECTURE.md` | PASS |
| L05 | B6 | `tests/unit/test_behavior_proofs.py::test_b6_l05_dedup_emits_immediately_while_group_blocks_until_eof`, `tests/unit/test_group_steps.py::test_b4_l05_l08_l09_blocking_until_eof_downstream_close_and_upstream_errors` | `docs/ALGORITHMS.md`, `docs/ARCHITECTURE.md` | PASS |
| L06 | A5 | `tests/integration/test_skip_boundaries.py::test_l06_skip_to_limit_exact_pull_trace_and_no_duplicate_skips`, `tests/integration/test_skip_boundaries.py::test_l06_strict_mode_fails_with_exit_1_no_target_and_closed_source` | — | PASS |
| L07 | C6 | `tests/acceptance/test_cli_errors_and_formats.py::test_l07_skip_bad_rows_into_sort_and_fatal_unclosed_quote_and_utf8` | — | PASS |
| L08 | A5 | `tests/integration/test_skip_boundaries.py::test_l08_case1_real_sources_handle_own_raw_row_error_locally`, `tests/integration/test_skip_boundaries.py::test_l08_case2_unhandled_upstream_data_error_propagates_without_local_skip`, `tests/integration/test_skip_boundaries.py::test_l08_case3_consumer_throw_into_yield_propagates_without_skip` | — | PASS |
| L09 | A5 | `tests/integration/test_aggregate_identity.py::test_l09_two_groups_carry_synthetic_identity_not_source_line`, `tests/integration/test_aggregate_identity.py::test_l09_second_group_error_counts_as_one_skip_in_downstream_and_output`, `tests/integration/test_aggregate_identity.py::test_l09_all_rows_skipped_json_csv_static_and_a08_dynamic_jsonl` | — | PASS |
| R01 | C5 | `tests/acceptance/test_cli_reproducibility.py::test_r01_determinism_across_pythonhashseed_and_repeated_runs` | — | PASS |
| R02 | C5 | `tests/acceptance/test_cli_reproducibility.py::test_r02_isolated_runner_executions_do_not_leak_plugins_or_skip_stats` | — | PASS |
| R03 | C7a | Čistá instalace v `.venv-verify` dle `README.md` (viz sekce 1 výše: `pip install -e ".[dev]"`, `650 passed`, 3 ukázky + 1 chybný vstup) | `README.md` | PASS |
