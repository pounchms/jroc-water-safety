# Model comparison: Qwen 2.5 14B vs. Llama 3.1 8B (2026-11-30)

Same prompt, same notes, same answer key as the main results. Only the local model changed.

| Test set | Qwen 2.5 14B | Llama 3.1 8B | Word search |
|---|---|---|---|
| ChatGPT-written notes (39) | 37 right, F1 .97 | 28 right, F1 .82 | 31 right, F1 .80 |
| Hard set (38) | 36 right, F1 .95 | 31 right, F1 .87 | 28 right, F1 .70 |

"Right" = placed at the correct site, or correctly left off the map.

**Why Llama scored lower:** it finds named sites about as well (27 vs. 28 correct placements on the ChatGPT set), but it rarely declines. It put a dot on 10 notes that should have stayed off the map (Qwen: 2), e.g. "clinging to tree on river rt bank" -> Tredegar.

**Takeaway:** the model is swappable (`set OLLAMA_MODEL=...`), but any replacement should be re-scored on these test sets first. Microsoft's Phi-4 (14B) was tried and timed out on a laptop without a full GPU.

## Reproduce
From `data\poc_location_pipeline` (Windows cmd, Ollama running):
```
set LLM_BACKEND=ollama
set OLLAMA_MODEL=llama3.1:8b
python llm_extract.py holdout
python llm_extract.py hard
```
`llm_extract.py` overwrites `llm_holdout_results.csv` / `llm_hard_results.csv`, so copy them here and restore the Qwen files from `_qwen_backup_2026-11-30` afterward.

Score any results file (from `poc_location_pipeline`, uses the same rules as `evaluate_parsers.py`):
```
python model_comparison\score_llm.py . model_comparison\llm_holdout_results_llama3.1-8b.csv model_comparison\llm_hard_results_llama3.1-8b.csv
```

## Files
- `llm_holdout_results_llama3.1-8b.csv`, `llm_hard_results_llama3.1-8b.csv`: Llama answers per note
- `score_llm.py`: scorer
- The Qwen results stay in the main folder (`llm_holdout_results.csv`, `llm_hard_results.csv`), which feed the deck and dashboard.
