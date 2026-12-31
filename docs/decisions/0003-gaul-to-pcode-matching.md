# 0003: Add p-codes by matching GAUL names, with a per-country exclusion list

## Status

Accepted — 2026-10-20. Updated 2026-12-31 for the new global p-codes format (see Update).

## Context

EVE 2.0 identifies admin units only by FAO GAUL 2024 codes and names, and FAO has no GAUL-to-COD
crosswalk. A test with hdx-python-country 4.2.3 `AdminLevel` matched all 705 ADM1 and 7,794 ADM2
GAUL units against `global_pcodes_adm_1_2.csv`, with ADM2 constrained to its ADM1 parent:

| Level | Exact | Fuzzy | None | No COD |
|---|---|---|---|---|
| ADM1 | 563 | 47 | 64 | 31 (TZA) |
| ADM2 | 6,307 | 411 | 208 | 868 (TZA, VNM) |

Fuzzy matches are right where GAUL and COD structures agree, e.g. LAO "Xekong" → "Sekong". They
are wrong where the structures diverge:

- BDI: 18 GAUL ADM1 vs 5 COD; "Mugamba" → "Makamba"
- MLI: "Bougouni" → "Loulouni"
- CAF: "Vakaga" → "Bakala"
- MDG: "Atsinanana" → "Antsiranana I"
- MMR: GAUL ADM1 is literally "Region"/"State"

## Decision

Add `admin1_pcode` (ADM1, ADM2) and `admin2_pcode` (ADM2) columns after the GAUL name columns, and
keep the GAUL columns. Skip matching for the countries in `pcode_exclude`, which leaves their
p-codes blank:

- ADM1: BDI, BFA, CAF, MDG, MLI, MMR, VNM
- ADM2: BDI, BFA, CAF, HTI, MDG, MLI, MMR

Fix known misses and mismatches with `admin_name_mappings` (e.g. CMR "Ouest" fuzzy matched "East")
and `admin_fuzzy_dont` (PHL "Maguindanao", which split in two). Set `p_coded` only on resources
with at least one p-code.

## Consequences

- After the mappings, 553/555 ADM1 and 6,519/6,605 ADM2 units in the included countries have
  p-codes (checked 2026-10-20). The rest have no COD equivalent, e.g. waterbodies, Kinshasa
  communes, and VEN Federal Dependencies islands.
- New fuzzy matches appear in the run log (`Matching (fuzzy)`) and should be spot-checked when
  FAO adds countries.
- The exclusion list needs revisiting when a COD or GAUL boundary set is updated.

## Update: new global p-codes format (2026-12-31)

The new global p-codes (e.g. `AFG.001.001`) also update some COD admin structures. Comparing full
runs with the old and new files led to these changes:

- ADM2 exclusions: add AGO (161 → 326 ADM2; "Luau" → "Léua") and PAK (160 districts → 32
  divisions; "Khairpur" → "Mirpur Khas").
- `changed_pcodes`: ADM1 p-codes of AGO.013 and AGO.018, and ADM2 p-codes of 4 KHM districts and 23
  COD territories and cities, are left blank, as at least 25% of the area of the unit changed after GAUL's boundaries.
- `admin_fuzzy_dont`: add units that are split in COD: AGO "Cuando Cubango", NAM "Kabbe",
  "Karasburg", "Ondangwa" and "Opuwo", TZA "Arumeru".
- Parent codes in `admin_name_mappings` keys must be in the new format. Old p-codes as values
  still work.

TZA is now in the global p-codes: all 31 ADM1 match, but some ADM2 don't, e.g. "Kigamboni" and
waterbodies.
