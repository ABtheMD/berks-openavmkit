import json as _json

import openavmkit.pipeline as pipeline

from openavmkit.settings_gen.contracts import (
    ColumnProfile,
    GroupProfile,
    KeyPrefixRel,
    FileProfile,
    ColumnMapping,
    CorpusProfile,
)
from openavmkit.settings_gen import aliases as alias_mod
from openavmkit.settings_gen import mapper as mapper_mod
from openavmkit.settings_gen import profiler as profiler_mod
from openavmkit import settings_generator as gen
from openavmkit.utilities.settings import load_settings


def test_contracts_instantiate():
    col = ColumnProfile(
        source_name="HEATED_AREA", dtype="float", null_pct=0.1,
        cardinality=900, cardinality_ratio=0.9, samples=[1200.0, 1500.0],
    )
    grp = GroupProfile(base="SALEPR", members=["SALEPR1", "SALEPR2"], dtypes=["float", "float"])
    kp = KeyPrefixRel(granular="catastro", truncated="parcel")
    fp = FileProfile(
        path="in/parcels.csv", handle="parcels", role="parcels",
        is_embedded_sales=False, role_reason="largest tabular w/ key",
        role_confidence=0.8, columns=[col], has_geometry=False, crs=None,
        row_count_est=50000, sale_signal=False, numbered_groups=[grp],
        latlon_cols=None, key_prefix_rel=kp,
    )
    mapping = ColumnMapping(
        source_col="HEATED_AREA", canonical="bldg_area_finished_sqft",
        confidence=0.95, reason="alias", dtype="float", coercion=None,
    )
    corpus = CorpusProfile(files=[fp], missing_target=False, missing_target_cause="none")

    assert fp.columns[0].source_name == "HEATED_AREA"
    assert corpus.files[0].handle == "parcels"
    assert mapping.canonical == "bldg_area_finished_sqft"
    assert corpus.missing_target_cause == "none"


def test_load_aliases_returns_canonical_to_tokens():
    table = alias_mod.load_aliases()
    # canonical -> list of normalized source tokens
    assert isinstance(table, dict)
    assert "bldg_area_finished_sqft" in table
    assert "heated_area" in table["bldg_area_finished_sqft"]
    assert "sfla" in table["bldg_area_finished_sqft"]
    # Spanish + camelCase coverage
    assert "barrio" in table["neighborhood"]
    assert "sqft_main" in table["bldg_area_finished_sqft"]


def test_build_alias_lookup_inverts_table():
    table = {"key": ["parid", "pin"], "sale_price": ["salesamt"]}
    lookup = alias_mod.build_alias_lookup(table)
    assert lookup["parid"] == "key"
    assert lookup["pin"] == "key"
    assert lookup["salesamt"] == "sale_price"


def test_normalize_name_handles_all_conventions():
    assert mapper_mod.normalize_name("HEATED_AREA") == "heated_area"
    assert mapper_mod.normalize_name("  SALE_DATE  ") == "sale_date"
    # camelCase splitting
    assert mapper_mod.normalize_name("SQFTmain") == "sqft_main"
    assert mapper_mod.normalize_name("YearBuilt") == "year_built"
    assert mapper_mod.normalize_name("Roll_ImpValue") == "roll_imp_value"
    # spanish stays intact, lowercased
    assert mapper_mod.normalize_name("Municipio") == "municipio"
    # dashes/spaces collapse to single underscore
    assert mapper_mod.normalize_name("num catastro") == "num_catastro"
    assert mapper_mod.normalize_name("center-lat") == "center_lat"


def _dd_min():
    # minimal data-dictionary slice for scoring tests
    return {
        "bldg_area_finished_sqft": {"name": "Building finished area in square feet", "type": "number"},
        "sale_price": {"name": "Sale price", "type": "number"},
        "neighborhood": {"name": "Neighborhood", "type": "string"},
        "key": {"name": "Primary key", "type": "string"},
    }


def test_score_candidates_exact_and_alias_and_fuzzy():
    dd = _dd_min()
    lookup = {"heated_area": "bldg_area_finished_sqft", "barrio": "neighborhood"}

    # exact normalized-name match -> 1.0
    best = mapper_mod.score_candidates("sale_price", dd, lookup)[0]
    assert best[0] == "sale_price" and best[1] == 1.0

    # alias hit -> 0.95
    best = mapper_mod.score_candidates("HEATED_AREA", dd, lookup)[0]
    assert best[0] == "bldg_area_finished_sqft" and best[1] == 0.95

    # spanish alias hit
    best = mapper_mod.score_candidates("Barrio", dd, lookup)[0]
    assert best[0] == "neighborhood"

    # fuzzy against name/description -> between 0 and 0.85
    best = mapper_mod.score_candidates("neighborhd", dd, lookup)[0]
    assert best[0] == "neighborhood" and 0.0 < best[1] <= 0.85


def _profile(cols):
    # cols: list of (name, dtype)
    return FileProfile(
        path="in/p.csv", handle="parcels", role="parcels", is_embedded_sales=False,
        role_reason="", role_confidence=1.0,
        columns=[ColumnProfile(n, d, 0.0, 10, 0.5, []) for n, d in cols],
        has_geometry=False, crs=None, row_count_est=100, sale_signal=False,
    )


def test_map_columns_threshold_and_unmapped():
    dd = _dd_min()
    lookup = {"heated_area": "bldg_area_finished_sqft"}
    prof = _profile([("HEATED_AREA", "float"), ("WHATSIT_XYZ", "string")])
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    by_src = {m.source_col: m for m in result}
    assert by_src["HEATED_AREA"].canonical == "bldg_area_finished_sqft"
    assert by_src["WHATSIT_XYZ"].canonical is None  # below threshold -> unmapped


def test_map_columns_dtype_override_emits_coercion():
    dd = {"bldg_year_built": {"name": "Year built", "type": "number"}}
    lookup = {"year_built": "bldg_year_built"}
    prof = _profile([("YearBuilt", "string")])  # strong name, wrong dtype
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    m = result[0]
    assert m.canonical == "bldg_year_built"
    assert m.coercion == "asint"


def test_map_columns_one_to_one_guard():
    dd = {"bldg_area_finished_sqft": {"name": "Finished area", "type": "number"}}
    lookup = {"heated_area": "bldg_area_finished_sqft", "sfla": "bldg_area_finished_sqft"}
    prof = _profile([("HEATED_AREA", "float"), ("SFLA", "float")])
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    mapped = [m for m in result if m.canonical == "bldg_area_finished_sqft"]
    assert len(mapped) == 1  # only the highest-confidence claimant wins
    losers = [m for m in result if m.canonical is None]
    assert len(losers) == 1


def test_map_columns_key_forced_to_string():
    dd = {"key": {"name": "Primary key", "type": "string"}}
    lookup = {"parid": "key"}
    prof = _profile([("PARID", "int")])
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    assert result[0].canonical == "key"
    assert result[0].dtype == "string"


def test_discover_files_and_handles(tmp_path):
    (tmp_path / "parcels.csv").write_text("a,b\n1,2\n")
    (tmp_path / "sale.csv").write_text("a,b\n1,2\n")
    geo = tmp_path / "geo"
    geo.mkdir()
    (geo / "parcels.parquet").write_bytes(b"")  # presence only
    (tmp_path / "notes.txt").write_text("ignore me")

    found = profiler_mod.discover_files(str(tmp_path))
    rels = sorted(p[1] for p in found)  # (abspath, handle)
    assert "parcels" in rels
    assert "sale" in rels
    assert "geo_parcels" in rels
    assert all("notes" not in r for r in rels)


def test_derive_handle():
    assert profiler_mod.derive_handle("geo/parcels.parquet") == "geo_parcels"
    assert profiler_mod.derive_handle("sale.csv") == "sale"
    assert profiler_mod.derive_handle("Building.CSV") == "building"


def test_profile_file_csv(tmp_path):
    p = tmp_path / "p.csv"
    p.write_text(
        "KEY,SALE_PRICE,SALE_DATE,NOTE\n"
        "001,100000,2025-01-01,foo\n"
        "002,,2025-02-01,bar\n"
        "003,150000,2025-03-01,foo\n"
    )
    prof = profiler_mod.profile_file(str(p), handle="p", sample_rows=1000)
    cols = {c.source_name: c for c in prof.columns}
    assert set(cols) == {"KEY", "SALE_PRICE", "SALE_DATE", "NOTE"}
    assert cols["SALE_PRICE"].dtype == "float"
    assert cols["SALE_PRICE"].null_pct > 0.0     # one blank
    assert cols["NOTE"].cardinality == 2          # foo, bar
    assert prof.has_geometry is False
    assert prof.row_count_est >= 3


def test_detect_numbered_groups():
    names = ["SALEPR1", "SALEPR2", "SALEPR3", "KEY", "TYPE1", "TYPE2"]
    groups = profiler_mod.detect_numbered_groups(names, min_size=3)
    bases = {g.base for g in groups}
    assert "SALEPR" in bases          # size 3 qualifies
    assert "TYPE" not in bases        # size 2 below min_size


def test_detect_sale_signal_and_latlon_and_keyprefix():
    prof = _profile([
        ("CATASTRO", "string"), ("PARCEL", "string"),
        ("SALESAMT", "float"), ("SALESDT", "datetime"),
        ("CENTER_LAT", "float"), ("CENTER_LON", "float"),
    ])
    # set sample values so key-prefix detection can see the truncation relation
    by = {c.source_name: c for c in prof.columns}
    by["CATASTRO"].samples = ["143-087-733-13-000", "126-044-024-10-001"]
    by["PARCEL"].samples = ["143-087-733-13", "126-044-024-10"]

    assert profiler_mod.detect_sale_signal(prof) is True
    assert profiler_mod.detect_latlon_cols(prof) == ("CENTER_LAT", "CENTER_LON")
    rel = profiler_mod.detect_key_prefix(prof)
    assert rel is not None and rel.granular == "CATASTRO" and rel.truncated == "PARCEL"


def _fp(handle, cols, has_geom=False, rows=100, sale_signal=False):
    return FileProfile(
        path=f"in/{handle}", handle=handle, role=None, is_embedded_sales=False,
        role_reason="", role_confidence=0.0,
        columns=[ColumnProfile(n, d, 0.0, 10, 0.5, []) for n, d in cols],
        has_geometry=has_geom, crs=None, row_count_est=rows, sale_signal=sale_signal,
    )


def test_assign_roles_separate_files():
    parcels = _fp("parcels", [("KEY", "string"), ("HEATED_AREA", "float")], rows=5000)
    sales = _fp("sale", [("KEY", "string"), ("SALE_PRICE", "float"), ("SALE_DATE", "datetime")], rows=2000, sale_signal=True)
    geo = _fp("geo_parcels", [("KEY", "string")], has_geom=True, rows=5000)
    corpus = profiler_mod.assign_roles([parcels, sales, geo])
    roles = {f.handle: f.role for f in corpus.files}
    assert roles["parcels"] == "parcels"
    assert roles["sale"] == "sales"
    assert roles["geo_parcels"] == "geo_parcels"
    assert corpus.missing_target is False


def test_assign_roles_embedded_sales_dual_role():
    cama = _fp("cama", [("PARID", "string"), ("SFLA", "float"), ("PRICE", "float"), ("SALEDT", "datetime")], rows=9000, sale_signal=True)
    geo = _fp("geo_parcels", [("PARID", "string")], has_geom=True, rows=9000)
    corpus = profiler_mod.assign_roles([cama, geo])
    cama_p = [f for f in corpus.files if f.handle == "cama"][0]
    assert cama_p.role == "parcels"
    assert cama_p.is_embedded_sales is True
    assert corpus.missing_target is False


def test_assign_roles_missing_target_non_disclosure():
    parcels = _fp("parcels", [("AIN", "string"), ("SQFTMAIN", "float"), ("ROLL_IMPVALUE", "float")], rows=9000)
    corpus = profiler_mod.assign_roles([parcels])
    assert corpus.missing_target is True
    assert corpus.missing_target_cause == "non_disclosure"


def test_assign_roles_missing_target_geometry_only():
    geo = _fp("geo_parcels", [("NUM_CATASTRO", "string")], has_geom=True, rows=9000)
    corpus = profiler_mod.assign_roles([geo])
    assert corpus.missing_target is True
    assert corpus.missing_target_cause == "geometry_only"


def test_build_locality_parses_slug():
    loc = gen.build_locality("us-nc-guilford", units="imperial", center=None)
    assert loc["slug"] == "us-nc-guilford"
    assert loc["state"] == "NC"
    assert loc["units"] == "imperial"
    # non-standard slug (no state) still works
    loc2 = gen.build_locality("pr-catastro", units="imperial", center=None)
    assert loc2["slug"] == "pr-catastro"


def test_build_data_load_entry_emits_dtypes_and_unmapped():
    cols = [
        ColumnMapping("GDV_REID", "key", 0.95, "alias", "string", None),
        ColumnMapping("HEATED_AREA", "bldg_area_finished_sqft", 0.95, "alias", "float", None),
        ColumnMapping("MYSTERY", None, 0.2, "unmapped", None, None),
    ]
    fp = _fp("parcels", [("GDV_REID", "string"), ("HEATED_AREA", "float"), ("MYSTERY", "string")])
    fp.role = "parcels"
    entry = gen.build_data_load_entry(fp, cols, filename="parcels.csv")
    assert entry["filename"] == "parcels.csv"
    assert entry["load"]["key"] == ["GDV_REID", "string"]
    assert entry["load"]["bldg_area_finished_sqft"] == ["HEATED_AREA", "float"]
    assert "MYSTERY" in entry["__unmapped"]


def test_unit_table_calc():
    assert gen.unit_calc("TOTAL_ACRES", "acres", "imperial") == ["*", "TOTAL_ACRES", 43560]
    assert gen.unit_calc("CUERDAS", "cuerdas", "imperial") == ["*", "CUERDAS", 42306.96]
    assert gen.unit_calc("CUERDAS", "cuerdas", "metric") == ["*", "CUERDAS", 3930.4]


def test_collapse_unmapped_groups():
    unmapped = ["TYPE1", "TYPE2", "TYPE3", "FOO"]
    groups = [GroupProfile("TYPE", ["TYPE1", "TYPE2", "TYPE3"], [])]
    collapsed, leftover = gen.collapse_unmapped_groups(unmapped, groups)
    assert "__unmapped_group_TYPE" in collapsed
    assert leftover == ["FOO"]


def test_build_embedded_sales_entry():
    cols = [
        ColumnMapping("PARID", "key", 0.95, "alias", "string", None),
        ColumnMapping("PRICE", "sale_price", 0.95, "alias", "float", None),
        ColumnMapping("SALEDT", "sale_date", 0.95, "alias", "datetime", None),
        ColumnMapping("SFLA", "bldg_area_finished_sqft", 0.95, "alias", "float", None),
    ]
    entry = gen.build_embedded_sales_entry(cols, filename="cama.csv")
    assert entry["filename"] == "cama.csv"
    assert "sale_price" in entry["load"]
    assert "sale_date" in entry["load"]
    # FIX #13: building area IS carried so vacant_sale can be inferred (other
    # characteristics still stay on the parcels entry).
    assert "bldg_area_finished_sqft" in entry["load"]
    assert entry["dupes"] == "$$ref.dupes_sales"


def test_build_modeling_and_analysis_defaults():
    mapped_canon = {
        "bldg_area_finished_sqft", "land_area_sqft", "bldg_age_years",
        "neighborhood", "sale_price",
    }
    modeling = gen.build_modeling(mapped_canon)
    assert "default" in modeling["models"]["main"]
    assert "bldg_area_finished_sqft" in modeling["models"]["main"]["default"]["ind_vars"]
    assert set(modeling["instructions"]["main"]["run"]) >= {"assessor", "mra", "xgboost"}


def test_missing_target_warning_block():
    warn = gen.missing_target_warning("non_disclosure", state="CA")
    assert "non-disclosure" in warn.lower()
    warn2 = gen.missing_target_warning("geometry_only", state=None)
    assert "no characteristics" in warn2.lower() or "spatial" in warn2.lower()


def _write_guilford_like(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "GDV_REID,LOCATION_ADDR,TOTAL_ACRES,TOTAL_LAND_VALUE_ASSESSED\n"
        "001,123 Main St,0.25,50000\n002,456 Oak Ave,0.5,80000\n"
        "003,789 Elm,1.0,120000\n"
    )
    (tmp_path / "sale.csv").write_text(
        "REID,SALE_DATE,SALE_PRICE,HEATED_AREA\n"
        "001,2025-01-01,200000,1500\n002,2025-02-01,300000,2000\n"
        "003,2025-03-01,450000,2600\n"
    )


def test_generate_settings_end_to_end_loads(tmp_path):
    _write_guilford_like(tmp_path)
    out = tmp_path / "settings.json"
    settings = gen.generate_settings(
        str(tmp_path),
        slug="us-nc-test",
        out_path=str(out),
        write=True,
    )

    # structural expectations
    assert "data" in settings and "load" in settings["data"]
    assert out.exists()

    # the generated file must load through the real preprocessor without error
    loaded = load_settings(str(out))
    assert loaded is not None
    assert loaded["locality"]["slug"] == "us-nc-test"

    # parcels + sales roles wired into merge
    raw = _json.loads(out.read_text())
    assert "parcels" in raw["data"]["load"]
    assert any("sale" in h for h in raw["data"]["load"])


def test_shape_berks_embedded_and_groups(tmp_path):
    (tmp_path / "cama.csv").write_text(
        "PARID,SFLA,YRBLT,PRICE,SALEDT,SALEPR1,SALEPR2,SALEPR3,TYPE1,TYPE2,TYPE3\n"
        "1,1500,1990,200000,2025-01-01,200000,180000,150000,A,B,C\n"
        "2,1800,2001,250000,2025-02-01,250000,240000,230000,A,B,C\n"
        "3,2000,2010,300000,2025-03-01,300000,290000,280000,A,B,C\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-pa-test", write=False)
    load = settings["data"]["load"]
    assert "cama" in load
    # dual-role produced a sales entry
    assert "cama_sales" in load
    assert "sale_price" in load["cama_sales"]["load"]
    # numbered groups collapsed
    assert any(k.startswith("__unmapped_group_") for k in load["cama"])


def test_shape_la_non_disclosure(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "AIN,SQFTmain,YearBuilt,Roll_LandValue,Roll_ImpValue\n"
        "1,1500,1990,50000,150000\n2,1800,2001,60000,180000\n3,2000,2010,70000,210000\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-ca-test", write=False)
    assert "__warning" in settings
    assert "non-disclosure" in settings["__warning"].lower()
    # camelCase still mapped
    load = settings["data"]["load"]["parcels"]["load"]
    assert "bldg_area_finished_sqft" in load     # SQFTmain
    assert "bldg_year_built" in load             # YearBuilt


def test_shape_pr_spanish_units_keyprefix(tmp_path):
    (tmp_path / "sales.csv").write_text(
        "catastro,parcel,salesamt,salesdt\n"
        "143-087-733-13-000,143-087-733-13,80000,2025-09-24\n"
        "126-044-024-10-001,126-044-024-10,104000,2025-10-17\n"
        "017-044-545-58-000,017-044-545-58,525000,2025-10-22\n"
    )
    (tmp_path / "calificacion.csv").write_text(
        "num_catastro,barrio,municipio,cali,cuerdas\n"
        "143-087-733-13-000,Sabana,Bayamon,R1,2.5\n"
        "126-044-024-10-001,Pueblo,Ponce,C1,1.0\n"
        "017-044-545-58-000,Playa,Loiza,R2,3.0\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="pr-test", write=False)
    cal = settings["data"]["load"]["calificacion"]["load"]
    assert cal["neighborhood"] == "barrio"       # plain rename (string)
    assert cal["city"] == "municipio"


def test_shape_philadelphia_dtype_coercion(tmp_path):
    (tmp_path / "opa.csv").write_text(
        "parcel_number,sale_price,sale_date,total_livable_area,year_built\n"
        "1,200000,2025-01-01,1500,1990\n2,300000,2025-02-01,2000,2001\n3,450000,2025-03-01,2600,2010\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-pa-phila-test", write=False)
    load = settings["data"]["load"]["opa"]["load"]
    assert "sale_price" in load and "bldg_area_finished_sqft" in load


def test_cli_main_writes_file(tmp_path):
    _write_guilford_like(tmp_path)
    out = tmp_path / "settings.json"
    rc = gen.main([str(tmp_path), "--slug", "us-nc-test", "--out", str(out)])
    assert rc == 0
    assert out.exists()
    loaded = load_settings(str(out))
    assert loaded["locality"]["slug"] == "us-nc-test"


def test_pipeline_wrapper_returns_dict(tmp_path):
    _write_guilford_like(tmp_path)
    settings = pipeline.generate_settings(str(tmp_path), slug="us-nc-test", write=False)
    assert settings["locality"]["slug"] == "us-nc-test"
    assert "data" in settings


def test_mine_aliases_from_settings_load_blocks():
    settings_blob = {
        "data": {"load": {
            "parcels": {"load": {
                "key": ["GDV_REID", "string"],
                "bldg_area_finished_sqft": "HEATED_AREA",
            }},
        }},
    }
    mined = alias_mod.mine_aliases_from_settings(settings_blob)
    assert "gdv_reid" in mined["key"]
    assert "heated_area" in mined["bldg_area_finished_sqft"]


def test_merge_alias_tables_set_union():
    a = {"key": ["parid"]}
    b = {"key": ["pin", "parid"], "city": ["muni"]}
    merged = alias_mod.merge_alias_tables(a, b)
    assert sorted(merged["key"]) == ["parid", "pin"]
    assert merged["city"] == ["muni"]


def test_assemble_emits_unit_calc_for_cuerdas(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "PARID,CUERDAS\n1,2.5\n2,1.0\n3,3.0\n"
    )
    settings = gen.generate_settings(
        str(tmp_path), slug="pr-test", units="imperial", write=False
    )
    entry = settings["data"]["load"]["parcels"]
    assert "calc" in entry
    assert entry["calc"]["land_area_sqft"] == ["*", "CUERDAS", 42306.96]


def test_compute_center_from_latlon(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "AIN,SQFTmain,YearBuilt,CENTER_LAT,CENTER_LON,SALE_PRICE,SALE_DATE\n"
        "1,1500,1990,34.0,-118.0,200000,2025-01-01\n"
        "2,1800,2001,34.2,-118.2,300000,2025-02-01\n"
        "3,2000,2010,34.4,-118.4,450000,2025-03-01\n"
    )
    settings = gen.generate_settings(
        str(tmp_path), slug="us-ca-test", write=False
    )
    c = settings["locality"].get("center")
    assert c is not None
    assert abs(c["latitude"] - 34.2) < 0.01


def test_keyprefix_sets_key_and_key2(tmp_path):
    (tmp_path / "sales.csv").write_text(
        "catastro,parcel,salesamt,salesdt\n"
        "143-087-733-13-000,143-087-733-13,80000,2025-09-24\n"
        "126-044-024-10-001,126-044-024-10,104000,2025-10-17\n"
        "017-044-545-58-000,017-044-545-58,525000,2025-10-22\n"
    )
    settings = gen.generate_settings(
        str(tmp_path), slug="pr-test", write=False
    )
    load = settings["data"]["load"]["sales"]["load"]
    assert "key" in load and "key2" in load

    def _name(v):
        return v[0] if isinstance(v, list) else v

    assert {_name(load["key"]), _name(load["key2"])} == {"catastro", "parcel"}


def test_build_fill_buckets_by_type():
    dd = {
        "bldg_area_finished_sqft": {"type": "number"},
        "neighborhood": {"type": "string", "groups": ["location"]},
        "bldg_style": {"type": "string"},
        "key": {"type": "string"},
    }
    mapped = {"bldg_area_finished_sqft", "neighborhood", "bldg_style", "key"}
    fill = gen.build_fill(mapped, dd)
    assert "bldg_area_finished_sqft" in fill.get("median_impr", [])
    assert "neighborhood" in fill.get("unknown", [])
    assert "bldg_style" in fill.get("mode_impr", [])
    assert all("key" not in v for v in fill.values())


def test_build_field_classification_by_group_and_type():
    dd = {
        "land_area_sqft": {"type": "number", "groups": ["land"]},
        "bldg_area_finished_sqft": {"type": "number", "groups": ["impr"]},
        "zoning": {"type": "string", "groups": ["land"]},
    }
    mapped = {"land_area_sqft", "bldg_area_finished_sqft", "zoning"}
    fc = gen.build_field_classification(mapped, dd)
    land = fc.get("+land", fc.get("land", {}))
    impr = fc.get("+impr", fc.get("impr", {}))
    assert "land_area_sqft" in land.get("+numeric", land.get("numeric", []))
    assert "zoning" in land.get("+categorical", land.get("categorical", []))
    assert "bldg_area_finished_sqft" in impr.get(
        "+numeric", impr.get("numeric", [])
    )


def test_derived_canonicals_bldg_age_from_year_built():
    # bldg_age_years is derived by cleaning.py from bldg_year_built, so it is a
    # usable model variable whenever the year-built source is mapped.
    assert "bldg_age_years" in gen.derived_canonicals(
        {"bldg_area_finished_sqft", "bldg_year_built"}
    )
    # ...but not when there is no source to derive it from.
    assert "bldg_age_years" not in gen.derived_canonicals(
        {"bldg_area_finished_sqft", "land_area_sqft"}
    )


def test_build_modeling_includes_derived_age():
    # year built mapped, age NOT directly mapped -> age should still be modeled
    mapped = {"bldg_area_finished_sqft", "land_area_sqft", "bldg_year_built"}
    modeling = gen.build_modeling(mapped)
    ind_vars = modeling["models"]["main"]["default"]["ind_vars"]
    assert "bldg_age_years" in ind_vars
    assert "bldg_year_built" not in ind_vars  # raw year is not the model var


def test_build_fill_covers_derived_age():
    dd = {
        "bldg_area_finished_sqft": {"type": "number"},
        "bldg_year_built": {"type": "number"},
    }
    mapped = {"bldg_area_finished_sqft", "bldg_year_built"}
    fill = gen.build_fill(mapped, dd)
    # derived age must be filled or the OLS exog gets NaN and the run crashes
    assert "bldg_age_years" in fill.get("median_impr", [])
    assert "bldg_year_built" in fill.get("median_impr", [])


def test_build_try_variables_includes_derived_age():
    dd = {
        "bldg_area_finished_sqft": {"type": "number"},
        "bldg_year_built": {"type": "number"},
    }
    mapped = {"bldg_area_finished_sqft", "bldg_year_built"}
    tv = gen.build_try_variables(mapped, dd)
    assert "bldg_age_years" in tv["variables"]


def test_build_field_classification_includes_derived_age():
    dd = {"bldg_year_built": {"type": "number", "groups": ["impr"]}}
    mapped = {"bldg_year_built"}
    fc = gen.build_field_classification(mapped, dd)
    impr = fc.get("+impr", fc.get("impr", {}))
    assert "bldg_age_years" in impr.get("+numeric", impr.get("numeric", []))


def test_build_enrich_geometry_lists_geo_handles():
    geo_p = _fp("geo_parcels", [("KEY", "string")], has_geom=True)
    geo_p.role = "geo_parcels"
    nbhd = _fp("neighborhoods", [("NAME", "string")], has_geom=True)
    nbhd.role = "geo"
    corpus = CorpusProfile(
        files=[geo_p, nbhd],
        missing_target=False,
        missing_target_cause="none",
    )
    geoms = gen.build_enrich_geometry(corpus)
    assert "neighborhoods" in geoms
    assert "geo_parcels" not in geoms


def test_assemble_includes_fill_and_field_classification(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "GDV_REID,TOTAL_ACRES,NEIGHBORHOOD,ZONING\n"
        "1,0.25,A,R1\n2,0.5,B,R2\n3,1.0,A,C1\n"
    )
    (tmp_path / "sale.csv").write_text(
        "REID,SALE_DATE,SALE_PRICE,HEATED_AREA\n"
        "1,2025-01-01,200000,1500\n2,2025-02-01,300000,2000\n"
        "3,2025-03-01,450000,2600\n"
    )
    out = tmp_path / "settings.json"
    gen.generate_settings(
        str(tmp_path),
        slug="us-nc-test",
        out_path=str(out),
        write=True,
    )
    loaded = load_settings(str(out))
    assert loaded is not None
    raw = _json.loads(out.read_text())
    assert "fill" in raw["data"]["process"]
    assert "field_classification" in raw


def test_assign_roles_iasworld_master_is_universe():
    master = _fp("cama_master", [
        ("PARID", "string"), ("OWN1", "string"), ("ACRES", "float"),
        ("MUNI", "string"), ("CLASS", "string"), ("LAND_VALUE", "float"),
        ("PRICE", "float"), ("SALEDT", "datetime"),
    ], rows=5000, sale_signal=True)
    res = _fp("cama_residential", [
        ("PARID", "string"), ("SFLA", "float"), ("YRBLT", "float"),
        ("BEDROOMS", "float"), ("FULLBATHS", "float"),
        ("PRICE", "float"), ("SALEDT", "datetime"),
    ], rows=5000, sale_signal=True)
    comm = _fp("cama_commercial", [
        ("PARID", "string"), ("STRUCTURE", "string"), ("USETYPE1", "string"),
        ("AREA1", "float"), ("EXTWALL1", "string"),
        ("PRICE", "float"), ("SALEDT", "datetime"),
    ], rows=5000, sale_signal=True)
    geo = _fp("geo_parcels", [("PARID", "string")], has_geom=True, rows=5000)
    corpus = profiler_mod.assign_roles([comm, master, res, geo])
    by = {f.handle: f for f in corpus.files}
    assert by["cama_master"].role == "parcels"
    assert by["cama_master"].is_embedded_sales is True
    assert by["cama_residential"].role == "supplemental"
    assert by["cama_commercial"].role == "supplemental"


def test_center_from_geometry(tmp_path):
    import geopandas as gpd
    from shapely.geometry import Polygon
    (tmp_path / "in" / "geo").mkdir(parents=True)
    (tmp_path / "in" / "parcels.csv").write_text("KEY,TOTAL_ACRES\n1,0.5\n2,1.0\n")
    gdf = gpd.GeoDataFrame(
        {"KEY": ["1", "2"]},
        geometry=[
            Polygon([
                (-118.0, 34.0), (-118.0, 34.1),
                (-117.9, 34.1), (-117.9, 34.0),
            ]),
            Polygon([
                (-118.2, 34.2), (-118.2, 34.3),
                (-118.1, 34.3), (-118.1, 34.2),
            ]),
        ],
        crs="EPSG:4326",
    )
    gdf.to_parquet(tmp_path / "in" / "geo" / "parcels.geoparquet")
    settings = gen.generate_settings(
        str(tmp_path / "in"), slug="us-ca-test", write=False
    )
    c = settings["locality"]["center"]
    assert c is not None
    assert 33.9 < c["latitude"] < 34.4
    assert -118.3 < c["longitude"] < -117.8


def test_center_rejects_out_of_range_latlon():
    f = _fp("parcels", [("X_COORD", "float"), ("Y_COORD", "float")])
    f.role = "parcels"
    f.columns[0].samples = [246702.9, 246800.0]   # X_COORD (projected)
    f.columns[1].samples = [263722.9, 263800.0]   # Y_COORD (projected)
    f.latlon_cols = ("Y_COORD", "X_COORD")        # (lat_col, lon_col)
    corpus = CorpusProfile(
        files=[f], missing_target=True, missing_target_cause="geometry_only"
    )
    assert gen._compute_center(corpus) is None


def test_sales_entry_emits_required_calc():
    cols = [
        ColumnMapping("PARID", "key", 0.95, "alias", "string", None),
        ColumnMapping("PRICE", "sale_price", 0.95, "alias", "float", None),
        ColumnMapping("SALEDT", "sale_date", 0.95, "alias", "datetime", None),
    ]
    entry = gen.build_embedded_sales_entry(cols, filename="cama.csv")
    calc = entry.get("calc", {})
    assert "key_sale" in calc and "valid_sale" in calc and "vacant_sale" in calc


def test_geo_dupes_on_key():
    fp = _fp("geo_parcels", [("PROPID", "string"), ("NAME", "string")], has_geom=True)
    fp.role = "geo_parcels"
    cols = [ColumnMapping("PROPID", "key", 0.95, "alias", "string", None),
            ColumnMapping("NAME", None, 0.1, "unmapped", None, None)]
    entry = gen.build_data_load_entry(fp, cols, filename="geo/parcels.geoparquet")
    assert entry["dupes"] == {
        "subset": ["key"], "sort_by": [["key", "asc"]], "drop": True
    }


def test_build_fill_excludes_sale_group():
    dd = {
        "sale_year": {"type": "number", "groups": ["sale"]},
        "bldg_area_finished_sqft": {"type": "number"},
    }
    fill = gen.build_fill({"sale_year", "bldg_area_finished_sqft"}, dd)
    assert all("sale_year" not in v for v in fill.values())


def test_geo_entry_drops_sale_fields():
    fp = _fp(
        "geo_parcels",
        [("PROPID", "string"), ("DEEDAMOUNT", "float")],
        has_geom=True,
    )
    fp.role = "geo_parcels"
    cols = [
        ColumnMapping("PROPID", "key", 0.95, "alias", "string", None),
        ColumnMapping("DEEDAMOUNT", "sale_price", 0.9, "alias", "float", None),
    ]
    entry = gen.build_data_load_entry(fp, cols, filename="geo/parcels.geoparquet")
    assert "sale_price" not in entry["load"]
    assert "key" in entry["load"]


# ---------------------------------------------------------------------------
# FIX #5 — string source aliased to _num canonical redirects to _txt sibling
# ---------------------------------------------------------------------------

def test_string_num_canonical_redirects_to_txt():
    dd = {
        "bldg_condition_num": {"name": "Condition", "type": "number"},
        "bldg_condition_txt": {"name": "Condition text", "type": "string"},
    }
    lookup = {"phycond": "bldg_condition_num"}
    prof = _profile([("PHYCOND", "string")])  # text codes, profiled as string
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    m = result[0]
    assert m.canonical == "bldg_condition_txt"
    assert m.coercion is None


# ---------------------------------------------------------------------------
# FIX #3 — low-cardinality wins on tie for same canonical
# ---------------------------------------------------------------------------

def test_land_class_prefers_low_cardinality_source():
    dd = {"land_class": {"name": "Land class", "type": "string"}}
    lookup = {"class": "land_class", "luc": "land_class"}
    prof = FileProfile(
        path="in/p.csv", handle="parcels", role="parcels",
        is_embedded_sales=False,
        role_reason="", role_confidence=1.0,
        columns=[
            ColumnProfile("CLASS", "string", 0.0, 7, 0.001, []),
            ColumnProfile("LUC", "string", 0.0, 183, 0.04, []),
        ],
        has_geometry=False, crs=None, row_count_est=5000, sale_signal=False,
    )
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    by = {m.source_col: m for m in result}
    assert by["CLASS"].canonical == "land_class"
    assert by["LUC"].canonical is None


# ---------------------------------------------------------------------------
# FIX #6 — emit important.locations and try_variables
# ---------------------------------------------------------------------------

def test_build_important_lists_mapped_locations():
    dd = {
        "neighborhood": {"type": "string", "groups": ["location"]},
        "city": {"type": "string", "groups": ["location"]},
        "bldg_area_finished_sqft": {"type": "number"},
    }
    imp = gen.build_important(
        {"neighborhood", "city", "bldg_area_finished_sqft"}, dd
    )
    assert set(imp["locations"]) == {"neighborhood", "city"}


def test_build_try_variables_numeric_no_assessor_no_sale():
    dd = {
        "bldg_area_finished_sqft": {"type": "number"},
        "land_area_sqft": {"type": "number"},
        "assr_market_value": {"type": "number"},
        "sale_price": {"type": "number", "groups": ["sale"]},
        "neighborhood": {"type": "string", "groups": ["location"]},
    }
    tv = gen.build_try_variables(set(dd), dd)
    assert "bldg_area_finished_sqft" in tv["variables"]
    assert "land_area_sqft" in tv["variables"]
    assert "assr_market_value" not in tv["variables"]
    assert "sale_price" not in tv["variables"]
    assert "neighborhood" not in tv["variables"]


# ---------------------------------------------------------------------------
# FIX: strip all dd sale-group fields from geo/supplemental entries
# ---------------------------------------------------------------------------

def test_strip_sale_group_removes_sale_year_month():
    dd = {
        "sale_year": {"type": "number", "groups": ["sale"]},
        "sale_month": {"type": "number", "groups": ["sale"]},
        "bldg_area_finished_sqft": {"type": "number"},
        "key": {"type": "string"},
    }
    load = {
        "key": "PARID",
        "sale_year": "SALEYR1",
        "sale_month": "SALEMTH1",
        "bldg_area_finished_sqft": "SFLA",
    }
    gen._strip_sale_group(load, dd)
    assert "sale_year" not in load and "sale_month" not in load
    assert "key" in load and "bldg_area_finished_sqft" in load


# ---------------------------------------------------------------------------
# FIX #12: land-only jurisdictions use plain median/mode fill (no is_vacant)
# ---------------------------------------------------------------------------

def test_build_fill_land_only_uses_plain_median_mode():
    dd = {
        "land_area_sqft": {"type": "number", "groups": ["land"]},
        "land_class": {"type": "string", "groups": ["land"]},
        "neighborhood": {"type": "string", "groups": ["location"]},
    }
    mapped = {"land_area_sqft", "land_class", "neighborhood"}
    fill = gen.build_fill(mapped, dd)
    # no bldg_area_finished_* present -> plain methods, never the _impr variants
    assert "land_area_sqft" in fill.get("median", [])
    assert "land_class" in fill.get("mode", [])
    assert "neighborhood" in fill.get("unknown", [])
    assert "median_impr" not in fill and "mode_impr" not in fill


def test_build_fill_with_building_keeps_impr_variants():
    dd = {
        "bldg_area_finished_sqft": {"type": "number", "groups": ["impr"]},
        "land_class": {"type": "string", "groups": ["land"]},
    }
    mapped = {"bldg_area_finished_sqft", "land_class"}
    fill = gen.build_fill(mapped, dd)
    assert "bldg_area_finished_sqft" in fill.get("median_impr", [])
    assert "land_class" in fill.get("mode_impr", [])
    assert "median" not in fill and "mode" not in fill


# ---------------------------------------------------------------------------
# FIX #11: geometry-only corpus promotes geo_parcels to the universe
# ---------------------------------------------------------------------------

def test_geometry_only_universe_promotes_geo_parcels(tmp_path):
    import geopandas as gpd
    from shapely.geometry import Polygon
    (tmp_path / "geo").mkdir()
    gdf = gpd.GeoDataFrame(
        {"NUM_CATASTRO": ["143-087-733-13", "126-044-024-10"]},
        geometry=[
            Polygon([(-66.0, 18.4), (-66.0, 18.5), (-65.9, 18.5), (-65.9, 18.4)]),
            Polygon([(-66.1, 18.3), (-66.1, 18.4), (-66.0, 18.4), (-66.0, 18.3)]),
        ],
        crs="EPSG:4326",
    )
    gdf.to_parquet(tmp_path / "geo" / "parcels.geoparquet")
    (tmp_path / "sales.csv").write_text(
        "parcel,salesamt,salesdt\n"
        "143-087-733-13,80000,2025-09-24\n"
        "126-044-024-10,104000,2025-10-17\n"
    )
    settings = gen.generate_settings(
        str(tmp_path), slug="us-pr-pr", write=False
    )
    merge = settings["data"]["process"]["merge"]
    assert merge["universe"] == ["geo_parcels"]
    # the promoted universe layer must NOT also be a spatial-join enrichment
    enrich = settings["data"]["process"].get("enrich", {}).get("geometry", [])
    assert "geo_parcels" not in enrich


# ---------------------------------------------------------------------------
# FIX #10: a canonical mapped on >1 universe layer stays on the primary only
# ---------------------------------------------------------------------------

def test_dedup_universe_canonicals_keeps_primary_only():
    data_load = {
        "cama_master": {
            "filename": "cama_master.csv", "dupes": "x",
            "load": {"key": ["PARID", "string"], "land_class": "CLASS"},
        },
        "cama_residential": {
            "filename": "cama_residential.csv", "dupes": "x",
            "load": {"key": ["PARID", "string"], "land_class": "LUC"},
        },
    }
    gen._dedup_universe_canonicals(data_load, ["cama_master", "cama_residential"])
    assert "land_class" in data_load["cama_master"]["load"]
    assert "land_class" not in data_load["cama_residential"]["load"]
    # keys remain on every layer (they are the join columns)
    assert "key" in data_load["cama_residential"]["load"]
    # the demoted source column is recorded as unmapped
    assert "LUC" in data_load["cama_residential"]["__unmapped"]


# ---------------------------------------------------------------------------
# FIX #9: coordinate the universe key with the geometry layer's key
# ---------------------------------------------------------------------------

def test_coordinate_keys_universe_adapts_to_shared_column():
    # universe keys on parcel_number but ALSO has a pin column; geo keys on pin
    uni = _fp("opa", [("parcel_number", "string"), ("pin", "string")], rows=100)
    uni.role = "parcels"
    geo = _fp("geo_parcels", [("pin", "string")], has_geom=True, rows=100)
    geo.role = "geo_parcels"
    corpus = CorpusProfile(files=[uni, geo], missing_target=False,
                           missing_target_cause="none")
    data_load = {
        "opa": {"filename": "opa.csv", "dupes": "x",
                "load": {"key": ["parcel_number", "string"]},
                "__unmapped": "pin"},
        "geo_parcels": {"filename": "geo/parcels.geoparquet", "dupes": "x",
                        "load": {"key": ["pin", "string"]}},
    }
    gen._coordinate_keys(corpus, data_load, ["opa"])
    # universe re-keys to the shared 'pin' column; old key becomes key2
    assert data_load["opa"]["load"]["key"] == ["pin", "string"]
    assert data_load["opa"]["load"]["key2"] == ["parcel_number", "string"]


def test_coordinate_keys_warns_when_no_shared_column():
    uni = _fp("cama_master", [("PARID", "string")], rows=100)
    uni.role = "parcels"
    geo = _fp("geo_parcels", [("PIN", "string")], has_geom=True, rows=100)
    geo.role = "geo_parcels"
    corpus = CorpusProfile(files=[uni, geo], missing_target=False,
                           missing_target_cause="none")
    data_load = {
        "cama_master": {"filename": "m.csv", "dupes": "x",
                        "load": {"key": ["PARID", "string"]}},
        "geo_parcels": {"filename": "geo/parcels.geoparquet", "dupes": "x",
                        "load": {"key": ["PIN", "string"]}},
    }
    gen._coordinate_keys(corpus, data_load, ["cama_master"])
    assert "__warning" in data_load["geo_parcels"]
    assert "PARID" in data_load["geo_parcels"]["__warning"]
    assert "PIN" in data_load["geo_parcels"]["__warning"]


# ---------------------------------------------------------------------------
# FIX #9a: key-prefix join key is the truncated (parcel-level) column
# ---------------------------------------------------------------------------

def test_keyprefix_join_key_is_truncated_column(tmp_path):
    (tmp_path / "sales.csv").write_text(
        "catastro,parcel,salesamt,salesdt\n"
        "143-087-733-13-000,143-087-733-13,80000,2025-09-24\n"
        "126-044-024-10-001,126-044-024-10,104000,2025-10-17\n"
        "017-044-545-58-000,017-044-545-58,525000,2025-10-22\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-pr-pr", write=False)
    load = settings["data"]["load"]["sales"]["load"]
    # the parcel-level (truncated) id is the join key; catastro is key2
    assert load["key"] == ["parcel", "string"]
    assert load["key2"] == ["catastro", "string"]


# ---------------------------------------------------------------------------
# ALIAS: a bare CLASS column maps to land_class
# ---------------------------------------------------------------------------

def test_class_alias_maps_to_land_class():
    lookup = alias_mod.build_alias_lookup(alias_mod.load_aliases())
    assert lookup.get(mapper_mod.normalize_name("CLASS")) == "land_class"


def test_coordinate_keys_propagates_to_all_universe_layers():
    # master + two detail layers all carry JOINPIN; geo carries JOINPIN+PIN.
    # the mapper keyed the detail layers on PARID; coordination must repoint
    # EVERY universe layer (not just the primary) to the shared JOINPIN.
    master = _fp("master", [("PARID", "string"), ("JOINPIN", "string")], rows=100)
    master.role = "parcels"
    comm = _fp("comm", [("PARID", "string"), ("JOINPIN", "string")], rows=100)
    comm.role = "supplemental"
    geo = _fp("geo_parcels", [("PIN", "string"), ("JOINPIN", "string")],
              has_geom=True, rows=100)
    geo.role = "geo_parcels"
    corpus = CorpusProfile(files=[master, comm, geo], missing_target=False,
                           missing_target_cause="none")
    data_load = {
        "master": {"filename": "m.csv", "dupes": "x",
                   "load": {"key": ["PARID", "string"]}},
        "comm": {"filename": "c.csv", "dupes": "x",
                 "load": {"key": ["PARID", "string"]}},
        "geo_parcels": {"filename": "geo/p.geoparquet", "dupes": "x",
                        "load": {"key": ["PIN", "string"]}},
    }
    gen._coordinate_keys(corpus, data_load, ["master", "comm"])
    assert data_load["master"]["load"]["key"] == ["JOINPIN", "string"]
    assert data_load["comm"]["load"]["key"] == ["JOINPIN", "string"]
    assert data_load["geo_parcels"]["load"]["key"] == ["JOINPIN", "string"]


def test_coordinate_keys_ignores_objectid_shared_column():
    # OBJECTID is a per-layer ArcGIS row id, not a parcel join key — it must
    # not be picked even though both layers carry it.
    uni = _fp("master", [("PARID", "string"), ("OBJECTID", "string")], rows=100)
    uni.role = "parcels"
    geo = _fp("geo_parcels", [("PIN", "string"), ("OBJECTID", "string")],
              has_geom=True, rows=100)
    geo.role = "geo_parcels"
    corpus = CorpusProfile(files=[uni, geo], missing_target=False,
                           missing_target_cause="none")
    data_load = {
        "master": {"filename": "m.csv", "dupes": "x",
                   "load": {"key": ["PARID", "string"]}},
        "geo_parcels": {"filename": "geo/p.geoparquet", "dupes": "x",
                        "load": {"key": ["PIN", "string"]}},
    }
    gen._coordinate_keys(corpus, data_load, ["master"])
    assert data_load["master"]["load"]["key"] == ["PARID", "string"]
    assert "__warning" in data_load["geo_parcels"]  # genuinely no shared key


def test_coordinate_keys_skips_spatial_enrich_geo_layer():
    # role=="geo" layers join spatially (by geometry), not by key, so a
    # geometry-only universe (geo_parcels promoted) must NOT be re-keyed to a
    # calificacion-style enrich layer's columns.
    geo_p = _fp("geo_parcels", [("NUM_CATASTRO", "string"), ("OBJECTID", "string")],
                has_geom=True, rows=100)
    geo_p.role = "geo_parcels"
    cali = _fp("geo_calificacion", [("num_catast", "string"), ("OBJECTID", "string")],
               has_geom=True, rows=100)
    cali.role = "geo"
    corpus = CorpusProfile(files=[geo_p, cali], missing_target=True,
                           missing_target_cause="geometry_only")
    data_load = {
        "geo_parcels": {"filename": "geo/p.geoparquet", "dupes": "x",
                        "load": {"key": ["NUM_CATASTRO", "string"]}},
        "geo_calificacion": {"filename": "geo/c.geoparquet", "dupes": "x",
                             "load": {"key": ["num_catast", "string"]}},
    }
    gen._coordinate_keys(corpus, data_load, ["geo_parcels"])
    assert data_load["geo_parcels"]["load"]["key"] == ["NUM_CATASTRO", "string"]
    assert "__warning" not in data_load["geo_parcels"]


# ---------------------------------------------------------------------------
# FIX #13: vacant_sale inferred from building presence when available
# ---------------------------------------------------------------------------

def test_sales_calc_vacant_from_building_area():
    load = {
        "key": ["PARID", "string"],
        "sale_date": ["SALEDT", "datetime"],
        "sale_price": ["PRICE", "float"],
        "bldg_area_finished_sqft": ["SFLA", "float"],
    }
    calc = gen._sales_calc(load)
    # vacant = parcel has no building (area == 0), not the always-false placeholder
    assert calc["vacant_sale"] == ["?", ["==", "bldg_area_finished_sqft", 0]]


def test_sales_calc_vacant_placeholder_without_building_area():
    load = {
        "key": ["PARID", "string"],
        "sale_date": ["SALEDT", "datetime"],
        "sale_price": ["PRICE", "float"],
    }
    calc = gen._sales_calc(load)
    # no building-area field -> fall back to the always-false placeholder
    assert calc["vacant_sale"] == ["?", [">", "sale_price", 99999999999]]


def test_embedded_sales_entry_carries_building_area_for_vacancy():
    cols = [
        ColumnMapping("PARID", "key", 0.95, "alias", "string", None),
        ColumnMapping("PRICE", "sale_price", 0.95, "alias", "float", None),
        ColumnMapping("SALEDT", "sale_date", 0.95, "alias", "datetime", None),
        ColumnMapping("SFLA", "bldg_area_finished_sqft", 0.9, "alias", "float", None),
        ColumnMapping("BEDS", "bldg_rooms_bed", 0.9, "alias", "float", None),
    ]
    entry = gen.build_embedded_sales_entry(cols, filename="cama.csv")
    load = entry["load"]
    # building area is carried (needed for vacant_sale); other chars are not
    assert "bldg_area_finished_sqft" in load
    assert "bldg_rooms_bed" not in load
    assert entry["calc"]["vacant_sale"] == ["?", ["==", "bldg_area_finished_sqft", 0]]
