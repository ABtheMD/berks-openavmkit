from openavmkit.settings_gen.contracts import (
    ColumnProfile,
    GroupProfile,
    KeyPrefixRel,
    FileProfile,
    ColumnMapping,
    CorpusProfile,
)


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


from openavmkit.settings_gen import aliases as alias_mod


def test_load_aliases_returns_canonical_to_tokens():
    table = alias_mod.load_aliases()
    # canonical -> list of normalized source tokens
    assert isinstance(table, dict)
    assert "bldg_area_finished_sqft" in table
    assert "heated_area" in table["bldg_area_finished_sqft"]
    assert "sfla" in table["bldg_area_finished_sqft"]
    # Spanish + camelCase coverage
    assert "barrio" in table["neighborhood"]
    assert "sqftmain" in table["bldg_area_finished_sqft"]


def test_build_alias_lookup_inverts_table():
    table = {"key": ["parid", "pin"], "sale_price": ["salesamt"]}
    lookup = alias_mod.build_alias_lookup(table)
    assert lookup["parid"] == "key"
    assert lookup["pin"] == "key"
    assert lookup["salesamt"] == "sale_price"


from openavmkit.settings_gen import mapper as mapper_mod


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
