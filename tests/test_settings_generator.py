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
