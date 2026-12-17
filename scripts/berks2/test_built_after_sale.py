import pandas as pd
from built_after_sale import built_after_sale, land_sale_mask


def test_flags_commercial_building_finished_after_sale_year():
    out = built_after_sale(pd.Series(["9/8/2021 4:00:00 AM"]), pd.Series(["2023"]), pd.Series(["C"]))
    assert out.tolist() == ["1"]


def test_keeps_building_finished_in_sale_year():
    out = built_after_sale(pd.Series(["4/16/2024"]), pd.Series(["2024"]), pd.Series(["C"]))
    assert out.tolist() == ["0"]


def test_only_commercial_industrial_apartment():
    out = built_after_sale(pd.Series(["2021-01-01"] * 4), pd.Series(["2023"] * 4),
                           pd.Series(["C", "I", "A", "R"]))
    assert out.tolist() == ["1", "1", "1", "0"]


def test_missing_year_or_date_is_not_flagged():
    out = built_after_sale(pd.Series(["", "2021-01-01"]), pd.Series(["2023", ""]), pd.Series(["C", "C"]))
    assert out.tolist() == ["0", "0"]


def test_land_sale_mask_matches_parcel_and_sale_day(tmp_path):
    master = tmp_path / "master.csv"
    pd.DataFrame({"JOINPIN": ["A", "A", "B"],
                  "SALEDT": ["9/8/2021 4:00:00 AM", "1/2/2019", "3/3/2022"],
                  "COM_YRBLT": ["2023", "1990", "2023"],
                  "CLASS": ["C", "C", "R"]}).to_csv(master, index=False)
    sales = pd.DataFrame({"key": ["A", "A", "B", "C"],
                          "sale_date": pd.to_datetime(["2021-09-08 04:00", "2019-01-02 00:00", "2022-03-03 00:00", "2021-09-08 00:00"])})
    assert land_sale_mask(sales, master).tolist() == [True, False, False, False]
