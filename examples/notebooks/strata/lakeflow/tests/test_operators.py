"""The Texas operator join: the wellbore and P-5 rows, which operator a well gets, and the NULLs that remain."""

import pytest
from _operators import WELLBORE, WELLBORE_FIELDS, operator_by_api, p5_rows, wellbore_rows
from _prep import harmonise_wells, prep_wells_tx
from _stats import registry_rows
from fixtures.make_fixtures import read_fixture
from shapely_geo import SHAPELY

pytestmark = pytest.mark.filterwarnings("ignore")


def row(api, op_no, op_name="OP", status="", last="", well_kind="O"):
    """One line of the wellbore dump: 59 quoted fields, the ones the silver layer reads at their positions."""
    f = [""] * WELLBORE_FIELDS
    f[WELLBORE["county_code"]], f[WELLBORE["api"]] = api[:3], api
    f[WELLBORE["well_kind"]], f[WELLBORE["operator_name"]], f[WELLBORE["operator_no"]] = well_kind, op_name, op_no
    f[WELLBORE["status"]], f[WELLBORE["last_production"]] = status, last
    return '"' + '","'.join(f) + '"'


def lines(spark, *text):
    return spark.createDataFrame([(t, "/raw/f.csv") for t in text], "value string, _source_path string")


def p5_line(no, name):
    return f"A {no}{name:<32}" + "YANPA".ljust(30)


def by_api(spark, wellbore, p5=()):
    w = wellbore_rows(lines(spark, *wellbore))
    p = p5_rows(lines(spark, *p5)) if p5 else p5_rows(lines(spark, "A 000000 x")).limit(0)
    return {r.api: (r.operator_no, r.operator) for r in operator_by_api(w, p).collect()}


def test_wellbore_rows_are_read_by_position_and_the_dumps_other_lines_are_left_out(spark):
    stray = row("38934010", "123456", "WPX ENERGY PERMIAN  LLC").replace('"","",', '"2023H"","",', 1)  # a stray quote in a field
    rows = wellbore_rows(lines(spark, row("00100001", "830589", "SUPREME ENERGY COMPANY  INC.", "SHUT IN", "199801"), stray,
                               "1372250 rows selected.", "", '"cut","line"')).collect()  # fmt: skip
    assert [r.api for r in rows] == ["00100001", "38934010"]
    first = rows[0].asDict()
    assert (first["operator_no"], first["operator_name"], first["status"], first["last_production"]) == ("830589", "SUPREME ENERGY COMPANY  INC.", "SHUT IN", "199801")
    assert rows[1].operator_no == "123456" and rows[0]._source_path == "/raw/f.csv"
    assert rows[0].lease_name is None  # a blank field is NULL


def test_p5_rows_are_the_organization_records(spark):
    out = p5_rows(lines(spark, p5_line("830589", "SUPREME ENERGY COMPANY, INC."), p5_line("147715", "CHESAPEAKE  OPERATING, INC."),
                        "P 830588SUPREME RESOURCES CORPORATION   a note", "1TCEMNTRSRCEMENTER", "A      xnot a number")).collect()  # fmt: skip
    assert {r.operator_no: r.operator for r in out} == {"830589": "SUPREME ENERGY COMPANY, INC.", "147715": "CHESAPEAKE OPERATING, INC."}


def test_the_name_is_the_p5_name_with_its_commas(spark):
    got = by_api(spark, [row("38934010", "830589", "SUPREME ENERGY COMPANY  INC.")], [p5_line("830589", "SUPREME ENERGY COMPANY, INC.")])
    assert got == {"38934010": ("830589", "SUPREME ENERGY COMPANY, INC.")}


def test_a_number_the_p5_file_lacks_keeps_the_wellbore_name_on_one_line(spark):
    got = by_api(spark, [row("38934010", "999999", "OLD  OPERATOR  CO.")], [p5_line("830589", "X")])
    assert got["38934010"] == ("999999", "OLD OPERATOR CO.")


def test_the_record_on_schedule_wins_then_the_latest_production_then_the_most_records_then_the_lowest_number(spark):
    wb = [
        # on schedule beats a later month without a status
        row("00100070", "385847", "HIGHMARK", "PRODUCING", "202601"), row("00100070", "416330", "HUNT", "", "202612"),
        # no status: the latest month of production
        row("00100071", "100001", "OLD", "", "199901"), row("00100071", "100002", "NEWER", "", "202001"),
        # no status and no month: the operator with more records
        row("00100072", "200001", "ONE"), row("00100072", "200002", "TWO"), row("00100072", "200002", "TWO"),
        # a tie: the lowest number
        row("00100073", "300002", "B"), row("00100073", "300001", "A"),
    ]  # fmt: skip
    got = by_api(spark, wb)
    assert {k: v[0] for k, v in got.items()} == {"00100070": "385847", "00100071": "100002", "00100072": "200002", "00100073": "300001"}


def test_a_record_with_no_operator_or_no_8_digit_api_gives_nothing(spark):
    got = by_api(spark, [row("00100074", ""), row("0010007", "111111"), row("00100075", "222222")])
    assert got == {"00100075": ("222222", "OP")}
    assert by_api(spark, [row("00100074", ""), row("00100074", "333333")]) == {"00100074": ("333333", "OP")}  # a blank beside a named record


def test_the_texas_wells_take_the_operator_by_api_and_keep_the_nulls_the_source_has(spark, fixtures):
    ops = operator_by_api(
        wellbore_rows(lines(spark, row("38934010", "830589", "X"), row("47536793", "147715", "Y"))),
        p5_rows(lines(spark, p5_line("830589", "WPX ENERGY PERMIAN, LLC"), p5_line("147715", "DEVON ENERGY PRODUCTION CO, LP"))),
    )
    wells = prep_wells_tx(read_fixture(spark, fixtures["wells_tx"]), SHAPELY, operators=ops)
    by_well = {r.well_id: r.operator for r in wells.collect()}
    assert by_well == {
        "TX-849731": "WPX ENERGY PERMIAN, LLC",
        "TX-699787": None,  # an API the wellbore file does not hold
        "TX-798929": None,  # a permitted location: its API is the 3-digit county code
        "TX-798930": "DEVON ENERGY PRODUCTION CO, LP",
    }
    assert wells.count() == 4  # the join adds and drops no well
    assert {r.operator for r in prep_wells_tx(read_fixture(spark, fixtures["wells_tx"]), SHAPELY).collect()} == {None}


def test_the_harmonised_wells_carry_the_texas_operators_and_leave_new_mexico_alone(spark, fixtures):
    ops = operator_by_api(wellbore_rows(lines(spark, row("38934010", "830589", "X"))), p5_rows(lines(spark, p5_line("830589", "WPX ENERGY PERMIAN, LLC"))))
    w = harmonise_wells(read_fixture(spark, fixtures["wells_tx"]), read_fixture(spark, fixtures["wells_nm"]), geo=SHAPELY, operators=ops)
    by_id = {r.well_id: r.operator for r in w.collect()}
    assert by_id["TX-849731"] == "WPX ENERGY PERMIAN, LLC" and by_id["NM-AAAA-1"] == "ACME OIL" and by_id["NM-AAAA-4"] is None


def test_the_registry_counts_the_nulls_that_remain(spark, fixtures):
    ops = operator_by_api(wellbore_rows(lines(spark, row("38934010", "830589", "X"))), p5_rows(lines(spark, p5_line("830589", "WPX ENERGY PERMIAN, LLC"))))
    tx = prep_wells_tx(read_fixture(spark, fixtures["wells_tx"]), SHAPELY, operators=ops)
    r = registry_rows(tx, "strata.wells_tx", "GeoJSON", geo=SHAPELY, fixes=["operator named from the RRC files"], null_columns=("operator",)).first()
    assert r.fixes == "operator named from the RRC files; operator is NULL in 3 of 4 rows"
    full = registry_rows(tx.where("operator IS NOT NULL"), "strata.wells_tx", "GeoJSON", geo=SHAPELY, null_columns=("operator",)).first()
    assert full.fixes == ""  # nothing is said when nothing is NULL
