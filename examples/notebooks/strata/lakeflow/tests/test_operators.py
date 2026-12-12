"""The Texas operator join: the wellbore and P-5 rows, which operator a well gets, and the NULLs that remain."""

import pytest
from _operators import WELLBORE, WELLBORE_FIELDS, operator_by_api, p5_rows, permit_rows, wellbore_rows
from _prep import harmonise_wells, prep_wells_tx
from _stats import registry_rows
from fixtures.make_fixtures import read_fixture
from shapely_geo import SHAPELY

pytestmark = pytest.mark.filterwarnings("ignore")


def row(api, op_no, op_name="OP", status="", last="", well_kind="O", application=""):
    """One line of the wellbore dump: 59 quoted fields, the ones the silver layer reads at their positions."""
    f = [""] * WELLBORE_FIELDS
    f[WELLBORE["county_code"]], f[WELLBORE["api"]] = api[:3], api
    f[WELLBORE["well_kind"]], f[WELLBORE["operator_name"]], f[WELLBORE["operator_no"]] = well_kind, op_name, op_no
    f[WELLBORE["status"]], f[WELLBORE["last_production"]] = status, last
    f[WELLBORE["application_no"]] = application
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


# --- the drilling permit file -----------------------------------------------------------------------------------------------


def application(status_no, seq, op_no, op_name):
    """A record 01 (a W-1 application) of the permit file: status number at 3, sequence at 10, operator number at 49, name at 67."""
    f = list(" " * 212)
    f[0:2], f[2:9], f[9:11], f[48:54], f[66:98] = "01", f"{status_no:07d}", f"{seq:02d}", f"{op_no:>06}", f"{op_name:<32}"
    return "".join(f)


def permit(status_no, api):
    """A record 02 (a permit) of 510 characters: the status number at 3 and the API number at 503."""
    f = list("0" * 510)
    f[0:2], f[2:9], f[9:11] = "02", f"{status_no:07d}", "99"
    f[502:510] = api
    return "".join(f)


def with_permits(spark, wellbore, *records, p5=()):
    w = wellbore_rows(lines(spark, *wellbore))
    p = p5_rows(lines(spark, *p5)) if p5 else p5_rows(lines(spark, "A 000000 x")).limit(0)
    got = operator_by_api(w, p, permit_rows(lines(spark, *records)))
    return {r.api: (r.operator_no, r.operator) for r in got.collect()}


def test_permit_rows_read_applications_and_permits_by_position(spark):
    out = permit_rows(lines(spark, application(850216, 98, 942623, "WPX ENERGY PERMIAN, LLC"), permit(870647, "30135533"),
                            permit(1, "00000000"), "1200219870303PERMIT 324685. (BJM) 03/03/87", "03" + "0" * 100)).collect()  # fmt: skip
    assert [r.record for r in out] == ["01", "02", "02"]
    a, p, z = out
    assert (a.status_no, a.seq, a.operator_no, a.operator_name, a.api) == ("0850216", "98", "942623", "WPX ENERGY PERMIAN, LLC", None)
    assert (p.status_no, p.api, p.operator_no) == ("0870647", "30135533", None) and z.api is None  # an API of zeros is not assigned


def test_a_well_with_no_wellbore_operator_takes_the_operator_of_its_permit_by_api(spark):
    got = with_permits(spark, [row("30135533", "")], application(870647, 99, 942623, "WPX  ENERGY PERMIAN LLC"), permit(870647, "30135533"),
                       p5=[p5_line("942623", "WPX ENERGY PERMIAN, LLC")])  # fmt: skip
    assert got == {"30135533": ("942623", "WPX ENERGY PERMIAN, LLC")}


def test_a_cancelled_application_has_no_permit_record_so_the_wellbores_application_number_links_it(spark):
    got = with_permits(spark, [row("30131478", "", application="674404")], application(674404, 99, 714221, "RKI EXPLORATION & PRODUCTION LLC"))
    assert got == {"30131478": ("714221", "RKI EXPLORATION & PRODUCTION LLC")}  # the permit file's own name when P-5 lacks the number


def test_the_last_amendment_and_the_newest_application_win_and_the_wellbore_operator_comes_first(spark):
    recs = [application(100, 99, 111111, "FIRST"), application(100, 98, 222222, "AMENDED"), permit(100, "00100001"),
            application(200, 99, 333333, "NEWER"), permit(200, "00100001"),
            application(300, 99, 444444, "PERMIT"), permit(300, "00100002")]  # fmt: skip
    got = with_permits(spark, [row("00100002", "555555", "WELLBORE")], *recs)
    assert got["00100001"][0] == "333333"  # the newest application of the API (and 100's last amendment is 222222)
    assert got["00100002"][0] == "555555"  # the wellbore file named it: the permit does not override
    only100 = with_permits(spark, [], *[r for r in recs if "0000100" in r[:11] or r[2:9] == "0000100"])
    assert only100["00100001"][0] == "222222"  # the lowest sequence of an application is its last amendment


def test_an_application_with_no_operator_names_nothing(spark):
    got = with_permits(spark, [row("00100003", "", application="999")], application(999, 99, 0, ""), permit(999, "00100003"))
    assert got == {}


def test_the_texas_wells_take_a_permit_operator_and_the_registry_counts_what_is_left(spark, fixtures):
    ops = operator_by_api(
        wellbore_rows(lines(spark, row("38934010", "830589", "X"))),
        p5_rows(lines(spark, p5_line("830589", "WPX ENERGY PERMIAN, LLC"))),
        permit_rows(lines(spark, application(5, 99, 147715, "DEVON ENERGY, LP"), permit(5, "47536793"))),
    )
    tx = prep_wells_tx(read_fixture(spark, fixtures["wells_tx"]), SHAPELY, operators=ops)
    assert {r.well_id: r.operator for r in tx.collect()}["TX-798930"] == "DEVON ENERGY, LP"
    r = registry_rows(tx, "strata.wells_tx", "GeoJSON", geo=SHAPELY, null_columns=("operator",)).first()
    assert r.fixes == "operator is NULL in 2 of 4 rows"
