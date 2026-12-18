#include "framework/twin.hpp"

using namespace duckdb;

using Op = LogicalOperatorType;

namespace {

string WireForAllColumns(Twin &twin) {
	twin.Far("CREATE TABLE t(a INTEGER, b INTEGER, c INTEGER)");
	twin.Far("INSERT INTO t VALUES (1, 2, 3), (4, 5, 6)");
	twin.Attach();
	twin.Query("SELECT a, b, c FROM far.t");
	REQUIRE(twin.LastRead().wire.find("baseSchema") != string::npos);
	return twin.LastRead().wire;
}

string DecodeError(Twin &twin, const string &wire) {
	auto &con = twin.store->con;
	auto catalog = Collected(con.Query("SELECT current_database()"))->GetValue(0, 0).ToString();
	try {
		auto result = DecodeSubstraitJson(con, catalog, wire)->Execute();
		return result->HasError() ? result->GetError() : "";
	} catch (std::exception &ex) {
		return ex.what();
	}
}

} // namespace

TEST_CASE("a substrait read decodes against the table it was planned for", "[transport][stale_schema]") {
	Twin twin;
	auto wire = WireForAllColumns(twin);

	REQUIRE(DecodeError(twin, wire) == "");
}

TEST_CASE("a substrait read planned before a column was dropped reports the change", "[transport][stale_schema]") {
	Twin twin;
	auto wire = WireForAllColumns(twin);

	twin.Far("ALTER TABLE t DROP COLUMN b");

	REQUIRE_THAT(DecodeError(twin, wire), Catch::Contains("changed on the source"));
}

TEST_CASE("a substrait read planned before any other change to the table reports the change",
          "[transport][stale_schema]") {
	Twin twin;
	auto wire = WireForAllColumns(twin);

	SECTION("a column renamed") {
		twin.Far("ALTER TABLE t RENAME COLUMN b TO z");
	}
	SECTION("a column retyped under its own name") {
		twin.Far("ALTER TABLE t ALTER COLUMN b TYPE BIGINT");
	}
	SECTION("a column added at the end") {
		twin.Far("ALTER TABLE t ADD COLUMN d INTEGER");
	}

	REQUIRE_THAT(DecodeError(twin, wire), Catch::Contains("changed on the source"));
}

TEST_CASE("a read through an attach that has not seen a change reports the change", "[transport][stale_schema]") {
	Twin twin;
	WireForAllColumns(twin);

	twin.Far("ALTER TABLE t DROP COLUMN b");
	twin.Far("ALTER TABLE t ADD COLUMN d INTEGER");

	REQUIRE_THAT(twin.Error("SELECT a, b, c FROM far.t"), Catch::Contains("changed on the source"));
}

TEST_CASE("a substrait read planned before a column was replaced is not remapped by position",
          "[transport][stale_schema]") {
	Twin twin;
	auto wire = WireForAllColumns(twin);

	twin.Far("ALTER TABLE t DROP COLUMN b");
	SECTION("by a new name") {
		twin.Far("ALTER TABLE t ADD COLUMN d INTEGER");
	}
	SECTION("by the same name, now last") {
		twin.Far("ALTER TABLE t ADD COLUMN b INTEGER");
	}

	REQUIRE_THAT(DecodeError(twin, wire), Catch::Contains("changed on the source"));
}

TEST_CASE("a read fragment arrives on the far side as the plan that was sent", "[transport]") {
	Twin twin;
	twin.Seed();

	twin.Same("SELECT o.id, upper(c.cname) FROM far.orders o JOIN far.customers c ON o.tenant = c.tenant WHERE "
	          "o.amt > 100 ORDER BY o.id LIMIT 2");

	auto &call = twin.LastRead();
	REQUIRE(!call.wire.empty());
}

TEST_CASE("a substrait read names the source's tables and nothing of the target's", "[transport]") {
	Twin twin;
	twin.Seed();

	twin.Same("SELECT o.id FROM far.orders o JOIN far.customers c ON o.tenant = c.tenant WHERE o.amt > 100 ORDER BY "
	          "o.id");

	auto &call = twin.LastRead();
	REQUIRE(call.wire.find("\"namedTable\":{\"names\":[\"main\",\"orders\"]}") != string::npos);
	REQUIRE(call.wire.find("\"namedTable\":{\"names\":[\"main\",\"customers\"]}") != string::npos);
	REQUIRE(call.wire.find("far") == string::npos);
	REQUIRE(call.wire.find("crossing_floor") == string::npos);
}

TEST_CASE("a substrait write joining a VALUES list to a read holds the rows in the plan", "[transport]") {
	Twin twin;
	twin.Seed();

	twin.Query("UPDATE far.orders SET name = v.name FROM (VALUES (2, 'changed')) v(id, name) WHERE orders.id = v.id");

	auto &call = twin.LastWrite();
	REQUIRE(call.rows.size() == 1);
}

TEST_CASE("a substrait write of gathered rows leaves them out of the JSON", "[transport]") {
	Twin twin;
	twin.Seed();

	twin.Query("INSERT INTO far.orders VALUES (6, 'zeta', 600, 3, 6.5, NULL)");

	auto &call = twin.LastWrite();
	REQUIRE(call.rows_only);
	REQUIRE(call.rows.size() == 1);
	twin.Same("SELECT * FROM far.orders ORDER BY id");
}

TEST_CASE("a substrait plan holding rows decodes from the JSON alone", "[transport][rows]") {
	Twin twin;
	twin.Seed();

	twin.Same("SELECT o.id FROM far.orders o JOIN (VALUES (1), (2)) t(x) ON o.id = t.x ORDER BY o.id");

	auto wire = twin.LastRead().wire;
	REQUIRE(wire.find("\"virtualTable\":{\"expressions\":[{") != string::npos);
	REQUIRE(wire.find("seam_") == string::npos);
	REQUIRE(DecodeError(twin, wire) == "");
}

TEST_CASE("a substrait plan holding no rows decodes with its column types", "[transport][rows]") {
	Twin twin;
	twin.Seed();
	twin.Query("SELECT t.x FROM far.orders o JOIN (VALUES (1, 7)) t(k, x) ON o.id = t.k");
	auto wire = twin.LastRead().wire;
	auto one_row = string("{\"fields\":[{\"literal\":{\"i32\":1}},{\"literal\":{\"i32\":7}}]}");
	REQUIRE(wire.find(one_row) != string::npos);

	auto &con = twin.store->con;
	auto catalog = Collected(con.Query("SELECT current_database()"))->GetValue(0, 0).ToString();
	auto result = Collected(DecodeSubstraitJson(con, catalog, StringUtil::Replace(wire, one_row, ""))->Execute());

	REQUIRE(!result->HasError());
	REQUIRE(result->RowCount() == 0);
	REQUIRE(result->types == vector<LogicalType> {LogicalType::INTEGER});
}

TEST_CASE("a value in a VALUES list arrives as itself", "[transport][rows]") {
	Twin twin;
	twin.Seed();

	auto value = GENERATE(as<string> {}, "NULL::INTEGER", "true", "1::TINYINT", "2::SMALLINT", "3", "4::BIGINT",
	                      "5::HUGEINT", "1.5::FLOAT", "2.5::DOUBLE", "'nan'::FLOAT", "'inf'::FLOAT", "'nan'::DOUBLE",
	                      "'inf'::DOUBLE", "'-inf'::DOUBLE", "12.50::DECIMAL(10,2)", "'it''s'", "'a' || chr(0) || 'z'",
	                      "'\\x00\\xFF'::BLOB", "DATE '2024-01-01'", "TIME '12:34:56.789'",
	                      "TIMESTAMP '2024-01-01 12:34:56.789'", "TIMESTAMPTZ '2024-01-01 12:34:56+00'",
	                      "INTERVAL 1 DAY", "'00000000-0000-0000-0000-000000000001'::UUID", "[1, NULL, 3]",
	                      "{'a': 1, 'z': 'it''s'}", "[{'a': [1]}]", "MAP {'k': 1}");
	INFO(value);

	twin.Same("SELECT t.x FROM far.orders o JOIN (VALUES (1, " + value + ")) t(k, x) ON o.id = t.k");

	REQUIRE(twin.LastRead().wire.find("\"virtualTable\":{\"expressions\":[{") != string::npos);
}

TEST_CASE("a substrait read keeps the field names of a struct_pack", "[transport][struct_pack]") {
	Twin twin;
	twin.Seed();

	SECTION("a field read by name") {
		twin.Same("SELECT struct_pack(a := id, b := name).b AS v FROM far.orders ORDER BY id");
		REQUIRE(twin.LastRead().wire.find("struct_pack") != string::npos);
	}
	SECTION("the whole struct") {
		twin.Same("SELECT struct_pack(a := id, b := name) AS v FROM far.orders ORDER BY id");
		REQUIRE(twin.LastRead().wire.find("struct_pack") != string::npos);
	}
	SECTION("a name that needs quoting, read by name") {
		twin.Same("SELECT struct_pack(\"Mixed Case\" := id, \"select\" := name).\"Mixed Case\" AS v FROM far.orders "
		          "ORDER BY id");
		REQUIRE(twin.LastRead().wire.find("struct_pack") != string::npos);
	}
	SECTION("a name that needs quoting, in the whole struct") {
		twin.Same("SELECT struct_pack(\"Mixed Case\" := id, \"select\" := name) AS v FROM far.orders ORDER BY id");
		REQUIRE(twin.LastRead().wire.find("struct_pack") != string::npos);
	}
	SECTION("a struct inside a struct, read by name") {
		twin.Same("SELECT struct_pack(a := struct_pack(x := id, y := name)).a.y AS v FROM far.orders ORDER BY id");
		REQUIRE(twin.LastRead().wire.find("struct_pack") != string::npos);
	}
	SECTION("a struct inside a struct, whole") {
		twin.Same("SELECT struct_pack(a := struct_pack(x := id, y := name)) AS v FROM far.orders ORDER BY id");
		REQUIRE(twin.LastRead().wire.find("struct_pack") != string::npos);
	}
}

TEST_CASE("what the source cannot render is never offered to it", "[transport]") {
	Twin twin;
	twin.Seed();

	twin.Same("SELECT id FROM far.orders WHERE amt > 100 AND (SELECT count(*) FROM far.customers) > 2 ORDER BY id");
	twin.Same("SELECT id FROM far.orders GROUP BY GROUPING SETS ((id), ()) ORDER BY id NULLS LAST");
	twin.Same("SELECT id FROM far.orders o WHERE EXISTS (SELECT 1 FROM far.customers c WHERE c.tenant = o.tenant) "
	          "ORDER BY id");
	twin.Same("SELECT id, name FROM far.orders WHERE name SIMILAR TO 'a.*' ORDER BY id");
	twin.Same("SELECT id FROM far.orders ORDER BY id LIMIT 50 PERCENT");
}

TEST_CASE("a LIKE with an escape crosses as like with a compat_escape option", "[transport][like]") {
	Twin twin;
	twin.Far("CREATE TABLE p(s VARCHAR)");
	twin.Far("INSERT INTO p VALUES ('a%'), ('ab'), ('a!'), ('A%'), ('Ab')");
	twin.Attach();

	auto form =
	    GENERATE(as<std::pair<string, string>> {}, std::make_pair("LIKE", "like"), std::make_pair("NOT LIKE", "like"),
	             std::make_pair("ILIKE", "ilike"), std::make_pair("NOT ILIKE", "ilike"));
	INFO(form.first);
	auto where = "s " + form.first + " 'a!%' ESCAPE '!'";

	twin.Same("SELECT s FROM far.p WHERE " + where + " ORDER BY s", "SELECT s FROM p WHERE " + where + " ORDER BY s");

	auto wire = twin.LastRead().wire;
	REQUIRE(wire.find("\"name\":\"" + form.second + "\"") != string::npos);
	REQUIRE(wire.find("\"name\":\"" + form.second + "_escape\"") == string::npos);
	REQUIRE(wire.find("\"options\":[{\"name\":\"compat_escape\",\"preference\":[\"!\"]}]") != string::npos);

	auto &con = twin.store->con;
	auto catalog = Collected(con.Query("SELECT current_database()"))->GetValue(0, 0).ToString();
	auto decoded = Collected(DecodeSubstraitJson(con, catalog, wire)->Execute());
	auto expected = Collected(con.Query("SELECT s FROM p WHERE " + where + " ORDER BY s"));
	REQUIRE(!decoded->HasError());
	REQUIRE(decoded->RowCount() == expected->RowCount());
	for (idx_t r = 0; r < expected->RowCount(); r++) {
		REQUIRE(decoded->GetValue(0, r) == expected->GetValue(0, r));
	}
}

TEST_CASE("a LIKE without an escape crosses with no options", "[transport][like]") {
	Twin twin;
	twin.Far("CREATE TABLE p(s VARCHAR)");
	twin.Far("INSERT INTO p VALUES ('a!'), ('ab'), ('abc')");
	twin.Attach();

	twin.Same("SELECT s FROM far.p WHERE s LIKE 'a_' ORDER BY s", "SELECT s FROM p WHERE s LIKE 'a_' ORDER BY s");

	auto wire = twin.LastRead().wire;
	REQUIRE(wire.find("\"name\":\"like\"") != string::npos);
	REQUIRE(wire.find("compat_escape") == string::npos);
	REQUIRE(DecodeError(twin, wire) == "");
}

TEST_CASE("compat_single_rows is refused off a single join and outside error or any", "[transport][single_rows]") {
	Twin twin;
	twin.Seed();
	auto compat = [](const string &value) {
		return "\"advancedExtension\":{\"enhancement\":{\"@type\":\"type.googleapis.com/"
		       "crossing.Compat\",\"options\":[{"
		       "\"name\":\"compat_single_rows\",\"preference\":[\"" +
		       value + "\"]}]}},";
	};

	twin.Query("SELECT o.id, c.cname FROM far.orders o LEFT JOIN far.customers c ON o.tenant = c.tenant");
	auto left = twin.LastRead().wire;
	REQUIRE(left.find("\"type\":\"JOIN_TYPE_LEFT\"") != string::npos);
	REQUIRE_THAT(DecodeError(twin, StringUtil::Replace(left, "\"type\":\"JOIN_TYPE_LEFT\"",
	                                                   compat("any") + "\"type\":\"JOIN_TYPE_LEFT\"")),
	             Catch::Contains("only a single join takes compat_single_rows"));

	twin.Query("SELECT id, (SELECT cname FROM far.customers c WHERE c.tenant = o.tenant) FROM far.orders o");
	auto single = twin.LastRead().wire;
	REQUIRE(single.find("\"type\":\"JOIN_TYPE_LEFT_SINGLE\"") != string::npos);
	auto with = [&](const string &value) {
		return StringUtil::Replace(single, "\"type\":\"JOIN_TYPE_LEFT_SINGLE\"",
		                           compat(value) + "\"type\":\"JOIN_TYPE_LEFT_SINGLE\"");
	};
	REQUIRE(DecodeError(twin, with("any")) == "");
	REQUIRE(DecodeError(twin, with("error")) == "");
	REQUIRE_THAT(DecodeError(twin, with("most")), Catch::Contains("compat_single_rows is one of error or any"));
}
