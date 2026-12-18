#include "crossing_substrait.hpp"
#include "substrait_types.hpp"
#include "internal/row_policy.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/enums/set_operation_type.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/relation/query_relation.hpp"
#include "duckdb/main/relation/view_relation.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_data/sample_options.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/group_by_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <functional>
#include <unordered_map>

namespace duckdb {

using duckdb_yyjson::yyjson_arr_get;
using duckdb_yyjson::yyjson_arr_get_first;
using duckdb_yyjson::yyjson_arr_size;
using duckdb_yyjson::yyjson_doc;
using duckdb_yyjson::yyjson_doc_free;
using duckdb_yyjson::yyjson_doc_get_root;
using duckdb_yyjson::yyjson_get_bool;
using duckdb_yyjson::yyjson_get_len;
using duckdb_yyjson::yyjson_get_num;
using duckdb_yyjson::yyjson_get_sint;
using duckdb_yyjson::yyjson_get_str;
using duckdb_yyjson::yyjson_get_uint;
using duckdb_yyjson::yyjson_is_bool;
using duckdb_yyjson::yyjson_is_int;
using duckdb_yyjson::yyjson_is_obj;
using duckdb_yyjson::yyjson_is_str;
using duckdb_yyjson::yyjson_obj_get;
using duckdb_yyjson::yyjson_obj_iter_get_val;
using duckdb_yyjson::yyjson_obj_iter_next;
using duckdb_yyjson::yyjson_obj_iter_with;
using duckdb_yyjson::yyjson_obj_size;
using duckdb_yyjson::yyjson_read;
using duckdb_yyjson::yyjson_val;

namespace {

using Scope = std::function<unique_ptr<ParsedExpression>(idx_t field)>;

string ColumnName(idx_t i) {
	return "c" + std::to_string(i);
}

string TypeList(const vector<LogicalType> &types) {
	string out;
	for (auto &type : types) {
		out += (out.empty() ? "" : ", ") + type.ToString();
	}
	return out;
}

string StrOf(yyjson_val *obj, const char *key) {
	auto *val = obj ? yyjson_obj_get(obj, key) : nullptr;
	if (!val || !yyjson_is_str(val)) {
		return string();
	}
	return yyjson_get_str(val);
}

vector<string> StrArrayOf(yyjson_val *obj, const char *key) {
	vector<string> out;
	auto *arr = obj ? yyjson_obj_get(obj, key) : nullptr;
	if (!arr) {
		return out;
	}
	size_t idx, max;
	yyjson_val *item;
	yyjson_arr_foreach(arr, idx, max, item) {
		if (yyjson_is_str(item)) {
			out.emplace_back(yyjson_get_str(item));
		}
	}
	return out;
}

yyjson_val *Require(yyjson_val *obj, const char *key) {
	auto *val = obj ? yyjson_obj_get(obj, key) : nullptr;
	if (!val) {
		throw InvalidInputException("substrait: missing '%s'", key);
	}
	return val;
}

int64_t Int64Of(yyjson_val *val, int64_t fallback) {
	if (!val) {
		return fallback;
	}
	if (yyjson_is_int(val)) {
		return yyjson_get_sint(val);
	}
	if (yyjson_is_str(val)) {
		return std::stoll(yyjson_get_str(val));
	}
	throw InvalidInputException("substrait: expected an integer");
}

class Decoder {
public:
	Decoder(Connection &conn_p, const string &catalog_p, const SubstraitCatalogCheck &check_p,
	        const CrossingFloorResolver &resolver_p = nullptr)
	    : conn(conn_p), catalog(catalog_p), check(check_p), resolver(resolver_p) {
	}

	void ReadFunctions(yyjson_val *plan) {
		auto *extensions = yyjson_obj_get(plan, "extensions");
		if (extensions) {
			size_t idx, max;
			yyjson_val *entry;
			yyjson_arr_foreach(extensions, idx, max, entry) {
				auto *fn = yyjson_obj_get(entry, "extensionFunction");
				if (!fn) {
					continue;
				}
				auto anchor = Int64Of(yyjson_obj_get(fn, "functionAnchor"), -1);
				functions[NumericCast<uint64_t>(anchor)] = StrOf(fn, "name");
			}
		}
	}

	DecodedStatement DecodeSlices(yyjson_val *plan) {
		ReadFunctions(plan);
		DecodedStatement out;
		size_t idx, max;
		yyjson_val *relation;
		yyjson_arr_foreach(Require(plan, "relations"), idx, max, relation) {
			auto *root = Require(relation, "root");
			auto *wrapped = Require(Require(root, "input"), "extensionSingle");
			auto *detail = Require(wrapped, "detail");
			DecodedSlice slice;
			slice.id = yyjson_get_uint(Require(detail, "id"));
			slice.ordered = yyjson_get_bool(Require(detail, "ordered"));
			auto *input = Require(wrapped, "input");
			auto *write_detail = WriteDetailOf(input);
			if (write_detail) {
				auto *single = yyjson_obj_get(input, "extensionSingle");
				write_reads_rows = true;
				slice.statement = WriteStatement(write_detail, single ? Require(single, "input") : nullptr);
				slice.verb = static_cast<CrossingVerb>(yyjson_get_uint(Require(write_detail, "verb")));
				slice.reads_rows = write_reads_rows;
				slice.write_catalog = WriteCatalog(write_detail);
				size_t type_idx, type_max;
				yyjson_val *type;
				yyjson_arr_foreach(Require(write_detail, "returningTypes"), type_idx, type_max, type) {
					slice.returning_types.push_back(SubstraitTypeFromJson(*conn.context, type));
				}
			} else {
				auto built = Rel(input);
				auto statement = make_uniq<SelectStatement>();
				statement->node = std::move(built.node);
				slice.statement = std::move(statement);
			}
			out.slices.push_back(std::move(slice));
		}
		out.seams = std::move(seams);
		out.single_rows = single_rows;
		return out;
	}

	shared_ptr<Relation> Decode(yyjson_val *plan) {
		ReadFunctions(plan);
		auto *relations = Require(plan, "relations");
		auto *first = yyjson_arr_get_first(relations);
		auto *root = first ? yyjson_obj_get(first, "root") : nullptr;
		if (!root) {
			throw InvalidInputException("substrait: the plan has no root relation");
		}
		auto rel = Rel(Require(root, "input"));
		auto names = StrArrayOf(root, "names");
		if (!names.empty()) {
			vector<unique_ptr<ParsedExpression>> exprs;
			for (idx_t i = 0; i < names.size(); i++) {
				exprs.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(i))));
			}
			rel = Aliased(AsRef(std::move(rel), "crossing_select"), std::move(exprs), names);
		}
		auto statement = make_uniq<SelectStatement>();
		statement->node = std::move(rel.node);
		return make_shared_ptr<QueryRelation>(conn.context, std::move(statement), "crossing_select");
	}

private:
	struct Built {
		unique_ptr<QueryNode> node;
		idx_t width = 0;
	};

	void ReadSingleRows(yyjson_val *join) {
		auto *compat = yyjson_obj_get(yyjson_obj_get(join, "advancedExtension"), "enhancement");
		if (!compat) {
			return;
		}
		if (!DetailIs(compat, "Compat")) {
			throw InvalidInputException("substrait: a join's enhancement is crossing.Compat or nothing");
		}
		if (StrOf(join, "type") != "JOIN_TYPE_LEFT_SINGLE") {
			throw InvalidInputException("substrait: only a single join takes %s", SUBSTRAIT_COMPAT_SINGLE_ROWS);
		}
		size_t idx, max;
		yyjson_val *option;
		yyjson_arr_foreach(yyjson_obj_get(compat, "options"), idx, max, option) {
			if (StrOf(option, "name") != SUBSTRAIT_COMPAT_SINGLE_ROWS) {
				throw InvalidInputException("substrait: a single join takes no option '%s'", StrOf(option, "name"));
			}
			auto values = StrArrayOf(option, "preference");
			SubstraitSingleRows said;
			if (values.size() == 1 && values[0] == "error") {
				said = SubstraitSingleRows::ERROR_ON_MANY;
			} else if (values.size() == 1 && values[0] == "any") {
				said = SubstraitSingleRows::ANY;
			} else {
				throw InvalidInputException("substrait: %s is one of error or any", SUBSTRAIT_COMPAT_SINGLE_ROWS);
			}
			if (single_rows != SubstraitSingleRows::UNSTATED && single_rows != said) {
				throw NotImplementedException("substrait: the single joins of one plan state different %s",
				                              SUBSTRAIT_COMPAT_SINGLE_ROWS);
			}
			single_rows = said;
		}
	}

	static bool DetailIs(yyjson_val *detail, const string &kind) {
		return StrOf(detail, "@type") == string(SUBSTRAIT_TYPE_URL_PREFIX) + kind;
	}

	static yyjson_val *WriteDetailOf(yyjson_val *input) {
		auto *single = yyjson_obj_get(input, "extensionSingle");
		auto *leaf = yyjson_obj_get(input, "extensionLeaf");
		auto *rel = single ? single : leaf;
		if (!rel) {
			return nullptr;
		}
		auto *detail = Require(rel, "detail");
		return DetailIs(detail, "Write") ? detail : nullptr;
	}

	string WriteCatalog(yyjson_val *detail) {
		auto named = StrOf(detail, "catalog");
		return named.empty() ? catalog : named;
	}

	Built SeamRead(yyjson_val *detail) {
		DecodedSeam seam;
		seam.id = yyjson_get_uint(Require(detail, "id"));
		seam.ordered = yyjson_get_bool(Require(detail, "ordered"));
		if (auto *estimate = yyjson_obj_get(detail, "estimate")) {
			seam.estimate = yyjson_get_uint(estimate);
		}
		size_t idx, max;
		yyjson_val *type;
		yyjson_arr_foreach(Require(detail, "types"), idx, max, type) {
			seam.types.push_back(SubstraitTypeFromJson(*conn.context, type));
		}
		vector<unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::FromValue(Value::UBIGINT(seam.id)));
		auto ref = make_uniq<TableFunctionRef>();
		ref->function = make_uniq<FunctionExpression>(
		    Identifier(seam.ordered ? "crossing_seam_ordered_rows" : "crossing_seam_rows"), std::move(arguments));
		vector<unique_ptr<ParsedExpression>> exprs;
		for (idx_t c = 0; c < seam.types.size(); c++) {
			exprs.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(c))));
		}
		seams.push_back(std::move(seam));
		return Numbered(std::move(ref), std::move(exprs));
	}

	vector<unique_ptr<ParsedExpression>> WriteExprs(yyjson_val *values, const Scope &scope) {
		vector<unique_ptr<ParsedExpression>> out;
		size_t idx, max;
		yyjson_val *value;
		yyjson_arr_foreach(values, idx, max, value) {
			out.push_back(Expr(value, scope));
		}
		return out;
	}

	unique_ptr<UpdateSetInfo> SetInfo(const vector<string> &columns, yyjson_val *values, const Scope &scope) {
		auto info = make_uniq<UpdateSetInfo>();
		for (auto &column : columns) {
			info->columns.emplace_back(column);
		}
		info->expressions = WriteExprs(values, scope);
		return info;
	}

	//! True unless every column `expr` names is qualified by `source`, and it holds no subquery or star.
	static bool ReadsTarget(const ParsedExpression &expr, const string &source) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
		case ExpressionClass::STAR:
			return true;
		case ExpressionClass::COLUMN_REF: {
			auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
			return names.size() != 2 || names[0].GetIdentifierName() != source;
		}
		default:
			break;
		}
		bool reads = false;
		ParsedExpressionIterator::EnumerateChildren(
		    expr, [&](const ParsedExpression &child) { reads = reads || ReadsTarget(child, source); });
		return reads;
	}

	static vector<unique_ptr<ParsedExpression>> Returning(const vector<string> &columns, const string &alias) {
		vector<unique_ptr<ParsedExpression>> out;
		for (auto &column : columns) {
			out.push_back(alias.empty() || column == "merge_action"
			                  ? make_uniq<ColumnRefExpression>(Identifier(column))
			                  : make_uniq<ColumnRefExpression>(Identifier(column), Identifier(alias)));
		}
		return out;
	}

	unique_ptr<SQLStatement> WriteStatement(yyjson_val *detail, yyjson_val *input) {
		static constexpr const char *TARGET = "crossing_target";
		static constexpr const char *SOURCE = "crossing_source";
		auto target_columns = StrArrayOf(detail, "targetColumns");
		auto returning = StrArrayOf(detail, "returning");
		auto verb = static_cast<CrossingVerb>(yyjson_get_uint(Require(detail, "verb")));
		auto target_catalog = WriteCatalog(detail);
		if (check && !StrOf(detail, "catalog").empty()) {
			check(target_catalog);
		}
		auto schema = StrOf(detail, "schema");
		auto table = StrOf(detail, "table");
		auto width = target_columns.size();
		Scope scope = [width, target_columns](idx_t field) -> unique_ptr<ParsedExpression> {
			if (field < width) {
				return make_uniq<ColumnRefExpression>(Identifier(target_columns[field]), Identifier(TARGET));
			}
			return make_uniq<ColumnRefExpression>(Identifier(ColumnName(field - width)), Identifier(SOURCE));
		};
		auto target_ref = [&]() {
			auto ref = make_uniq<BaseTableRef>();
			ref->SetQualifiedName(Identifier(target_catalog), Identifier(schema), Identifier(table));
			ref->alias = TARGET;
			return ref;
		};
		unique_ptr<TableRef> source;
		idx_t source_width = 0;
		if (input) {
			auto built = Rel(input);
			source_width = built.width;
			source = AsRef(std::move(built), SOURCE);
		}
		auto *condition = yyjson_obj_get(detail, "condition");
		auto set_columns = StrArrayOf(detail, "setColumns");
		auto *values = Require(detail, "values");

		if (yyjson_get_bool(Require(detail, "merge"))) {
			if (resolver) {
				for (auto merge_verb : {CrossingVerb::SELECT, CrossingVerb::UPDATE, CrossingVerb::DELETE_}) {
					CrossingFloor floor;
					floor.schema = schema;
					floor.table = table;
					floor.verb = merge_verb;
					if (resolver(floor)) {
						throw NotImplementedException("crossing: a MERGE into '%s' cannot apply its row policy", table);
					}
				}
			}
			auto merge = make_uniq<MergeQueryNode>();
			merge->target = target_ref();
			merge->source = std::move(source);
			merge->join_condition = Expr(condition, scope);
			size_t idx, max;
			yyjson_val *entry;
			yyjson_arr_foreach(Require(detail, "actions"), idx, max, entry) {
				auto action = make_uniq<MergeIntoAction>();
				action->action_type = EnumUtil::FromString<MergeActionType>(StrOf(entry, "type").c_str());
				if (auto *action_condition = yyjson_obj_get(entry, "condition")) {
					action->condition = Expr(action_condition, scope);
				}
				auto columns = StrArrayOf(entry, "columns");
				if (action->action_type == MergeActionType::MERGE_UPDATE) {
					action->update_info = SetInfo(columns, Require(entry, "values"), scope);
				} else if (action->action_type == MergeActionType::MERGE_INSERT) {
					for (auto &column : columns) {
						action->insert_columns.emplace_back(column);
					}
					action->expressions = WriteExprs(Require(entry, "values"), scope);
					action->default_values = action->expressions.empty();
				}
				auto when = EnumUtil::FromString<MergeActionCondition>(StrOf(entry, "when").c_str());
				merge->actions[when].push_back(std::move(action));
			}
			merge->returning_list = Returning(returning, TARGET);
			auto statement = make_uniq<MergeIntoStatement>();
			statement->node = std::move(merge);
			return std::move(statement);
		}

		switch (verb) {
		case CrossingVerb::CREATE: {
			if (!source) {
				throw InvalidInputException("substrait: a create table as has no source");
			}
			auto select = make_uniq<SelectNode>();
			for (idx_t c = 0; c < target_columns.size(); c++) {
				auto column = make_uniq<ColumnRefExpression>(Identifier(ColumnName(c)));
				column->SetAlias(Identifier(target_columns[c]));
				select->select_list.push_back(std::move(column));
			}
			select->from_table = std::move(source);
			auto query = make_uniq<SelectStatement>();
			query->node = std::move(select);
			auto info = make_uniq<CreateTableInfo>(
			    QualifiedName(Identifier(target_catalog), Identifier(schema), Identifier(table)));
			info->query = std::move(query);
			info->on_conflict = static_cast<OnCreateConflict>(yyjson_get_uint(Require(detail, "onConflict")));
			auto statement = make_uniq<CreateStatement>();
			statement->info = std::move(info);
			return std::move(statement);
		}
		case CrossingVerb::INSERT: {
			auto insert = make_uniq<InsertQueryNode>();
			insert->SetQualifiedName(Identifier(target_catalog), Identifier(schema), Identifier(table));
			for (auto &column : set_columns) {
				insert->columns.emplace_back(column);
			}
			if (source) {
				auto select = make_uniq<SelectNode>();
				for (idx_t c = 0; c < source_width; c++) {
					select->select_list.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(c))));
				}
				select->from_table = std::move(source);
				auto statement = make_uniq<SelectStatement>();
				statement->node = std::move(select);
				insert->select_statement = std::move(statement);
			} else {
				insert->default_values = true;
			}
			insert->returning_list = Returning(returning, "");
			auto statement = make_uniq<InsertStatement>();
			statement->node = std::move(insert);
			return std::move(statement);
		}
		case CrossingVerb::UPDATE: {
			auto update = make_uniq<UpdateQueryNode>();
			update->table = target_ref();
			update->from_table = std::move(source);
			update->set_info = SetInfo(set_columns, values, scope);
			auto addressed = condition ? Expr(condition, scope) : nullptr;
			bool reads_rows = !returning.empty() || (addressed && ReadsTarget(*addressed, SOURCE));
			for (auto &value : update->set_info->expressions) {
				reads_rows |= ReadsTarget(*value, SOURCE);
			}
			update->set_info->condition = std::move(addressed);
			write_reads_rows = reads_rows;
			update->returning_list = Returning(returning, TARGET);
			auto statement = make_uniq<UpdateStatement>();
			statement->node = std::move(update);
			return std::move(statement);
		}
		case CrossingVerb::DELETE_: {
			auto del = make_uniq<DeleteQueryNode>();
			del->table = target_ref();
			if (source) {
				del->using_clauses.push_back(std::move(source));
			}
			auto addressed = condition ? Expr(condition, scope) : nullptr;
			bool reads_rows = !returning.empty() || (addressed && ReadsTarget(*addressed, SOURCE));
			del->condition = std::move(addressed);
			write_reads_rows = reads_rows;
			del->returning_list = Returning(returning, TARGET);
			auto statement = make_uniq<DeleteStatement>();
			statement->node = std::move(del);
			return std::move(statement);
		}
		default:
			throw InvalidInputException("substrait: '%s' is not a write verb", CrossingVerbName(verb));
		}
	}

	string FunctionName(yyjson_val *node) {
		auto ref = Int64Of(yyjson_obj_get(node, "functionReference"), -1);
		auto it = functions.find(NumericCast<uint64_t>(ref));
		if (it == functions.end()) {
			throw InvalidInputException("substrait: unknown function reference %lld", ref);
		}
		return it->second;
	}

	vector<unique_ptr<ParsedExpression>> Arguments(yyjson_val *node, const Scope &scope) {
		vector<unique_ptr<ParsedExpression>> out;
		auto *arguments = yyjson_obj_get(node, "arguments");
		if (!arguments) {
			return out;
		}
		size_t idx, max;
		yyjson_val *entry;
		yyjson_arr_foreach(arguments, idx, max, entry) {
			out.push_back(Expr(Require(entry, "value"), scope));
		}
		return out;
	}

	vector<OrderByNode> Orders(yyjson_val *sorts, const Scope &scope) {
		vector<OrderByNode> orders;
		if (!sorts) {
			return orders;
		}
		size_t idx, max;
		yyjson_val *field;
		yyjson_arr_foreach(sorts, idx, max, field) {
			auto direction = StrOf(field, "direction");
			auto type = direction.find("DESC") != string::npos ? OrderType::DESCENDING : OrderType::ASCENDING;
			auto nulls = direction.find("NULLS_FIRST") != string::npos ? OrderByNullType::NULLS_FIRST
			                                                           : OrderByNullType::NULLS_LAST;
			orders.emplace_back(type, nulls, Expr(Require(field, "expr"), scope));
		}
		return orders;
	}

	unique_ptr<ParsedExpression> Literal(yyjson_val *lit) {
		if (!yyjson_is_obj(lit) || yyjson_obj_size(lit) < 1) {
			throw InvalidInputException("substrait: a literal must be an object");
		}
		auto iter = yyjson_obj_iter_with(lit);
		auto *iter_key = yyjson_obj_iter_next(&iter);
		string key = yyjson_get_str(iter_key);
		auto *body = yyjson_obj_iter_get_val(iter_key);
		if (key == "null") {
			return ConstantExpression::FromValue(Value(SubstraitTypeFromJson(*conn.context, body)));
		}
		if (key == "boolean") {
			return ConstantExpression::FromValue(Value::BOOLEAN(yyjson_get_bool(body)));
		}
		if (key == "i8") {
			return ConstantExpression::FromValue(Value::TINYINT(NumericCast<int8_t>(Int64Of(body, 0))));
		}
		if (key == "i16") {
			return ConstantExpression::FromValue(Value::SMALLINT(NumericCast<int16_t>(Int64Of(body, 0))));
		}
		if (key == "i32") {
			return ConstantExpression::FromValue(Value::INTEGER(NumericCast<int32_t>(Int64Of(body, 0))));
		}
		if (key == "i64") {
			return ConstantExpression::FromValue(Value::BIGINT(Int64Of(body, 0)));
		}
		if (key == "fp32") {
			return ConstantExpression::FromValue(Value::FLOAT(static_cast<float>(yyjson_get_num(body))));
		}
		if (key == "fp64") {
			return ConstantExpression::FromValue(Value::DOUBLE(yyjson_get_num(body)));
		}
		if (key == "string") {
			return ConstantExpression::FromValue(Value(string(yyjson_get_str(body), yyjson_get_len(body))));
		}
		if (key == "date") {
			return ConstantExpression::FromValue(Value::DATE(date_t(NumericCast<int32_t>(Int64Of(body, 0)))));
		}
		throw InvalidInputException("substrait: unsupported literal '%s'", key);
	}

	unique_ptr<ParsedExpression> ScalarFunction(yyjson_val *node, const Scope &scope) {
		auto name = FunctionName(node);
		auto args = Arguments(node, scope);
		auto binary = [&](ExpressionType type) -> unique_ptr<ParsedExpression> {
			if (args.size() != 2) {
				throw InvalidInputException("substrait: '%s' takes two arguments", name);
			}
			return make_uniq<ComparisonExpression>(type, std::move(args[0]), std::move(args[1]));
		};
		if (name == "equal") {
			return binary(ExpressionType::COMPARE_EQUAL);
		}
		if (name == "not_equal") {
			return binary(ExpressionType::COMPARE_NOTEQUAL);
		}
		if (name == "lt") {
			return binary(ExpressionType::COMPARE_LESSTHAN);
		}
		if (name == "lte") {
			return binary(ExpressionType::COMPARE_LESSTHANOREQUALTO);
		}
		if (name == "gt") {
			return binary(ExpressionType::COMPARE_GREATERTHAN);
		}
		if (name == "gte") {
			return binary(ExpressionType::COMPARE_GREATERTHANOREQUALTO);
		}
		if (name == "is_distinct_from") {
			return binary(ExpressionType::COMPARE_DISTINCT_FROM);
		}
		if (name == "is_not_distinct_from") {
			return binary(ExpressionType::COMPARE_NOT_DISTINCT_FROM);
		}
		if (name == "and") {
			return make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(args));
		}
		if (name == "or") {
			return make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(args));
		}
		if (name == "not") {
			return make_uniq<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(args));
		}
		if (name == "is_null") {
			return make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, std::move(args));
		}
		if (name == "is_not_null") {
			return make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(args));
		}
		if (name == "coalesce") {
			return make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(args));
		}
		if (name == "struct_pack") {
			auto type = SubstraitTypeFromJson(*conn.context, Require(node, "outputType"));
			auto &fields = StructType::GetChildTypes(type);
			if (fields.size() != args.size()) {
				throw InvalidInputException("substrait: struct_pack has %llu arguments and %llu fields", args.size(),
				                            fields.size());
			}
			for (idx_t i = 0; i < args.size(); i++) {
				args[i]->SetAlias(Identifier(fields[i].first));
			}
		}
		string escape;
		if (TryCompatEscape(node, escape)) {
			auto with_escape = LikeWithEscape(DuckDBFunctionName(name));
			if (with_escape.empty()) {
				throw InvalidInputException("substrait: '%s' takes no %s option", name, SUBSTRAIT_COMPAT_ESCAPE);
			}
			args.push_back(ConstantExpression::FromValue(Value(escape)));
			return make_uniq<FunctionExpression>(Identifier(with_escape), std::move(args));
		}
		return make_uniq<FunctionExpression>(Identifier(DuckDBFunctionName(name)), std::move(args));
	}

	static bool TryCompatEscape(yyjson_val *fn, string &out) {
		size_t idx, max;
		yyjson_val *option;
		yyjson_arr_foreach(yyjson_obj_get(fn, "options"), idx, max, option) {
			if (StrOf(option, "name") != SUBSTRAIT_COMPAT_ESCAPE) {
				continue;
			}
			auto *preference = yyjson_obj_get(option, "preference");
			if (yyjson_arr_size(preference) != 1 || !yyjson_is_str(yyjson_arr_get_first(preference))) {
				throw InvalidInputException("substrait: %s takes one string", SUBSTRAIT_COMPAT_ESCAPE);
			}
			out = yyjson_get_str(yyjson_arr_get_first(preference));
			return true;
		}
		return false;
	}

	static bool ApplyBound(yyjson_val *bound, bool lower, bool range, WindowBoundary &out,
	                       unique_ptr<ParsedExpression> &offset_out) {
		if (!bound) {
			return false;
		}
		if (yyjson_obj_get(bound, "unbounded")) {
			out = lower ? WindowBoundary::UNBOUNDED_PRECEDING : WindowBoundary::UNBOUNDED_FOLLOWING;
			return true;
		}
		if (yyjson_obj_get(bound, "currentRow")) {
			out = range ? WindowBoundary::CURRENT_ROW_RANGE : WindowBoundary::CURRENT_ROW_ROWS;
			return true;
		}
		auto *preceding = yyjson_obj_get(bound, "preceding");
		auto *following = yyjson_obj_get(bound, "following");
		auto *side = preceding ? preceding : following;
		if (!side) {
			return false;
		}
		auto offset = Int64Of(yyjson_obj_get(side, "offset"), 0);
		offset_out = ConstantExpression::FromValue(Value::BIGINT(offset));
		if (preceding) {
			out = range ? WindowBoundary::EXPR_PRECEDING_RANGE : WindowBoundary::EXPR_PRECEDING_ROWS;
		} else {
			out = range ? WindowBoundary::EXPR_FOLLOWING_RANGE : WindowBoundary::EXPR_FOLLOWING_ROWS;
		}
		return true;
	}

	unique_ptr<ParsedExpression> WindowFunction(yyjson_val *node, const Scope &scope) {
		auto name = DuckDBFunctionName(FunctionName(node));
		auto window = make_uniq<WindowExpression>("", "", name);
		for (auto &arg : Arguments(node, scope)) {
			window->GetArgumentsMutable().emplace_back(std::move(arg));
		}
		if (auto *partitions = yyjson_obj_get(node, "partitions")) {
			size_t idx, max;
			yyjson_val *partition;
			yyjson_arr_foreach(partitions, idx, max, partition) {
				window->PartitionsMutable().push_back(Expr(partition, scope));
			}
		}
		window->OrderByMutable() = Orders(yyjson_obj_get(node, "sorts"), scope);
		window->ArgOrdersMutable() = Orders(yyjson_obj_get(node, "argumentSorts"), scope);
		window->DistinctMutable() = StrOf(node, "invocation") == "AGGREGATION_INVOCATION_DISTINCT";
		bool range = StrOf(node, "boundsType") == "BOUNDS_TYPE_RANGE";
		WindowBoundary start = WindowBoundary::INVALID;
		WindowBoundary end = WindowBoundary::INVALID;
		unique_ptr<ParsedExpression> start_expr;
		unique_ptr<ParsedExpression> end_expr;
		if (ApplyBound(yyjson_obj_get(node, "lowerBound"), true, range, start, start_expr) &&
		    ApplyBound(yyjson_obj_get(node, "upperBound"), false, range, end, end_expr)) {
			window->WindowStartMutable() = start;
			window->WindowEndMutable() = end;
			window->StartExprMutable() = std::move(start_expr);
			window->EndExprMutable() = std::move(end_expr);
		}
		return std::move(window);
	}

	unique_ptr<ParsedExpression> Expr(yyjson_val *node, const Scope &scope) {
		if (auto *selection = yyjson_obj_get(node, "selection")) {
			auto *direct = Require(selection, "directReference");
			auto *field = Require(direct, "structField");
			return scope(NumericCast<idx_t>(Int64Of(yyjson_obj_get(field, "field"), 0)));
		}
		if (auto *literal = yyjson_obj_get(node, "literal")) {
			return Literal(literal);
		}
		if (auto *fn = yyjson_obj_get(node, "scalarFunction")) {
			return ScalarFunction(fn, scope);
		}
		if (auto *window = yyjson_obj_get(node, "windowFunction")) {
			return WindowFunction(window, scope);
		}
		if (auto *cast = yyjson_obj_get(node, "cast")) {
			auto type = SubstraitTypeFromJson(*conn.context, Require(cast, "type"));
			auto behaviour = StrOf(cast, "failureBehavior");
			return make_uniq<CastExpression>(type, Expr(Require(cast, "input"), scope),
			                                 behaviour == "FAILURE_BEHAVIOR_RETURN_NULL");
		}
		if (auto *if_then = yyjson_obj_get(node, "ifThen")) {
			auto result = make_uniq<CaseExpression>();
			size_t idx, max;
			yyjson_val *clause;
			yyjson_arr_foreach(Require(if_then, "ifs"), idx, max, clause) {
				CaseCheck check;
				check.when_expr = Expr(Require(clause, "if"), scope);
				check.then_expr = Expr(Require(clause, "then"), scope);
				result->CaseChecksMutable().push_back(std::move(check));
			}
			auto *else_node = yyjson_obj_get(if_then, "else");
			result->ElseMutable() = else_node ? Expr(else_node, scope) : ConstantExpression::FromValue(Value());
			return std::move(result);
		}
		if (auto *in = yyjson_obj_get(node, "singularOrList")) {
			vector<unique_ptr<ParsedExpression>> children;
			children.push_back(Expr(Require(in, "value"), scope));
			size_t idx, max;
			yyjson_val *option;
			yyjson_arr_foreach(Require(in, "options"), idx, max, option) {
				children.push_back(Expr(option, scope));
			}
			return make_uniq<OperatorExpression>(ExpressionType::COMPARE_IN, std::move(children));
		}
		throw InvalidInputException("substrait: unsupported expression");
	}

	static Scope PositionalScope() {
		return [](idx_t field) -> unique_ptr<ParsedExpression> {
			return make_uniq<ColumnRefExpression>(Identifier(ColumnName(field)));
		};
	}

	//! Everything a parent reads emits c0..c(width-1), so a parent never needs it bound to name its columns.
	//! An EmptyRead of width 0 emits one unnamed NULL instead: no parent names it, but `*` and a root
	//! without names pass it on.
	static unique_ptr<TableRef> AsRef(Built built, const string &alias) {
		auto statement = make_uniq<SelectStatement>();
		statement->node = std::move(built.node);
		return make_uniq<SubqueryRef>(std::move(statement), Identifier(alias));
	}

	static Built Aliased(unique_ptr<TableRef> from, vector<unique_ptr<ParsedExpression>> exprs,
	                     const vector<string> &aliases) {
		auto select = make_uniq<SelectNode>();
		select->from_table = std::move(from);
		for (idx_t i = 0; i < exprs.size(); i++) {
			exprs[i]->SetAlias(Identifier(aliases[i]));
			select->select_list.push_back(std::move(exprs[i]));
		}
		Built out;
		out.width = select->select_list.size();
		out.node = std::move(select);
		return out;
	}

	static Built Numbered(unique_ptr<TableRef> from, vector<unique_ptr<ParsedExpression>> exprs) {
		vector<string> aliases;
		for (idx_t i = 0; i < exprs.size(); i++) {
			aliases.push_back(ColumnName(i));
		}
		return Aliased(std::move(from), std::move(exprs), aliases);
	}

	Built WrapSelect(Built child, const std::function<void(SelectNode &)> &shape) {
		auto width = child.width;
		auto select = make_uniq<SelectNode>();
		select->select_list.push_back(make_uniq<StarExpression>());
		select->from_table = AsRef(std::move(child), "crossing_select");
		shape(*select);
		Built out;
		out.width = width;
		out.node = std::move(select);
		return out;
	}

	Built EmptyRead(yyjson_val *read) {
		auto *types = Require(Require(Require(read, "baseSchema"), "struct"), "types");
		auto select = make_uniq<SelectNode>();
		select->from_table = make_uniq<EmptyTableRef>();
		select->where_clause = ConstantExpression::FromValue(Value::BOOLEAN(false));
		size_t idx, max;
		yyjson_val *type;
		yyjson_arr_foreach(types, idx, max, type) {
			auto column = ConstantExpression::FromValue(Value(SubstraitTypeFromJson(*conn.context, type)));
			column->SetAlias(Identifier(ColumnName(idx)));
			select->select_list.push_back(std::move(column));
		}
		Built out;
		out.width = select->select_list.size();
		if (select->select_list.empty()) {
			select->select_list.push_back(ConstantExpression::FromValue(Value()));
		}
		out.node = std::move(select);
		return out;
	}

	vector<LogicalType> BaseSchemaTypes(yyjson_val *read) {
		vector<LogicalType> types;
		size_t idx, max;
		yyjson_val *type;
		yyjson_arr_foreach(Require(Require(Require(read, "baseSchema"), "struct"), "types"), idx, max, type) {
			types.push_back(SubstraitTypeFromJson(*conn.context, type));
		}
		return types;
	}

	Built RowsRead(yyjson_val *read, yyjson_val *rows) {
		auto types = BaseSchemaTypes(read);
		auto list = make_uniq<ExpressionListRef>();
		list->alias = "crossing_rows";
		size_t idx, max;
		yyjson_val *row;
		yyjson_arr_foreach(rows, idx, max, row) {
			auto *fields = Require(row, "fields");
			if (yyjson_arr_size(fields) != types.size()) {
				throw InvalidInputException("substrait: a row has %llu fields but its table has %llu columns",
				                            yyjson_arr_size(fields), types.size());
			}
			vector<unique_ptr<ParsedExpression>> cells;
			size_t field_idx, field_max;
			yyjson_val *field;
			yyjson_arr_foreach(fields, field_idx, field_max, field) {
				// The cast keeps the planned type: a VALUES list otherwise infers its columns from the cells.
				cells.push_back(make_uniq<CastExpression>(types[field_idx], Expr(field, PositionalScope()), false));
			}
			list->values.push_back(std::move(cells));
		}
		vector<unique_ptr<ParsedExpression>> exprs;
		for (idx_t i = 0; i < types.size(); i++) {
			exprs.push_back(make_uniq<ColumnRefExpression>(Identifier("col" + std::to_string(i))));
		}
		return Numbered(std::move(list), std::move(exprs));
	}

	// Fields are positions in the schema the plan was built against, so they mean nothing against any other.
	void RequireSchemaUnchanged(yyjson_val *read, const string &schema, const string &table,
	                            const vector<ColumnDefinition> &columns) {
		auto expected_names = StrArrayOf(Require(read, "baseSchema"), "names");
		auto expected_types = BaseSchemaTypes(read);
		vector<string> names;
		vector<LogicalType> types;
		for (auto &column : columns) {
			names.push_back(column.Name().GetIdentifierName());
			types.push_back(column.Type());
		}
		if (names.size() == expected_names.size() + 1 && names.back() == "rowid") {
			names.pop_back();
			types.pop_back();
		}
		if (names != expected_names || types != expected_types) {
			throw CatalogException("crossing: '%s.%s' changed on the source: it now has [%s] as [%s], the plan expects "
			                       "[%s] as [%s]; refresh the attach",
			                       schema, table, StringUtil::Join(names, ", "), TypeList(types),
			                       StringUtil::Join(expected_names, ", "), TypeList(expected_types));
		}
	}

	Built Read(yyjson_val *read) {
		if (auto *table = yyjson_obj_get(read, "virtualTable")) {
			auto *rows = yyjson_obj_get(table, "expressions");
			return rows && yyjson_arr_size(rows) > 0 ? RowsRead(read, rows) : EmptyRead(read);
		}
		auto *named = Require(read, "namedTable");
		auto names = StrArrayOf(named, "names");
		if (names.size() != 2 && names.size() != 3) {
			throw InvalidInputException("substrait: a named table needs [schema, table]");
		}
		if (names.size() == 3 && check) {
			check(names[0]);
		}
		auto ref = make_uniq<BaseTableRef>();
		ref->SetQualifiedName(Identifier(names.size() == 3 ? names[0] : catalog), Identifier(names[names.size() - 2]),
		                      Identifier(names.back()));
		shared_ptr<Relation> rel = make_shared_ptr<ViewRelation>(conn.context, std::move(ref), names.back());
		RequireSchemaUnchanged(read, names[names.size() - 2], names.back(), rel->Columns());
		auto &columns = rel->Columns();
		vector<idx_t> fields;
		auto *projection = yyjson_obj_get(read, "projection");
		auto *select = projection ? yyjson_obj_get(projection, "select") : nullptr;
		auto *items = select ? yyjson_obj_get(select, "structItems") : nullptr;
		if (items) {
			size_t idx, max;
			yyjson_val *item;
			yyjson_arr_foreach(items, idx, max, item) {
				fields.push_back(NumericCast<idx_t>(Int64Of(yyjson_obj_get(item, "field"), 0)));
			}
		} else {
			for (idx_t i = 0; i < columns.size(); i++) {
				fields.push_back(i);
			}
		}
		vector<unique_ptr<ParsedExpression>> exprs;
		for (auto field : fields) {
			if (field > columns.size()) {
				throw InvalidInputException("substrait: field %llu is past the end of the table", field);
			}
			exprs.push_back(field == columns.size() ? make_uniq<ColumnRefExpression>(Identifier("rowid"))
			                                        : make_uniq<ColumnRefExpression>(columns[field].Name()));
		}
		auto &read_catalog = names.size() == 3 ? names[0] : catalog;
		if (resolver && IsView(read_catalog, names[names.size() - 2], names.back())) {
			vector<unique_ptr<ParsedExpression>> arguments;
			arguments.push_back(ConstantExpression::String(read_catalog));
			arguments.push_back(ConstantExpression::String(names[names.size() - 2]));
			arguments.push_back(ConstantExpression::String(names.back()));
			auto view = make_uniq<TableFunctionRef>();
			view->function =
			    make_uniq<FunctionExpression>(Identifier(CROSSING_VIEW_ROWS_FUNCTION), std::move(arguments));
			return Numbered(std::move(view), std::move(exprs));
		}
		return Numbered(rel->GetTableRef(), std::move(exprs));
	}

	bool IsView(const string &in_catalog, const string &schema, const string &name) {
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
		                       QualifiedName(Identifier(in_catalog), Identifier(schema), Identifier(name)));
		auto entry = Catalog::GetEntry(*conn.context, lookup, OnEntryNotFound::RETURN_NULL);
		return entry && entry->type == CatalogType::VIEW_ENTRY;
	}

	Built JoinLike(yyjson_val *left_node, yyjson_val *right_node, const string &type_name, yyjson_val *expression,
	               JoinRefType ref_type) {
		auto left = Rel(left_node);
		auto right = Rel(right_node);
		auto left_width = left.width;
		auto right_width = right.width;
		Scope scope = [left_width](idx_t field) -> unique_ptr<ParsedExpression> {
			if (field < left_width) {
				return make_uniq<ColumnRefExpression>(Identifier(ColumnName(field)), "l");
			}
			return make_uniq<ColumnRefExpression>(Identifier(ColumnName(field - left_width)), "r");
		};
		auto join = make_uniq<JoinRef>(ref_type);
		join->left = AsRef(std::move(left), "l");
		join->right = AsRef(std::move(right), "r");
		bool left_only = false;
		bool mark = false;
		if (ref_type != JoinRefType::CROSS && ref_type != JoinRefType::POSITIONAL) {
			if (type_name == "JOIN_TYPE_INNER") {
				join->type = JoinType::INNER;
			} else if (type_name == "JOIN_TYPE_LEFT") {
				join->type = JoinType::LEFT;
			} else if (type_name == "JOIN_TYPE_RIGHT") {
				join->type = JoinType::RIGHT;
			} else if (type_name == "JOIN_TYPE_OUTER") {
				join->type = JoinType::OUTER;
			} else if (type_name == "JOIN_TYPE_LEFT_SINGLE") {
				join->type = JoinType::SINGLE;
			} else if (type_name == "JOIN_TYPE_LEFT_SEMI") {
				join->type = JoinType::SEMI;
				left_only = true;
			} else if (type_name == "JOIN_TYPE_LEFT_ANTI") {
				join->type = JoinType::ANTI;
				left_only = true;
			} else if (type_name == "JOIN_TYPE_LEFT_MARK") {
				join->type = JoinType::MARK;
				left_only = true;
				mark = true;
			} else {
				throw InvalidInputException("substrait: unsupported join type '%s'", type_name);
			}
			if (expression) {
				join->condition = Expr(expression, scope);
			} else {
				join->condition = ConstantExpression::FromValue(Value::BOOLEAN(true));
			}
		}
		vector<unique_ptr<ParsedExpression>> exprs;
		for (idx_t i = 0; i < left_width; i++) {
			exprs.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(i)), "l"));
		}
		if (!left_only) {
			for (idx_t i = 0; i < right_width; i++) {
				exprs.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(i)), "r"));
			}
		}
		if (mark) {
			exprs.push_back(make_uniq<ColumnRefExpression>(Identifier("__mark_join_marker")));
		}
		return Numbered(std::move(join), std::move(exprs));
	}

	Built Aggregate(yyjson_val *node) {
		auto child = Rel(Require(node, "input"));
		auto scope = PositionalScope();
		vector<unique_ptr<ParsedExpression>> groups;
		auto *groupings = yyjson_obj_get(node, "groupings");
		if (groupings && yyjson_arr_size(groupings) > 1) {
			throw InvalidInputException("substrait: grouping sets are not supported");
		}
		auto *grouping = groupings ? yyjson_arr_get_first(groupings) : nullptr;
		auto *group_exprs = grouping ? yyjson_obj_get(grouping, "groupingExpressions") : nullptr;
		if (group_exprs) {
			size_t idx, max;
			yyjson_val *group;
			yyjson_arr_foreach(group_exprs, idx, max, group) {
				groups.push_back(Expr(group, scope));
			}
		}
		vector<unique_ptr<ParsedExpression>> select;
		for (auto &group : groups) {
			select.push_back(group->Copy());
		}
		auto *measures = yyjson_obj_get(node, "measures");
		if (measures) {
			size_t idx, max;
			yyjson_val *entry;
			yyjson_arr_foreach(measures, idx, max, entry) {
				auto *measure = Require(entry, "measure");
				auto name = DuckDBFunctionName(FunctionName(measure));
				auto args = Arguments(measure, scope);
				unique_ptr<ParsedExpression> filter;
				if (auto *filter_node = yyjson_obj_get(entry, "filter")) {
					filter = Expr(filter_node, scope);
				}
				unique_ptr<OrderModifier> order;
				auto orders = Orders(yyjson_obj_get(measure, "sorts"), scope);
				if (!orders.empty()) {
					order = make_uniq<OrderModifier>();
					order->orders = std::move(orders);
				}
				bool distinct = StrOf(measure, "invocation") == "AGGREGATION_INVOCATION_DISTINCT";
				select.push_back(make_uniq<FunctionExpression>(Identifier(name), std::move(args), std::move(filter),
				                                               std::move(order), distinct));
			}
		}
		auto result = Numbered(AsRef(std::move(child), "crossing_select"), std::move(select));
		auto &select_node = result.node->Cast<SelectNode>();
		if (groups.empty()) {
			select_node.aggregate_handling = AggregateHandling::FORCE_AGGREGATES;
		} else {
			select_node.aggregate_handling = AggregateHandling::STANDARD_HANDLING;
			GroupingSet set;
			for (idx_t i = 0; i < groups.size(); i++) {
				set.emplace(i);
				select_node.groups.group_expressions.push_back(std::move(groups[i]));
			}
			select_node.groups.grouping_sets.push_back(std::move(set));
		}
		return result;
	}

	Built Project(yyjson_val *project) {
		auto child = Rel(Require(project, "input"));
		auto width = child.width;
		vector<unique_ptr<ParsedExpression>> all;
		for (idx_t i = 0; i < width; i++) {
			all.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(i))));
		}
		if (auto *expressions = yyjson_obj_get(project, "expressions")) {
			size_t idx, max;
			yyjson_val *expression;
			yyjson_arr_foreach(expressions, idx, max, expression) {
				all.push_back(Expr(expression, PositionalScope()));
			}
		}
		auto *common = yyjson_obj_get(project, "common");
		auto *emit = common ? yyjson_obj_get(common, "emit") : nullptr;
		auto *mapping = emit ? yyjson_obj_get(emit, "outputMapping") : nullptr;
		vector<unique_ptr<ParsedExpression>> exprs;
		if (mapping) {
			size_t idx, max;
			yyjson_val *entry;
			yyjson_arr_foreach(mapping, idx, max, entry) {
				auto k = NumericCast<idx_t>(Int64Of(entry, 0));
				if (k >= all.size()) {
					throw InvalidInputException("substrait: emit index %llu out of range", k);
				}
				exprs.push_back(all[k]->Copy());
			}
		} else {
			exprs = std::move(all);
		}
		return Numbered(AsRef(std::move(child), "crossing_select"), std::move(exprs));
	}

	static string CteName(uint64_t index) {
		return "crossing_cte_" + std::to_string(index);
	}

	Built MaterializedCte(yyjson_val *definition_node, yyjson_val *body_node, uint64_t index) {
		auto definition = Rel(definition_node);
		cte_widths[index] = definition.width;
		auto body = Rel(body_node);
		auto cte = make_uniq<CommonTableExpressionInfo>();
		cte->query_node = std::move(definition.node);
		cte->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
		// On a node of its own: the body may hold a nested CTE whose definition reads this one.
		auto result = WrapSelect(std::move(body), [](SelectNode &) {});
		result.node->cte_map.map.insert(Identifier(CteName(index)), std::move(cte));
		return result;
	}

	Built CteRef(uint64_t index) {
		auto width = cte_widths.find(index);
		if (width == cte_widths.end()) {
			throw InvalidInputException("substrait: a reference to CTE %llu outside its definition", index);
		}
		auto ref = make_uniq<BaseTableRef>();
		ref->SetQualifiedName(Identifier(), Identifier(), Identifier(CteName(index)));
		auto select = make_uniq<SelectNode>();
		select->select_list.push_back(make_uniq<StarExpression>());
		select->from_table = std::move(ref);
		Built out;
		out.width = width->second;
		out.node = std::move(select);
		return out;
	}

	Built Extension(yyjson_val *node, bool multi) {
		auto *detail = Require(node, "detail");
		auto type_url = StrOf(detail, "@type");
		auto prefix = string(SUBSTRAIT_TYPE_URL_PREFIX);
		if (type_url.compare(0, prefix.size(), prefix) != 0) {
			throw InvalidInputException("substrait: unsupported extension relation '%s'", type_url);
		}
		auto kind = type_url.substr(prefix.size());
		if (multi) {
			auto *inputs = Require(node, "inputs");
			if (yyjson_arr_size(inputs) != 2) {
				throw InvalidInputException("substrait: %s needs two inputs", kind);
			}
			if (kind == "AsOfJoin") {
				return JoinLike(yyjson_arr_get(inputs, 0), yyjson_arr_get(inputs, 1), StrOf(detail, "type"),
				                yyjson_obj_get(detail, "expression"), JoinRefType::ASOF);
			}
			if (kind == "MaterializedCte") {
				return MaterializedCte(yyjson_arr_get(inputs, 0), yyjson_arr_get(inputs, 1),
				                       yyjson_get_uint(Require(detail, "cte")));
			}
			if (kind == "PositionalJoin") {
				return JoinLike(yyjson_arr_get(inputs, 0), yyjson_arr_get(inputs, 1), "", nullptr,
				                JoinRefType::POSITIONAL);
			}
			throw InvalidInputException("substrait: unsupported extension relation '%s'", kind);
		}
		auto child = Rel(Require(node, "input"));
		auto scope = PositionalScope();
		if (kind == "Sample") {
			auto method = EnumUtil::FromString<SampleMethod>(StrOf(detail, "method").c_str());
			auto size = StrOf(detail, "size");
			auto *percentage = yyjson_obj_get(detail, "percentage");
			bool is_percentage = percentage && yyjson_is_bool(percentage) && yyjson_get_bool(percentage);
			auto *seed = yyjson_obj_get(detail, "seed");
			return WrapSelect(std::move(child), [&](SelectNode &select) {
				auto options = make_uniq<SampleOptions>();
				options->method = method;
				options->is_percentage = is_percentage;
				options->sample_size = is_percentage ? Value::DOUBLE(std::stod(size)) : Value::BIGINT(std::stoll(size));
				if (seed && yyjson_is_int(seed)) {
					options->SetSeed(NumericCast<idx_t>(yyjson_get_uint(seed)));
				}
				select.sample = std::move(options);
			});
		}
		if (kind == "DistinctOn") {
			vector<unique_ptr<ParsedExpression>> targets;
			if (auto *target_nodes = yyjson_obj_get(detail, "targets")) {
				size_t idx, max;
				yyjson_val *target;
				yyjson_arr_foreach(target_nodes, idx, max, target) {
					targets.push_back(Expr(target, scope));
				}
			}
			auto orders = Orders(yyjson_obj_get(detail, "sorts"), scope);
			return WrapSelect(std::move(child), [&](SelectNode &select) {
				auto distinct = make_uniq<DistinctModifier>();
				distinct->distinct_on_targets = std::move(targets);
				select.modifiers.push_back(std::move(distinct));
				if (!orders.empty()) {
					auto order = make_uniq<OrderModifier>();
					order->orders = std::move(orders);
					select.modifiers.push_back(std::move(order));
				}
			});
		}
		if (kind == "Pivot") {
			auto group_count = NumericCast<idx_t>(Int64Of(yyjson_obj_get(detail, "groupCount"), 0));
			auto values = StrArrayOf(detail, "pivotValues");
			vector<unique_ptr<ParsedExpression>> empty;
			if (auto *empty_nodes = yyjson_obj_get(detail, "empty")) {
				size_t idx, max;
				yyjson_val *entry;
				yyjson_arr_foreach(empty_nodes, idx, max, entry) {
					empty.push_back(Expr(entry, scope));
				}
			}
			auto aggregate_count = empty.size();
			auto names_column = ColumnName(group_count + aggregate_count);
			vector<unique_ptr<ParsedExpression>> exprs;
			for (idx_t g = 0; g < group_count; g++) {
				exprs.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(g))));
			}
			vector<string> seen;
			for (auto &value : values) {
				bool duplicate = false;
				for (auto &prior : seen) {
					duplicate = duplicate || prior == value;
				}
				if (duplicate) {
					continue;
				}
				seen.push_back(value);
				for (idx_t a = 0; a < aggregate_count; a++) {
					vector<unique_ptr<ParsedExpression>> position_args;
					position_args.push_back(make_uniq<ColumnRefExpression>(Identifier(names_column)));
					position_args.push_back(ConstantExpression::FromValue(Value(value)));
					vector<unique_ptr<ParsedExpression>> extract_args;
					extract_args.push_back(make_uniq<ColumnRefExpression>(Identifier(ColumnName(group_count + a))));
					extract_args.push_back(make_uniq<FunctionExpression>("list_position", std::move(position_args)));
					vector<unique_ptr<ParsedExpression>> coalesce_args;
					coalesce_args.push_back(make_uniq<FunctionExpression>("list_extract", std::move(extract_args)));
					coalesce_args.push_back(empty[a]->Copy());
					exprs.push_back(
					    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(coalesce_args)));
				}
			}
			return Numbered(AsRef(std::move(child), "crossing_select"), std::move(exprs));
		}
		throw InvalidInputException("substrait: unsupported extension relation '%s'", kind);
	}

	Built Rel(yyjson_val *node) {
		if (auto *read = yyjson_obj_get(node, "read")) {
			return Read(read);
		}
		if (auto *filter = yyjson_obj_get(node, "filter")) {
			auto child = Rel(Require(filter, "input"));
			auto condition = Expr(Require(filter, "condition"), PositionalScope());
			return WrapSelect(std::move(child),
			                  [&](SelectNode &select) { select.where_clause = std::move(condition); });
		}
		if (auto *project = yyjson_obj_get(node, "project")) {
			return Project(project);
		}
		if (auto *fetch = yyjson_obj_get(node, "fetch")) {
			auto child = Rel(Require(fetch, "input"));
			auto offset = Int64Of(yyjson_obj_get(fetch, "offset"), 0);
			auto *count_node = yyjson_obj_get(fetch, "count");
			auto count = count_node ? Int64Of(count_node, 0) : NumericLimits<int64_t>::Maximum();
			auto limit = make_uniq<LimitModifier>();
			if (count >= 0) {
				limit->limit = ConstantExpression::FromValue(Value::BIGINT(count));
			}
			if (offset > 0) {
				limit->offset = ConstantExpression::FromValue(Value::BIGINT(offset));
			}
			child.node->modifiers.push_back(std::move(limit));
			return child;
		}
		if (auto *sort = yyjson_obj_get(node, "sort")) {
			auto child = Rel(Require(sort, "input"));
			auto orders = Orders(Require(sort, "sorts"), PositionalScope());
			return WrapSelect(std::move(child), [&](SelectNode &select) {
				auto order = make_uniq<OrderModifier>();
				order->orders = std::move(orders);
				select.modifiers.push_back(std::move(order));
			});
		}
		if (auto *aggregate = yyjson_obj_get(node, "aggregate")) {
			return Aggregate(aggregate);
		}
		if (auto *join = yyjson_obj_get(node, "join")) {
			ReadSingleRows(join);
			return JoinLike(Require(join, "left"), Require(join, "right"), StrOf(join, "type"),
			                yyjson_obj_get(join, "expression"), JoinRefType::REGULAR);
		}
		if (auto *cross = yyjson_obj_get(node, "cross")) {
			return JoinLike(Require(cross, "left"), Require(cross, "right"), "", nullptr, JoinRefType::CROSS);
		}
		if (auto *single = yyjson_obj_get(node, "extensionSingle")) {
			return Extension(single, false);
		}
		if (auto *multi = yyjson_obj_get(node, "extensionMulti")) {
			return Extension(multi, true);
		}
		if (auto *leaf = yyjson_obj_get(node, "extensionLeaf")) {
			auto *detail = Require(leaf, "detail");
			if (DetailIs(detail, "Seam")) {
				return SeamRead(detail);
			}
			return CteRef(yyjson_get_uint(Require(detail, "cte")));
		}
		if (auto *set = yyjson_obj_get(node, "set")) {
			auto *inputs = Require(set, "inputs");
			auto input_count = yyjson_arr_size(inputs);
			auto op = StrOf(set, "op");
			SetOperationType type;
			if (op == "SET_OP_UNION_ALL" || op == "SET_OP_UNION_DISTINCT") {
				type = SetOperationType::UNION;
			} else if (op == "SET_OP_MINUS_PRIMARY" || op == "SET_OP_MINUS_PRIMARY_ALL") {
				type = SetOperationType::EXCEPT;
			} else if (op == "SET_OP_INTERSECTION_PRIMARY" || op == "SET_OP_INTERSECTION_PRIMARY_ALL") {
				type = SetOperationType::INTERSECT;
			} else {
				throw InvalidInputException("substrait: unsupported set op '%s'", op);
			}
			// Substrait's n-input MINUS_PRIMARY and INTERSECTION_PRIMARY are not chained EXCEPT and INTERSECT.
			if (type == SetOperationType::UNION ? input_count < 2 : input_count != 2) {
				throw InvalidInputException("substrait: set op '%s' cannot take %llu inputs", op, input_count);
			}
			bool all = op.size() >= 4 && op.compare(op.size() - 4, 4, "_ALL") == 0;
			auto result = make_uniq<SetOperationNode>();
			if (!all) {
				result->modifiers.push_back(make_uniq<DistinctModifier>());
			}
			idx_t width = 0;
			for (idx_t i = 0; i < input_count; i++) {
				auto child = Rel(yyjson_arr_get(inputs, i));
				width = child.width;
				result->children.push_back(std::move(child.node));
			}
			result->setop_type = type;
			result->setop_all = all;
			Built out;
			out.width = width;
			out.node = std::move(result);
			return out;
		}
		throw InvalidInputException("substrait: unsupported relation");
	}

	Connection &conn;
	const string &catalog;
	const SubstraitCatalogCheck &check;
	CrossingFloorResolver resolver;
	bool write_reads_rows = true;
	vector<DecodedSeam> seams;
	std::unordered_map<uint64_t, string> functions;
	SubstraitSingleRows single_rows = SubstraitSingleRows::UNSTATED;
	std::unordered_map<uint64_t, idx_t> cte_widths;
};

} // namespace

shared_ptr<Relation> DecodeSubstraitJson(Connection &conn, const string &catalog, const string &json,
                                         const SubstraitCatalogCheck &check) {
	auto *doc = yyjson_read(json.data(), json.size(), 0);
	if (!doc) {
		throw InvalidInputException("substrait: the plan is not valid JSON");
	}
	try {
		Decoder decoder(conn, catalog, check);
		auto rel = decoder.Decode(yyjson_doc_get_root(doc));
		yyjson_doc_free(doc);
		return rel;
	} catch (...) {
		yyjson_doc_free(doc);
		throw;
	}
}

DecodedStatement DecodeSubstraitSlices(Connection &conn, const string &catalog, const string &json,
                                       const SubstraitCatalogCheck &check, const CrossingFloorResolver &resolver) {
	auto *doc = yyjson_read(json.data(), json.size(), 0);
	if (!doc) {
		throw InvalidInputException("substrait: the plan is not valid JSON");
	}
	try {
		Decoder decoder(conn, catalog, check, resolver);
		auto statement = decoder.DecodeSlices(yyjson_doc_get_root(doc));
		yyjson_doc_free(doc);
		return statement;
	} catch (...) {
		yyjson_doc_free(doc);
		throw;
	}
}

unique_ptr<SelectStatement> DecodeSubstraitView(Connection &conn, const string &catalog, const string &json,
                                                const vector<string> &names, const SubstraitCatalogCheck &check) {
	auto rel = DecodeSubstraitJson(conn, catalog, json, check);
	auto &columns = rel->Columns();
	if (columns.size() != names.size()) {
		throw InvalidInputException("substrait: the view body has %llu columns but %llu names", columns.size(),
		                            names.size());
	}
	auto body = make_uniq<SelectStatement>();
	body->node = rel->GetQueryNode();
	// A view binds in its own catalog first; naming it would pin the view to that catalog's alias.
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    *body->node, [](unique_ptr<ParsedExpression> &) {},
	    [&catalog](TableRef &ref) {
		    if (ref.type == TableReferenceType::BASE_TABLE) {
			    auto &base = ref.Cast<BaseTableRef>();
			    if (base.GetQualifiedName().Catalog() == catalog) {
				    base.GetQualifiedNameMutable() = base.GetQualifiedName().WithCatalog(Identifier());
			    }
		    }
	    });
	auto node = make_uniq<SelectNode>();
	for (idx_t i = 0; i < columns.size(); i++) {
		auto column = make_uniq<ColumnRefExpression>(columns[i].Name());
		column->SetAlias(Identifier(names[i]));
		node->select_list.push_back(std::move(column));
	}
	node->from_table = make_uniq<SubqueryRef>(std::move(body));
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(node);
	return statement;
}

} // namespace duckdb
