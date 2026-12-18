#include "crossing_far.hpp"

#include "internal/control_frames.hpp"
#include "internal/execute.hpp"
#include "internal/seam_inbox.hpp"
#include "internal/stream_sink.hpp"
#include "internal/far_plan.hpp"
#include "internal/row_policy.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/query_parameters.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <algorithm>

namespace duckdb {

namespace {

//! Holds one of the connection's settings at a value until it goes, then puts back what was there.
class HeldSetting {
public:
	HeldSetting(ClientContext &context, idx_t index_p, Value value)
	    : settings(ClientConfig::GetConfig(context).user_settings), index(index_p), was_set(settings.IsSet(index)) {
		if (was_set) {
			settings.TryGetSetting(DBConfig::GetConfig(context).user_settings, index, was);
		}
		settings.SetUserSetting(index, std::move(value));
	}
	~HeldSetting() {
		if (was_set) {
			settings.SetUserSetting(index, was);
		} else {
			settings.ClearSetting(index);
		}
	}
	HeldSetting(const HeldSetting &) = delete;
	HeldSetting &operator=(const HeldSetting &) = delete;

private:
	LocalUserSettings &settings;
	idx_t index;
	bool was_set;
	Value was;
};

} // namespace

CrossingFar::CrossingFar(Connection &connection_p, string catalog_p, CrossingFarOptions options_p)
    : connection(connection_p), catalog(std::move(catalog_p)), options(std::move(options_p)) {
	RegisterCrossingFarFunctions(*connection.context->db);
}

void CrossingFar::Cancel(const string &reason) {
	ErrorData error(ExceptionType::INTERRUPT, reason);
	shared_ptr<CrossingFailure> failure;
	vector<shared_ptr<CrossingSeamInbox>> seams;
	{
		lock_guard<mutex> guard(lock);
		cancelled = error;
		failure = running;
		seams = inboxes;
	}
	if (failure) {
		failure->Cancel(error);
	}
	for (auto &inbox : seams) {
		inbox->Cancel(error);
	}
	connection.Interrupt();
}

static string FarTableName(const string &far_catalog, const string &catalog, const string &schema,
                           const string &table) {
	auto name = schema.empty() ? table : schema + "." + table;
	return catalog.empty() || catalog == far_catalog ? name : catalog + "." + name;
}

static void CollectTables(LogicalOperator &op, const string &far_catalog, vector<string> &tables) {
	optional_ptr<TableCatalogEntry> table;
	string name;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		table = op.Cast<LogicalGet>().GetTable();
		break;
	case LogicalOperatorType::LOGICAL_INSERT:
		table = &op.Cast<LogicalInsert>().table;
		break;
	case LogicalOperatorType::LOGICAL_UPDATE:
		table = &op.Cast<LogicalUpdate>().table;
		break;
	case LogicalOperatorType::LOGICAL_DELETE:
		table = &op.Cast<LogicalDelete>().table;
		break;
	case LogicalOperatorType::LOGICAL_CREATE_TABLE: {
		auto &created = op.Cast<LogicalCreateTable>().info->Base().GetQualifiedName();
		name = FarTableName(far_catalog, created.Catalog().GetIdentifierName(), created.Schema().GetIdentifierName(),
		                    created.Name().GetIdentifierName());
		break;
	}
	default:
		break;
	}
	if (table) {
		name = FarTableName(far_catalog, table->ParentCatalog().GetName().GetIdentifierName(),
		                    table->ParentSchema().name.GetIdentifierName(), table->name.GetIdentifierName());
	}
	if (!name.empty() && std::find(tables.begin(), tables.end(), name) == tables.end()) {
		tables.push_back(std::move(name));
	}
	for (auto &child : op.children) {
		CollectTables(*child, far_catalog, tables);
	}
}

bool CrossingFar::RunStatement(CrossingLink &link, CrossingStream &control, const string &body, bool &committed) {
	auto &context = *connection.context;
	auto frame = CrossingPlanFrame::Decode(body);
	auto failure = make_shared_ptr<CrossingFailure>();
	auto &seams = CrossingFarSeams::Of(context).inboxes;
	seams.clear();

	CrossingFarStatement report;
	report.started = std::chrono::steady_clock::now();
	auto rows = make_shared_ptr<atomic<idx_t>>(0);

	auto end_transaction = [&](const ErrorData &error) {
		if (options.statements) {
			report.ended = std::chrono::steady_clock::now();
			report.rows = rows->load();
			report.error = error;
			options.statements(report);
		}
		if (!frame.ends_transaction) {
			SendControl(control, error.HasError() ? ControlError(error) : string(CROSSING_CONTROL_DONE));
			return false;
		}
		auto end = connection.Query(error.HasError() ? "ROLLBACK" : "COMMIT");
		committed = !error.HasError() && !end->HasError();
		control.Close(nullptr);
		return true;
	};

	unique_ptr<Planner> planner;
	vector<shared_ptr<Binder>> slice_binders;
	unique_ptr<QueryResult> result;
	unique_ptr<HeldSetting> single_rows;
	try {
		{
			lock_guard<mutex> guard(lock);
			if (cancelled.HasError()) {
				cancelled.Throw();
			}
			running = failure;
		}
		auto decoded = DecodeSubstraitSlices(connection, catalog, frame.plan, options.catalogs, options.floors);
		if (decoded.single_rows != SubstraitSingleRows::UNSTATED) {
			single_rows =
			    make_uniq<HeldSetting>(context, ScalarSubqueryErrorOnMultipleRowsSetting::SettingIndex,
			                           Value::BOOLEAN(decoded.single_rows == SubstraitSingleRows::ERROR_ON_MANY));
		}
		for (auto &seam : decoded.seams) {
			auto inbox = make_shared_ptr<CrossingSeamInbox>(context, seam.types, seam.ordered, frame.streams);
			inbox->estimate = seam.estimate;
			seams[seam.id] = inbox;
			lock_guard<mutex> guard(lock);
			inboxes.push_back(std::move(inbox));
		}
		planner = make_uniq<Planner>(context);
		bool statement_writes = false;
		for (auto &slice : decoded.slices) {
			if (!slice.write_catalog.empty()) {
				statement_writes = true;
				report.verb =
				    slice.statement->type == StatementType::CREATE_STATEMENT ? CrossingVerb::CREATE : slice.verb;
			}
		}
		vector<CrossingFarSlice> slices;
		for (auto &slice : decoded.slices) {
			if (!slice.write_catalog.empty()) {
				auto &attached = Catalog::GetCatalog(context, Identifier(slice.write_catalog)).GetAttached();
				MetaTransaction::Get(context).ModifyDatabase(attached, DatabaseModificationType::UPDATE_DATA);
				auto &shape = slice.statement->type == StatementType::CREATE_STATEMENT ? options.ddl : options.writes;
				if (shape) {
					shape(*slice.statement);
				}
			}
			CrossingFarSlice far_slice;
			far_slice.id = slice.id;
			far_slice.ordered = slice.ordered;
			far_slice.writes = !slice.write_catalog.empty();
			if (far_slice.writes) {
				far_slice.count =
				    slice.returning_types.empty() ? CrossingFarRowCount::WRITTEN : CrossingFarRowCount::ROWS;
			} else if (!statement_writes) {
				far_slice.count = CrossingFarRowCount::ROWS;
			}
			auto binder = Binder::CreateBinder(context, planner->binder.get());
			auto bound = binder->Bind(*slice.statement);
			CollectTables(*bound.plan, catalog, report.tables);
			ApplyRowPolicies(*binder, bound.plan, catalog, options.floors, slice.verb, slice.reads_rows);
			if (!slice.returning_types.empty() && bound.types != slice.returning_types) {
				throw CatalogException("crossing: the write's table changed on the source: it returns other columns "
				                       "than the description taken at attach says; refresh the attach");
			}
			far_slice.plan = std::move(bound.plan);
			slice_binders.push_back(std::move(binder));
			slices.push_back(std::move(far_slice));
		}
		auto root = MakeFarRoot(*planner->binder, link, frame.streams, std::move(slices), failure, rows);
		result = SubmitCrossingPlan(context, std::move(root));
		result->ThrowIfError();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		result.reset();
		failure->CloseHeld(error);
		for (auto slice : frame.slices) {
			for (idx_t k = 0; k < frame.streams; k++) {
				link.Open(CrossingSliceStreamId(slice, false, k), nullptr)->Close(&error);
				link.Open(CrossingSliceStreamId(slice, true, k), nullptr)->Close(&error);
			}
		}
		return end_transaction(error);
	}

	vector<unique_ptr<CrossingInboxReceiver>> seam_receivers;
	vector<unique_ptr<CrossingStream>> seam_streams;
	for (auto &entry : seams) {
		for (idx_t k = 0; k < frame.streams; k++) {
			seam_receivers.push_back(make_uniq<CrossingInboxReceiver>(entry.second));
			seam_streams.push_back(link.Open(CrossingSliceStreamId(entry.first, true, k), seam_receivers.back().get()));
		}
	}
	ErrorData run_error;
	try {
		result->Complete();
		result->ThrowIfError();
	} catch (std::exception &ex) {
		run_error = ErrorData(ex);
	}
	result.reset();
	single_rows.reset();
	{
		lock_guard<mutex> guard(lock);
		if (cancelled.HasError()) {
			run_error = cancelled;
		}
		running = nullptr;
		inboxes.clear();
	}
	failure->CloseHeld(run_error);
	for (auto &stream : seam_streams) {
		stream->Close(run_error.HasError() ? &run_error : nullptr);
	}
	seams.clear();
	planner.reset();
	return end_transaction(run_error);
}

static CrossingVerb DdlVerb(const SQLStatement &statement) {
	switch (statement.type) {
	case StatementType::ALTER_STATEMENT:
		return CrossingVerb::ALTER;
	case StatementType::DROP_STATEMENT:
		return CrossingVerb::DROP;
	default:
		return CrossingVerb::CREATE;
	}
}

static string DdlTarget(const string &far_catalog, const SQLStatement &statement) {
	const QualifiedName *name = nullptr;
	switch (statement.type) {
	case StatementType::CREATE_STATEMENT:
		name = &statement.Cast<CreateStatement>().info->GetQualifiedName();
		break;
	case StatementType::ALTER_STATEMENT:
		name = &statement.Cast<AlterStatement>().info->GetQualifiedName();
		break;
	case StatementType::DROP_STATEMENT:
		name = &statement.Cast<DropStatement>().info->GetQualifiedName();
		break;
	default:
		return string();
	}
	return FarTableName(far_catalog, name->Catalog().GetIdentifierName(), name->Schema().GetIdentifierName(),
	                    name->Name().GetIdentifierName());
}

void CrossingFar::RunDdl(CrossingStream &control, const string &frame) {
	CrossingFarStatement report;
	report.verb = CrossingVerb::CREATE;
	report.started = std::chrono::steady_clock::now();
	auto finish = [&](const ErrorData &error) {
		if (!options.statements) {
			return;
		}
		report.ended = std::chrono::steady_clock::now();
		report.error = error;
		options.statements(report);
	};
	try {
		auto &context = *connection.context;
		const string view_prefix(CROSSING_CONTROL_VIEW);
		unique_ptr<SQLStatement> statement;
		if (frame.compare(0, view_prefix.size(), view_prefix) == 0) {
			auto lines = StringUtil::Split(frame.substr(view_prefix.size()), '\n');
			auto json_at = frame.find('\n', view_prefix.size());
			for (idx_t l = 0; l < 3; l++) {
				json_at = frame.find('\n', json_at + 1);
			}
			auto create = make_uniq<CreateViewInfo>(
			    QualifiedName(Identifier(catalog), Identifier(lines[0]), Identifier(lines[1])));
			create->on_conflict = static_cast<OnCreateConflict>(std::stoul(lines[2]));
			create->query = DecodeSubstraitView(connection, catalog, frame.substr(json_at + 1),
			                                    StringUtil::Split(lines[3], ','), options.catalogs);
			auto created = make_uniq<CreateStatement>();
			created->info = std::move(create);
			statement = std::move(created);
		} else {
			Parser parser(context);
			parser.ParseQuery(frame);
			statement = std::move(parser.statements[0]);
			switch (statement->type) {
			case StatementType::CREATE_STATEMENT:
				statement->Cast<CreateStatement>().info->SetCatalog(Identifier(catalog));
				break;
			case StatementType::ALTER_STATEMENT: {
				auto &info = *statement->Cast<AlterStatement>().info;
				auto name = info.GetQualifiedName();
				info.SetQualifiedName(Identifier(catalog), name.Schema(), name.Name());
				break;
			}
			case StatementType::DROP_STATEMENT:
				statement->Cast<DropStatement>().info->SetCatalog(Identifier(catalog));
				break;
			default:
				throw InvalidInputException("crossing: far was sent a DDL frame that is not DDL");
			}
		}
		report.verb = DdlVerb(*statement);
		auto target = DdlTarget(catalog, *statement);
		if (!target.empty()) {
			report.tables.push_back(std::move(target));
		}
		if (options.ddl) {
			options.ddl(*statement);
		}
		context.Query(std::move(statement), QueryParameters())->ThrowIfError();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		finish(error);
		SendControl(control, ControlError(error));
		return;
	}
	finish(ErrorData());
	SendControl(control, CROSSING_CONTROL_DONE);
}

void CrossingFar::AnswerTables(CrossingStream &control, const string &schema) {
	try {
		auto prepared = connection.Prepare(
		    "SELECT table_name FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? UNION ALL "
		    "SELECT view_name FROM duckdb_views() WHERE database_name = ? AND schema_name = ? AND NOT internal "
		    "ORDER BY 1");
		vector<Value> args {Value(catalog), Value(schema), Value(catalog), Value(schema)};
		auto result = prepared->Execute(args);
		result->ThrowIfError();
		string reply;
		while (auto chunk = result->Fetch()) {
			for (idx_t r = 0; r < chunk->size(); r++) {
				reply += (reply.empty() ? "" : "\n") + chunk->GetValue(0, r).ToString();
			}
		}
		SendControl(control, reply);
	} catch (IOException &) {
		throw;
	} catch (std::exception &ex) {
		SendControl(control, ControlError(ErrorData(ex)));
	}
}

void CrossingFar::AnswerDescribe(CrossingStream &control, const string &question) {
	try {
		auto parts = StringUtil::Split(question, '\n');
		auto prepared = connection.Prepare(
		    "SELECT count(*) FROM duckdb_views() WHERE database_name = ? AND schema_name = ? AND view_name = ?");
		vector<Value> args {Value(catalog), Value(parts[0]), Value(parts[1])};
		auto counted = prepared->Execute(args);
		counted->ThrowIfError();
		bool view = counted->Fetch()->GetValue(0, 0).GetValue<int64_t>() > 0;
		auto result =
		    connection.Query("SELECT * FROM " + SQLIdentifier::ToString(catalog) + "." +
		                     SQLIdentifier::ToString(parts[0]) + "." + SQLIdentifier::ToString(parts[1]) + " LIMIT 0");
		result->ThrowIfError();
		string reply = view ? "view" : "table";
		reply += "\n" + to_string(result->ColumnCount());
		for (idx_t c = 0; c < result->ColumnCount(); c++) {
			reply += "\n" + result->GetNames()[c].GetIdentifierName() + "\n" + result->GetTypes()[c].ToString();
		}
		auto constraints = connection.Prepare(
		    "SELECT constraint_type, constraint_column_names FROM duckdb_constraints() WHERE database_name = ? AND "
		    "schema_name = ? AND table_name = ? AND constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'NOT NULL')");
		auto declared = constraints->Execute(args);
		declared->ThrowIfError();
		while (auto chunk = declared->Fetch()) {
			for (idx_t r = 0; r < chunk->size(); r++) {
				auto columns = ListValue::GetChildren(chunk->GetValue(1, r));
				reply += "\n" + chunk->GetValue(0, r).ToString() + "\n" + to_string(columns.size());
				for (auto &column : columns) {
					reply += "\n" + column.ToString();
				}
			}
		}
		SendControl(control, reply);
	} catch (IOException &) {
		throw;
	} catch (std::exception &ex) {
		SendControl(control, ControlError(ErrorData(ex)));
	}
}

CrossingFarEnd CrossingFar::Serve(CrossingLink &link) {
	CrossingControlQueue incoming;
	auto control = link.Open(0, &incoming);
	auto begin = connection.Query("BEGIN");
	if (begin->HasError()) {
		ErrorData why;
		{
			lock_guard<mutex> guard(lock);
			why = cancelled;
		}
		if (!why.HasError()) {
			begin->ThrowError();
		}
		control->Close(&why);
		return CrossingFarEnd::ROLLED_BACK;
	}
	const string plan_prefix(CROSSING_CONTROL_PLAN);
	const string ddl_prefix(CROSSING_CONTROL_DDL);
	const string tables_prefix(CROSSING_CONTROL_TABLES);
	const string describe_prefix(CROSSING_CONTROL_DESCRIBE);
	string header;
	auto cancelling = [this]() {
		lock_guard<mutex> guard(lock);
		return cancelled.HasError();
	};
	while (incoming.Next(header, cancelling)) {
		try {
			if (header.compare(0, plan_prefix.size(), plan_prefix) == 0) {
				bool committed = false;
				if (RunStatement(link, *control, header.substr(plan_prefix.size()), committed)) {
					return committed ? CrossingFarEnd::COMMITTED : CrossingFarEnd::ROLLED_BACK;
				}
				continue;
			}
			if (header.compare(0, ddl_prefix.size(), ddl_prefix) == 0) {
				RunDdl(*control, header.substr(ddl_prefix.size()));
				continue;
			}
			if (header.compare(0, tables_prefix.size(), tables_prefix) == 0) {
				AnswerTables(*control, header.substr(tables_prefix.size()));
				continue;
			}
			if (header.compare(0, describe_prefix.size(), describe_prefix) == 0) {
				AnswerDescribe(*control, header.substr(describe_prefix.size()));
				continue;
			}
		} catch (IOException &) {
			break;
		}
		const bool commit = header == CROSSING_CONTROL_COMMIT;
		auto end = connection.Query(commit ? "COMMIT" : "ROLLBACK");
		if (end->HasError()) {
			SendControl(*control, ControlError(end->GetErrorObject()));
		} else {
			SendControl(*control, CROSSING_CONTROL_DONE);
		}
		control->Close(nullptr);
		return commit && !end->HasError() ? CrossingFarEnd::COMMITTED : CrossingFarEnd::ROLLED_BACK;
	}
	auto rollback = connection.Query("ROLLBACK");
	ErrorData why;
	{
		lock_guard<mutex> guard(lock);
		why = cancelled;
	}
	control->Close(why.HasError() ? &why : nullptr);
	return CrossingFarEnd::ROLLED_BACK;
}

} // namespace duckdb
