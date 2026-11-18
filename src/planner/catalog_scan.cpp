//===----------------------------------------------------------------------===//
// planner-catalog: tables of an attached Iceberg catalog
//
// A statement that names such a table (FROM lake.sales.orders) is bound to the iceberg extension's own scan, which
// the cutter does not know. Before DuckDB's optimizers run, each of these scans becomes the iceberg_cluster scan of
// the same table at the same snapshot, so that everything after it (filter pushdown, statistics, the cuts) is what
// it is for iceberg_cluster(catalog_table := ...). A scan workers cannot run is left as it is, with a note.
//
// The same happens to iceberg_scan('<location>'), which becomes iceberg_cluster('<location>').
//===----------------------------------------------------------------------===//
#include "skein/planner/cutter.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "skein/iceberg/iceberg_cluster.hpp"
#include "skein/split/file_scan.hpp"
#include "skein/split/split_source.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

bool CatalogTablesEnabled(ClientContext &context) {
	Value value;
	return !context.TryGetCurrentSetting("skein_distribute_catalog_tables", value) || value.IsNull() ||
	       BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

bool FileScansEnabled(ClientContext &context) {
	Value value;
	return !context.TryGetCurrentSetting("skein_distribute_files", value) || value.IsNull() ||
	       BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

namespace {

//! iceberg_scan('<location>'): the iceberg extension's scan of a table given by where it is
bool IsIcebergLocationScan(const LogicalGet &get) {
	return get.function.GetName().GetIdentifierName() == "iceberg_scan" && !get.GetTable() && get.bind_data &&
	       get.parameters.size() == 1 && !get.parameters[0].IsNull() &&
	       get.parameters[0].type().id() == LogicalTypeId::VARCHAR;
}

string LocationScanName(const LogicalGet &get) {
	return "iceberg_scan('" + get.parameters[0].ToString() + "')";
}

optional_ptr<IcebergTableSchemaVersion> CatalogTableOf(optional_ptr<TableCatalogEntry> entry) {
	return entry ? dynamic_cast<IcebergTableSchemaVersion *>(entry.get()) : nullptr;
}

//! catalog.schema.table, quoted so that QualifiedName::Parse reads it back
string QualifiedNameOf(TableCatalogEntry &entry) {
	return QualifiedName(entry.ParentCatalog().GetName(), entry.ParentSchema().name, entry.name).ToString();
}

struct CatalogScanRewriter {
	CatalogScanRewriter(ClientContext &context, vector<CutNote> &notes)
	    : context(context), notes(notes), catalog_tables(CatalogTablesEnabled(context)),
	      files(FileScansEnabled(context)) {
	}

	ClientContext &context;
	vector<CutNote> &notes;
	//! skein_distribute_catalog_tables, skein_distribute_files
	const bool catalog_tables;
	const bool files;
	//! The tables the statement updates, deletes from or merges into
	duckdb::set<const IcebergTable *> written;

	static void AddWritten(LogicalOperator &op, duckdb::set<const IcebergTable *> &written) {
		optional_ptr<IcebergTableSchemaVersion> target;
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_UPDATE:
			target = CatalogTableOf(&op.Cast<LogicalUpdate>().table);
			break;
		case LogicalOperatorType::LOGICAL_DELETE:
			target = CatalogTableOf(&op.Cast<LogicalDelete>().table);
			break;
		case LogicalOperatorType::LOGICAL_MERGE_INTO:
			target = CatalogTableOf(&op.Cast<LogicalMergeInto>().table);
			break;
		default:
			break;
		}
		if (target) {
			written.insert(&target->table_info);
		}
	}

	void FindWritten(LogicalOperator &op) {
		AddWritten(op, written);
		for (auto &child : op.children) {
			FindWritten(*child);
		}
	}

	void Note(bool rewritten, const string &name, const string &why = string(), const char *kind = "catalog-scan") {
		CutNote note;
		note.kind = rewritten ? kind : string("no-") + kind;
		note.detail = why.empty() ? name : name + ": " + why;
		notes.push_back(std::move(note));
	}

	//! What keeps `get`, a scan of `entry`, on this node; empty when workers can run it
	string Blocker(LogicalGet &get, IcebergTableSchemaVersion &entry) {
		if (written.count(&entry.table_info)) {
			return "the statement changes the table";
		}
		if (get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY) {
			return "WITH ORDINALITY";
		}
		for (auto &column : get.GetColumnIds()) {
			if (column.IsVirtualColumn()) {
				return "the statement reads a virtual column (filename, file_row_number, ...)";
			}
		}
		return CatalogTableBlockerReason(IcebergCatalogTableBlocker(context, entry));
	}

	void Rewrite(LogicalGet &get, IcebergTableSchemaVersion &entry) {
		auto name = QualifiedNameOf(entry);
		auto why = Blocker(get, entry);
		if (!why.empty()) {
			Note(false, name, why);
			return;
		}
		shared_ptr<IcebergClusterTable> table;
		try {
			IcebergOptions options;
			options.snapshot_lookup.emplace(IcebergSnapshotLookup::FromAtClause(get.at_clause.get()));
			table = ResolveIcebergCatalogEntry(context, entry, name, std::move(options), entry.schema_id);
		} catch (std::exception &ex) {
			// The scan as it is reports what is wrong with its snapshot.
			Note(false, name, ErrorData(ex).RawMessage());
			return;
		}
		if (!ReplaceByIcebergCluster(get, std::move(table), name)) {
			Note(false, name, "the columns of the snapshot are not those of the table");
			return;
		}
		Note(true, name);
	}

	//! iceberg_scan('<location>', ...) becomes iceberg_cluster('<location>', ...)
	void RewriteLocation(LogicalGet &get) {
		static constexpr const char *KIND = "file-scan";
		auto name = LocationScanName(get);
		if (get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY) {
			Note(false, name, "WITH ORDINALITY", KIND);
			return;
		}
		for (auto &column : get.GetColumnIds()) {
			if (column.IsVirtualColumn()) {
				Note(false, name, "the statement reads a virtual column (filename, file_row_number, ...)", KIND);
				return;
			}
		}
		named_argument_map_t named_parameters;
		for (auto &parameter : get.named_parameters) {
			if (parameter.second.IsNull()) {
				continue;
			}
			LogicalType type;
			if (!IcebergLocationOption(parameter.first.GetIdentifierName(), type)) {
				Note(false, name, "workers do not read with the option " + parameter.first.GetIdentifierName(), KIND);
				return;
			}
			string error;
			auto value = parameter.second.DefaultTryCastAs(type, &error);
			if (!value) {
				Note(false, name, error, KIND);
				return;
			}
			named_parameters[parameter.first] = std::move(*value);
		}
		shared_ptr<IcebergClusterTable> table;
		try {
			table = ResolveIcebergLocation(context, get.parameters[0].ToString(), named_parameters);
		} catch (std::exception &ex) {
			// The scan as it is reports what is wrong with its table.
			Note(false, name, ErrorData(ex).RawMessage(), KIND);
			return;
		}
		if (!ReplaceByIcebergClusterAt(get, std::move(table), std::move(named_parameters))) {
			Note(false, name, "the columns of the snapshot are not those of the scan", KIND);
			return;
		}
		Note(true, name, string(), KIND);
	}

	void Visit(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			auto entry = CatalogTableOf(get.GetTable());
			if (entry) {
				if (catalog_tables) {
					Rewrite(get, *entry);
				}
			} else if (files && IsIcebergLocationScan(get)) {
				RewriteLocation(get);
			}
		}
		for (auto &child : op.children) {
			Visit(*child);
		}
	}
};

} // namespace

namespace {

void FindWrittenTables(LogicalOperator &op, duckdb::set<const IcebergTable *> &written) {
	CatalogScanRewriter::AddWritten(op, written);
	for (auto &child : op.children) {
		FindWrittenTables(*child, written);
	}
}

void FindLocalLakeScans(LogicalOperator &op, const duckdb::set<const IcebergTable *> &written, bool by_location,
                        vector<string> &found) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto entry = CatalogTableOf(get.GetTable());
		if (entry) {
			// The scan that finds the rows a statement changes is part of the change.
			if (!written.count(&entry->table_info)) {
				found.push_back(QualifiedNameOf(*entry));
			}
		} else if (auto table = IcebergClusterTableOf(get)) {
			found.push_back(table->input);
		} else if (by_location && get.function.GetName().GetIdentifierName() == "iceberg_scan") {
			found.push_back(get.parameters.empty() ? "iceberg_scan" : LocationScanName(get));
		} else if (by_location && IsLocalFileScan(get)) {
			found.push_back(FileScanName(get));
		}
	}
	for (auto &child : op.children) {
		FindLocalLakeScans(*child, written, by_location, found);
	}
}

} // namespace

vector<string> FindLocalLakeScans(LogicalOperator &plan, bool by_location) {
	duckdb::set<const IcebergTable *> written;
	FindWrittenTables(plan, written);
	vector<string> found;
	FindLocalLakeScans(plan, written, by_location, found);
	// a table the statement reads twice is named once
	vector<string> names;
	for (auto &name : found) {
		if (std::find(names.begin(), names.end(), name) == names.end()) {
			names.push_back(name);
		}
	}
	return names;
}

void RewriteCatalogScans(ClientContext &context, LogicalOperator &plan, vector<CutNote> &notes) {
	CatalogScanRewriter rewriter(context, notes);
	if (!rewriter.catalog_tables && !rewriter.files) {
		return;
	}
	rewriter.FindWritten(plan);
	rewriter.Visit(plan);
}

} // namespace skein
