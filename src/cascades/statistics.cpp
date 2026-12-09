// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/statistics.hpp"

#include "skein/cascades/json.hpp"

namespace skein {
namespace cascades {

namespace {

struct TransformationName {
	StatsTransformation transformation;
	const char *name;
};

// (in the order that they are printed)
const TransformationName TRANSFORMATION_NAMES[] = {
    {STATS_ROW_SUBSET, "row-subset"},
    {STATS_ESTIMATED_ROW_COUNT_CLAMP, "estimated-row-clamp"},
    {STATS_NDV_BOUND_EXPRESSION, "ndv-bound-expression"},
    {STATS_PARTIAL_STATISTICS_COVERAGE, "partial-statistics-coverage"},
    {STATS_UNMODELED, "unmodeled"},
};

const char *OriginName(StatsOrigin origin) {
	switch (origin) {
	case StatsOrigin::UNKNOWN:
		return "unknown";
	case StatsOrigin::MEASURED_STATISTICS:
		return "measured-statistics";
	case StatsOrigin::SYNTHETIC_FALLBACK:
		return "synthetic-fallback";
	case StatsOrigin::SYNTHETIC_OVERRIDE:
		return "synthetic-override";
	}
	return "unknown";
}

} // namespace

string StatsProvenance::ToString() const {
	string result = OriginName(origin);
	if (!transformations) {
		return result;
	}
	result += '[';
	bool first = true;
	for (auto &entry : TRANSFORMATION_NAMES) {
		if (!(transformations & entry.transformation)) {
			continue;
		}
		if (!first) {
			result += ',';
		}
		result += entry.name;
		first = false;
	}
	result += ']';
	return result;
}

StatsProvenance StatsProvenance::Parse(const string &text) {
	StatsProvenance result;
	auto bracket = text.find('[');
	auto origin_name = text.substr(0, bracket);
	bool known = false;
	for (auto origin : {StatsOrigin::UNKNOWN, StatsOrigin::MEASURED_STATISTICS, StatsOrigin::SYNTHETIC_FALLBACK,
	                    StatsOrigin::SYNTHETIC_OVERRIDE}) {
		if (origin_name == OriginName(origin)) {
			result.origin = origin;
			known = true;
		}
	}
	if (bracket != string::npos && known) {
		known = !text.empty() && text.back() == ']';
		size_t start = bracket + 1;
		while (known && start < text.size() - 1) {
			auto end = text.find(',', start);
			if (end == string::npos) {
				end = text.size() - 1;
			}
			auto name = text.substr(start, end - start);
			known = false;
			for (auto &entry : TRANSFORMATION_NAMES) {
				if (name == entry.name) {
					result.Add(entry.transformation);
					known = true;
				}
			}
			start = end + 1;
		}
	}
	if (!known) {
		throw Error(ErrorKind::BAD_ARGUMENTS, "'" + text + "' is no provenance of a column statistic");
	}
	return result;
}

void ColumnStatistics::KeepOnlyEnclosingValueRange() {
	if (has_min && has_max && range_provenance.origin == StatsOrigin::MEASURED_STATISTICS &&
	    range_provenance.HasOnly(STATS_ROW_SUBSET)) {
		return;
	}
	has_min = false;
	min.clear();
	has_max = false;
	max.clear();
}

void EquivalenceClasses::Add(const string &a, const string &b) {
	auto class_a = class_of_member.find(a);
	auto class_b = class_of_member.find(b);
	bool has_a = class_a != class_of_member.end();
	bool has_b = class_b != class_of_member.end();
	if (!has_a && has_b) {
		classes[class_b->second].insert(a);
		class_of_member[a] = class_b->second;
	} else if (has_a && !has_b) {
		classes[class_a->second].insert(b);
		class_of_member[b] = class_a->second;
	} else if (!has_a && !has_b) {
		classes.push_back(NameSet {a, b});
		class_of_member[a] = classes.size() - 1;
		class_of_member[b] = classes.size() - 1;
	} else if (class_a->second != class_b->second) {
		size_t from = class_a->second;
		size_t to = class_b->second;
		for (auto &member : classes[from]) {
			class_of_member[member] = to;
		}
		classes[to].insert(classes[from].begin(), classes[from].end());
		classes[from].clear();
	}
}

void EquivalenceClasses::Merge(const EquivalenceClasses &other) {
	for (auto &other_class : other.classes) {
		if (other_class.size() < 2) {
			continue;
		}
		auto &first = *other_class.begin();
		for (auto member = std::next(other_class.begin()); member != other_class.end(); ++member) {
			Add(first, *member);
		}
	}
}

const NameSet *EquivalenceClasses::GetClass(const string &name) const {
	auto found = class_of_member.find(name);
	return found == class_of_member.end() ? nullptr : &classes[found->second];
}

vector<NameSet> EquivalenceClasses::Classes() const {
	// (the first member of a class in the order of the names is its smallest name)
	vector<NameSet> result;
	std::set<size_t> seen;
	for (auto &member : class_of_member) {
		if (seen.insert(member.second).second) {
			result.push_back(classes[member.second]);
		}
	}
	return result;
}

string ExpressionStatistics::Dump() const {
	string out = "estimated_rows: " + FormatFloat(estimated_row_count) + " min_rows: " + FormatFloat(min_row_count) +
	             " max_rows: " + FormatFloat(max_row_count) +
	             " estimated_bytes_per_row: " + FormatFloat(estimated_bytes_per_row);
	if (physical_read_bytes > 0) {
		out += " physical_read_bytes: " + FormatFloat(physical_read_bytes);
	}
	out += "\n";
	for (auto &column : column_statistics) {
		out += "`" + column.first + "` NDV : " + std::to_string(column.second.num_distinct_values) +
		       " avg_bytes: " + FormatFloat(column.second.avg_bytes) + "\n";
	}
	for (auto &members : equivalences.Classes()) {
		out += "equal columns:";
		for (auto &member : members) {
			out += " `" + member + "`";
		}
		out += "\n";
	}
	return out;
}

uint64_t ToUInt64Saturating(double estimate) {
	if (!(estimate > 0)) {
		return 0;
	}
	if (estimate >= static_cast<double>(std::numeric_limits<uint64_t>::max())) {
		return std::numeric_limits<uint64_t>::max();
	}
	return static_cast<uint64_t>(estimate);
}

ExpressionStatistics StatisticsFromJson(const JsonValue &json) {
	ExpressionStatistics statistics;
	statistics.estimated_row_count = json.At("rows").AsDouble();
	statistics.min_row_count = json.At("min_rows").AsDouble();
	statistics.max_row_count = json.At("max_rows").AsDouble();
	statistics.estimated_distinct_bound = json.At("distinct_bound").AsDouble();
	statistics.estimated_bytes_per_row = json.At("bytes_per_row").AsDouble();
	statistics.physical_read_bytes = json.At("physical_read_bytes").AsDouble();
	for (auto &member : json.At("columns").Members()) {
		auto &column_json = member.second;
		ColumnStatistics column;
		column.num_distinct_values = column_json.At("ndv").AsUInt64();
		column.avg_bytes = column_json.At("avg_bytes").AsDouble();
		column.ndv_provenance = StatsProvenance::Parse(column_json.At("ndv_provenance").AsString());
		column.range_provenance = StatsProvenance::Parse(column_json.At("range_provenance").AsString());
		auto &min = column_json.At("min");
		if (!min.IsNull()) {
			column.has_min = true;
			column.min = min.AsString();
		}
		auto &max = column_json.At("max");
		if (!max.IsNull()) {
			column.has_max = true;
			column.max = max.AsString();
		}
		auto &null_fraction = column_json.At("null_fraction");
		if (!null_fraction.IsNull()) {
			column.null_fraction = null_fraction.AsDouble();
		}
		statistics.column_statistics[member.first] = std::move(column);
	}
	for (auto &class_json : json.At("equivalences").AsArray()) {
		auto &names = class_json.AsArray();
		for (size_t i = 1; i < names.size(); i++) {
			statistics.equivalences.Add(names[0].AsString(), names[i].AsString());
		}
	}
	return statistics;
}

void WriteStatistics(JsonWriter &json, const ExpressionStatistics &statistics) {
	json.BeginObject();
	json.Key("rows");
	json.Number(statistics.estimated_row_count);
	json.Key("min_rows");
	json.Number(statistics.min_row_count);
	json.Key("max_rows");
	json.Number(statistics.max_row_count);
	json.Key("distinct_bound");
	json.Number(statistics.estimated_distinct_bound);
	json.Key("bytes_per_row");
	json.Number(statistics.estimated_bytes_per_row);
	json.Key("physical_read_bytes");
	json.Number(statistics.physical_read_bytes);
	json.Key("columns");
	json.BeginObject();
	for (auto &column : statistics.column_statistics) {
		json.Key(column.first);
		json.BeginObject();
		json.Key("ndv");
		json.Integer(column.second.num_distinct_values);
		json.Key("avg_bytes");
		json.Number(column.second.avg_bytes);
		json.Key("ndv_provenance");
		json.String(column.second.ndv_provenance.ToString());
		json.Key("range_provenance");
		json.String(column.second.range_provenance.ToString());
		json.Key("min");
		if (column.second.has_min) {
			json.String(column.second.min);
		} else {
			json.Null();
		}
		json.Key("max");
		if (column.second.has_max) {
			json.String(column.second.max);
		} else {
			json.Null();
		}
		json.Key("null_fraction");
		if (column.second.null_fraction.HasValue()) {
			json.Number(*column.second.null_fraction);
		} else {
			json.Null();
		}
		json.EndObject();
	}
	json.EndObject();
	json.Key("equivalences");
	json.BeginArray();
	for (auto &members : statistics.equivalences.Classes()) {
		json.BeginArray();
		for (auto &member : members) {
			json.String(member);
		}
		json.EndArray();
	}
	json.EndArray();
	json.EndObject();
}

} // namespace cascades
} // namespace skein
