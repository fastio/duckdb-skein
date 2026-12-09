// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/json.hpp"

#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstdlib>

namespace skein {
namespace cascades {

namespace {

Error JsonError(const string &message) {
	return Error(ErrorKind::BAD_ARGUMENTS, "JSON: " + message);
}

void AppendUtf8(string &out, uint32_t code) {
	if (code < 0x80) {
		out.push_back(static_cast<char>(code));
	} else if (code < 0x800) {
		out.push_back(static_cast<char>(0xC0 | (code >> 6)));
		out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
	} else if (code < 0x10000) {
		out.push_back(static_cast<char>(0xE0 | (code >> 12)));
		out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
		out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
	} else {
		out.push_back(static_cast<char>(0xF0 | (code >> 18)));
		out.push_back(static_cast<char>(0x80 | ((code >> 12) & 0x3F)));
		out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
		out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
	}
}

} // namespace

class JsonParser {
public:
	explicit JsonParser(const string &text_p) : text(text_p), position(0) {
	}

	JsonValue ParseDocument() {
		JsonValue result = ParseValue(0);
		SkipSpace();
		if (position != text.size()) {
			throw Fail("text after the value");
		}
		return result;
	}

private:
	//! Deeper than any case file (theirs end at 61). A document nested without end must not overflow the stack, that
	//! of a thread of DuckDB with the frames of a sanitizer build either
	static const size_t MAX_DEPTH = 128;

	const string &text;
	size_t position;

	Error Fail(const string &what) const {
		return JsonError(what + " at offset " + std::to_string(position));
	}

	void SkipSpace() {
		while (position < text.size()) {
			char c = text[position];
			if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
				break;
			}
			position++;
		}
	}

	bool Consume(const char *word) {
		size_t length = string(word).size();
		if (text.compare(position, length, word) != 0) {
			return false;
		}
		position += length;
		return true;
	}

	uint32_t ParseHex4() {
		if (position + 4 > text.size()) {
			throw Fail("a short \\u escape");
		}
		uint32_t code = 0;
		for (size_t i = 0; i < 4; i++) {
			char c = text[position++];
			code <<= 4;
			if (c >= '0' && c <= '9') {
				code |= static_cast<uint32_t>(c - '0');
			} else if (c >= 'a' && c <= 'f') {
				code |= static_cast<uint32_t>(c - 'a' + 10);
			} else if (c >= 'A' && c <= 'F') {
				code |= static_cast<uint32_t>(c - 'A' + 10);
			} else {
				throw Fail("a wrong \\u escape");
			}
		}
		return code;
	}

	string ParseString() {
		// (the opening quote is consumed)
		string result;
		while (true) {
			if (position >= text.size()) {
				throw Fail("a string without an end");
			}
			char c = text[position++];
			if (c == '"') {
				return result;
			}
			if (c != '\\') {
				result.push_back(c);
				continue;
			}
			if (position >= text.size()) {
				throw Fail("a string without an end");
			}
			char escape = text[position++];
			switch (escape) {
			case '"':
			case '\\':
			case '/':
				result.push_back(escape);
				break;
			case 'b':
				result.push_back('\b');
				break;
			case 'f':
				result.push_back('\f');
				break;
			case 'n':
				result.push_back('\n');
				break;
			case 'r':
				result.push_back('\r');
				break;
			case 't':
				result.push_back('\t');
				break;
			case 'u': {
				uint32_t code = ParseHex4();
				if (code >= 0xD800 && code < 0xDC00 && text.compare(position, 2, "\\u") == 0) {
					position += 2;
					uint32_t low = ParseHex4();
					if (low < 0xDC00 || low > 0xDFFF) {
						throw Fail("a wrong surrogate pair");
					}
					code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
				}
				AppendUtf8(result, code);
				break;
			}
			default:
				throw Fail("an unknown escape");
			}
		}
	}

	JsonValue ParseValue(size_t depth) {
		if (depth > MAX_DEPTH) {
			throw Fail("nested too deep");
		}
		SkipSpace();
		if (position >= text.size()) {
			throw Fail("no value");
		}
		JsonValue result;
		char c = text[position];
		if (c == '{') {
			position++;
			result.type = JsonValue::Type::OBJECT;
			SkipSpace();
			if (position < text.size() && text[position] == '}') {
				position++;
				return result;
			}
			while (true) {
				SkipSpace();
				if (position >= text.size() || text[position] != '"') {
					throw Fail("no member name");
				}
				position++;
				string key = ParseString();
				SkipSpace();
				if (position >= text.size() || text[position] != ':') {
					throw Fail("no ':' after a member name");
				}
				position++;
				result.members.emplace_back(std::move(key), ParseValue(depth + 1));
				SkipSpace();
				if (position < text.size() && text[position] == ',') {
					position++;
					continue;
				}
				if (position < text.size() && text[position] == '}') {
					position++;
					return result;
				}
				throw Fail("no ',' or '}' in an object");
			}
		}
		if (c == '[') {
			position++;
			result.type = JsonValue::Type::ARRAY;
			SkipSpace();
			if (position < text.size() && text[position] == ']') {
				position++;
				return result;
			}
			while (true) {
				result.elements.push_back(ParseValue(depth + 1));
				SkipSpace();
				if (position < text.size() && text[position] == ',') {
					position++;
					continue;
				}
				if (position < text.size() && text[position] == ']') {
					position++;
					return result;
				}
				throw Fail("no ',' or ']' in an array");
			}
		}
		if (c == '"') {
			position++;
			result.type = JsonValue::Type::STRING;
			result.text = ParseString();
			return result;
		}
		if (Consume("true")) {
			result.type = JsonValue::Type::BOOLEAN;
			result.boolean = true;
			return result;
		}
		if (Consume("false")) {
			result.type = JsonValue::Type::BOOLEAN;
			return result;
		}
		if (Consume("null")) {
			return result;
		}
		size_t start = position;
		if (position < text.size() && text[position] == '-') {
			position++;
		}
		size_t digits = position;
		while (position < text.size() && text[position] >= '0' && text[position] <= '9') {
			position++;
		}
		if (position == digits) {
			throw Fail("not a value");
		}
		if (position < text.size() && text[position] == '.') {
			position++;
			size_t fraction = position;
			while (position < text.size() && text[position] >= '0' && text[position] <= '9') {
				position++;
			}
			if (position == fraction) {
				throw Fail("a number without digits after the point");
			}
		}
		if (position < text.size() && (text[position] == 'e' || text[position] == 'E')) {
			position++;
			if (position < text.size() && (text[position] == '+' || text[position] == '-')) {
				position++;
			}
			size_t exponent = position;
			while (position < text.size() && text[position] >= '0' && text[position] <= '9') {
				position++;
			}
			if (position == exponent) {
				throw Fail("a number without digits in the exponent");
			}
		}
		result.type = JsonValue::Type::NUMBER;
		result.text = text.substr(start, position - start);
		return result;
	}
};

JsonValue JsonValue::Parse(const string &text) {
	return JsonParser(text).ParseDocument();
}

bool JsonValue::AsBool() const {
	if (type != Type::BOOLEAN) {
		throw JsonError("not a boolean");
	}
	return boolean;
}

double JsonValue::AsDouble() const {
	if (type == Type::STRING) {
		if (text == "inf") {
			return std::numeric_limits<double>::infinity();
		}
		if (text == "-inf") {
			return -std::numeric_limits<double>::infinity();
		}
		if (text == "nan") {
			return std::numeric_limits<double>::quiet_NaN();
		}
	}
	if (type != Type::NUMBER) {
		throw JsonError("not a number");
	}
	// (strtod rounds correctly, and the text was checked to be a number)
	return std::strtod(text.c_str(), nullptr);
}

uint64_t JsonValue::AsUInt64() const {
	if (type != Type::NUMBER || text.empty() || text.find_first_not_of("0123456789") != string::npos) {
		throw JsonError("not a non-negative integer");
	}
	errno = 0;
	unsigned long long value = std::strtoull(text.c_str(), nullptr, 10);
	if (errno == ERANGE) {
		throw JsonError("an integer that does not fit 64 bits");
	}
	return static_cast<uint64_t>(value);
}

int64_t JsonValue::AsInt64() const {
	if (type != Type::NUMBER || text.empty() ||
	    text.find_first_not_of("0123456789", text[0] == '-' ? 1 : 0) != string::npos) {
		throw JsonError("not an integer");
	}
	errno = 0;
	long long value = std::strtoll(text.c_str(), nullptr, 10);
	if (errno == ERANGE) {
		throw JsonError("an integer that does not fit 64 bits");
	}
	return static_cast<int64_t>(value);
}

const string &JsonValue::AsString() const {
	if (type != Type::STRING) {
		throw JsonError("not a string");
	}
	return text;
}

const vector<JsonValue> &JsonValue::AsArray() const {
	if (type != Type::ARRAY) {
		throw JsonError("not an array");
	}
	return elements;
}

const vector<std::pair<string, JsonValue>> &JsonValue::Members() const {
	if (type != Type::OBJECT) {
		throw JsonError("not an object");
	}
	return members;
}

const JsonValue *JsonValue::Find(const string &key) const {
	if (type != Type::OBJECT) {
		throw JsonError("not an object, looking for '" + key + "'");
	}
	for (auto &member : members) {
		if (member.first == key) {
			return &member.second;
		}
	}
	return nullptr;
}

bool JsonValue::Has(const string &key) const {
	return Find(key) != nullptr;
}

const JsonValue &JsonValue::At(const string &key) const {
	auto found = Find(key);
	if (!found) {
		throw JsonError("no member '" + key + "'");
	}
	return *found;
}

string JsonQuote(const string &text) {
	string result = "\"";
	for (char c : text) {
		switch (c) {
		case '"':
			result += "\\\"";
			break;
		case '\\':
			result += "\\\\";
			break;
		case '\n':
			result += "\\n";
			break;
		case '\r':
			result += "\\r";
			break;
		case '\t':
			result += "\\t";
			break;
		default:
			if (static_cast<unsigned char>(c) < 0x20) {
				char buffer[8];
				std::snprintf(buffer, sizeof(buffer), "\\u%04x", static_cast<unsigned>(static_cast<unsigned char>(c)));
				result += buffer;
			} else {
				result.push_back(c);
			}
		}
	}
	result.push_back('"');
	return result;
}

namespace {

//! The shortest decimal digits that give `value` back, and the exponent of the first one: value = 0.d1d2... * 10^point
void ShortestDigits(double value, string &digits, int &point) {
	char buffer[40];
	for (int precision = 1; precision <= 17; precision++) {
		std::snprintf(buffer, sizeof(buffer), "%.*e", precision - 1, value);
		if (precision == 17 || std::strtod(buffer, nullptr) == value) {
			break;
		}
	}
	// d[.ddd]e[+-]XX
	string text = buffer;
	size_t e = text.find('e');
	digits.clear();
	for (size_t i = 0; i < e; i++) {
		if (text[i] != '.') {
			digits.push_back(text[i]);
		}
	}
	while (digits.size() > 1 && digits.back() == '0') {
		digits.pop_back();
	}
	point = std::atoi(text.c_str() + e + 1) + 1;
}

//! `digits` laid out without an exponent
string FixedNotation(const string &digits, int point) {
	string result;
	if (point <= 0) {
		result = "0.";
		result.append(static_cast<size_t>(-point), '0');
		result += digits;
	} else if (static_cast<size_t>(point) >= digits.size()) {
		result = digits;
		result.append(static_cast<size_t>(point) - digits.size(), '0');
	} else {
		result = digits.substr(0, static_cast<size_t>(point)) + "." + digits.substr(static_cast<size_t>(point));
	}
	return result;
}

string FormatFloatWith(double value, int fixed_from, int fixed_before, bool fmt_exponent) {
	if (std::isnan(value)) {
		return "nan";
	}
	if (std::isinf(value)) {
		return value < 0 ? "-inf" : "inf";
	}
	if (value == 0) {
		return std::signbit(value) ? "-0" : "0";
	}
	string digits;
	int point;
	ShortestDigits(std::fabs(value), digits, point);
	string result = value < 0 ? "-" : "";
	// (the decimal exponent of the number as d.ddd)
	int exponent = point - 1;
	if (exponent >= fixed_from && exponent < fixed_before) {
		return result + FixedNotation(digits, point);
	}
	result += digits.substr(0, 1);
	if (digits.size() > 1) {
		result += "." + digits.substr(1);
	}
	result += "e";
	if (fmt_exponent) {
		// (a sign and at least two digits)
		result += exponent < 0 ? "-" : "+";
		int magnitude = exponent < 0 ? -exponent : exponent;
		if (magnitude < 10) {
			result += "0";
		}
		result += std::to_string(magnitude);
	} else {
		result += std::to_string(exponent);
	}
	return result;
}

} // namespace

string FormatFloat(double value) {
	// double-conversion's ToShortest with no exponent from 1e-6 up to 1e21
	return FormatFloatWith(value, -6, 21, false);
}

string FormatFloatFmt(double value) {
	// fmt's default: no exponent from 1e-4 up to 1e16
	return FormatFloatWith(value, -4, 16, true);
}

void JsonWriter::Separate() {
	if (has_elements.empty()) {
		return;
	}
	if (has_elements.back()) {
		out.push_back(',');
	}
	has_elements.back() = true;
}

void JsonWriter::BeforeValue() {
	if (after_key) {
		after_key = false;
		return;
	}
	Separate();
}

void JsonWriter::BeginObject() {
	BeforeValue();
	out.push_back('{');
	has_elements.push_back(false);
}

void JsonWriter::EndObject() {
	out.push_back('}');
	has_elements.pop_back();
}

void JsonWriter::BeginArray() {
	BeforeValue();
	out.push_back('[');
	has_elements.push_back(false);
}

void JsonWriter::EndArray() {
	out.push_back(']');
	has_elements.pop_back();
}

void JsonWriter::Key(const char *name) {
	Key(string(name));
}

void JsonWriter::Key(const string &name) {
	Separate();
	out += JsonQuote(name);
	out.push_back(':');
	after_key = true;
}

void JsonWriter::String(const string &value) {
	BeforeValue();
	out += JsonQuote(value);
}

void JsonWriter::Number(double value) {
	BeforeValue();
	if (std::isnan(value)) {
		out += "\"nan\"";
	} else if (std::isinf(value)) {
		out += value > 0 ? "\"inf\"" : "\"-inf\"";
	} else {
		out += FormatFloatFmt(value);
	}
}

void JsonWriter::Integer(uint64_t value) {
	BeforeValue();
	out += std::to_string(value);
}

void JsonWriter::SignedInteger(int64_t value) {
	BeforeValue();
	out += std::to_string(value);
}

void JsonWriter::Boolean(bool value) {
	BeforeValue();
	out += value ? "true" : "false";
}

void JsonWriter::Null() {
	BeforeValue();
	out += "null";
}

void JsonWriter::Raw(const string &json) {
	BeforeValue();
	out += json;
}

void JsonWriter::Strings(const Names &values) {
	BeginArray();
	for (auto &value : values) {
		String(value);
	}
	EndArray();
}

} // namespace cascades
} // namespace skein
