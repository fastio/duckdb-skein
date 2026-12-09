// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/common.hpp"

namespace skein {
namespace cascades {

//! A JSON document in memory: what the case files and the cost configuration are read from
class JsonValue {
public:
	enum class Type : uint8_t { NUL, BOOLEAN, NUMBER, STRING, ARRAY, OBJECT };

	JsonValue() : type(Type::NUL), boolean(false) {
	}

	//! Parses a document; throws Error (BAD_ARGUMENTS) with the offset of what is wrong
	static JsonValue Parse(const string &text);

	Type GetType() const {
		return type;
	}
	bool IsNull() const {
		return type == Type::NUL;
	}
	bool IsObject() const {
		return type == Type::OBJECT;
	}
	bool IsArray() const {
		return type == Type::ARRAY;
	}
	bool IsString() const {
		return type == Type::STRING;
	}
	bool IsNumber() const {
		return type == Type::NUMBER;
	}

	//! The getters throw Error (BAD_ARGUMENTS) when the value has another type
	bool AsBool() const;
	//! A number; also the strings "inf", "-inf" and "nan", which the case files write for what JSON has no number
	double AsDouble() const;
	//! A non-negative integer that fits 64 bits, read from its digits (a double loses the large ones)
	uint64_t AsUInt64() const;
	int64_t AsInt64() const;
	const string &AsString() const;
	const vector<JsonValue> &AsArray() const;
	//! The members of an object in the order of the document
	const vector<std::pair<string, JsonValue>> &Members() const;

	bool Has(const string &key) const;
	//! The member of an object; throws when there is none
	const JsonValue &At(const string &key) const;
	//! The member of an object, or nullptr
	const JsonValue *Find(const string &key) const;

private:
	Type type;
	bool boolean;
	//! The text of a number as the document has it, or the string
	string text;
	vector<JsonValue> elements;
	vector<std::pair<string, JsonValue>> members;

	friend class JsonParser;
};

//! `text` as a JSON string, quotes included
string JsonQuote(const string &text);

//! Writes a JSON document piece by piece; the commas are its business. What the result of a search is written with.
class JsonWriter {
public:
	void BeginObject();
	void EndObject();
	void BeginArray();
	void EndArray();
	void Key(const char *name);
	void Key(const string &name);
	void String(const string &value);
	//! A double with the digits that give it back; what is not finite as the string "inf", "-inf" or "nan"
	void Number(double value);
	void Integer(uint64_t value);
	void SignedInteger(int64_t value);
	void Boolean(bool value);
	void Null();
	//! A value that is JSON already
	void Raw(const string &json);
	void Strings(const Names &values);

	const string &Text() const {
		return out;
	}

private:
	void Separate();
	void BeforeValue();

	string out;
	vector<bool> has_elements;
	bool after_key = false;
};

} // namespace cascades
} // namespace skein
