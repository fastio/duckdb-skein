// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

// The Cascades library without DuckDB around it:
//
//     replay selftest                   runs the selftest
//     replay initial-memo < case.json   prints the memo of a case as it is after ingestion
//     replay search < case.json         runs the search of a case and prints its result as an expected output
//     replay search derive < case.json  the same with the statistics of the groups derived, not taken from the case
//     replay statistics < case.json     derives the statistics of a case and prints them
//     replay steps < case.json          prints the steps of the groups of a case as they are after reading
//     replay reingest < case.json       makes the plan of a case again and checks that it gives the memo of the case

#include "skein/cascades/case_file.hpp"
#include "skein/cascades/json.hpp"
#include "skein/cascades/replay.hpp"
#include "skein/cascades/selftest.hpp"

#include <iostream>
#include <iterator>

using namespace skein::cascades;

int main(int argc, char **argv) {
	std::string command = argc > 1 ? argv[1] : "";
	try {
		if (command == "selftest") {
			std::cout << RunCascadesSelftest() << std::endl;
			return 0;
		}
		if (command == "initial-memo") {
			std::string text((std::istreambuf_iterator<char>(std::cin)), std::istreambuf_iterator<char>());
			Memo memo;
			CaseFile::Load(JsonValue::Parse(text), memo);
			std::cout << memo.Dump();
			return 0;
		}
		if (command == "search") {
			std::string text((std::istreambuf_iterator<char>(std::cin)), std::istreambuf_iterator<char>());
			std::cout << ReplayCase(text, ParseReplayStatistics(argc > 2 ? argv[2] : "given")) << std::endl;
			return 0;
		}
		if (command == "statistics") {
			std::string text((std::istreambuf_iterator<char>(std::cin)), std::istreambuf_iterator<char>());
			auto result = JsonValue::Parse(ReplayCase(text, ReplayStatistics::DERIVE));
			for (auto &group : result.At("group_stats").Members()) {
				if (!group.second.IsNull()) {
					std::cout << "Derived statistics for group #" << group.first << ":\n"
					          << StatisticsFromJson(group.second).Dump() << std::endl;
				}
			}
			return 0;
		}
		if (command == "steps") {
			std::string text((std::istreambuf_iterator<char>(std::cin)), std::istreambuf_iterator<char>());
			std::cout << CaseStepsToJson(text) << std::endl;
			return 0;
		}
		if (command == "reingest") {
			std::string text((std::istreambuf_iterator<char>(std::cin)), std::istreambuf_iterator<char>());
			auto difference = CheckCaseIngestion(text);
			std::cout << (difference.empty() ? "same" : difference) << std::endl;
			return difference.empty() ? 0 : 1;
		}
	} catch (const std::exception &error) {
		std::cerr << error.what() << std::endl;
		return 1;
	}
	std::cerr << "usage: replay selftest | replay initial-memo|search [derive]|statistics|steps|reingest < case.json" << std::endl;
	return 2;
}
