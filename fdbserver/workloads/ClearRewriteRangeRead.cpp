/*
 * ClearRewriteRangeRead.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "fdbclient/NativeAPI.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/tester/workloads.h"

// Clears a range and rewrites keys, then checks forward and reverse range reads
// while those mutations are still in the storage server's versioned memory.
struct ClearRewriteRangeRead : TestWorkload {
	static constexpr auto NAME = "ClearRewriteRangeRead";
	int nodeCount;
	int rounds;
	bool ok = true;

	explicit ClearRewriteRangeRead(WorkloadContext const& wcx) : TestWorkload(wcx) {
		nodeCount = getOption(options, "nodeCount"_sr, 200);
		rounds = getOption(options, "rounds"_sr, 5);
	}

	static Key keyFor(int i) { return Key(format("crr/%08d", i)); }
	static Value valueFor(int round, int i) { return Value(format("v/%d/%08d", round, i)); }

	Future<Void> setup(Database const& cx) override {
		if (clientId != 0) {
			co_return;
		}
		co_await writeRange(cx, 0, nodeCount, 0);
	}

	Future<Void> start(Database const& cx) override {
		if (clientId != 0) {
			co_return;
		}
		for (int round = 1; round <= rounds; ++round) {
			co_await clearRange(cx);
			int stride = (round % 2 == 0) ? 2 : 1;
			co_await writeRange(cx, 0, nodeCount, round, stride);
			bool matched = co_await checkReads(cx, round, stride);
			if (!matched) {
				ok = false;
				co_return;
			}
		}
	}

	Future<bool> check(Database const& cx) override { co_return ok; }

	void getMetrics(std::vector<PerfMetric>& m) override {}

	Future<Void> writeRange(Database cx, int begin, int end, int round, int stride = 1) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.clear(KeyRangeRef(keyFor(begin), keyFor(end)));
				for (int i = begin; i < end; i += stride) {
					tr.set(keyFor(i), valueFor(round, i));
				}
				co_await tr.commit();
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<Void> clearRange(Database cx) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.clear(KeyRangeRef(keyFor(0), keyFor(nodeCount)));
				co_await tr.commit();
				co_return;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Future<bool> checkReads(Database cx, int round, int stride) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::READ_YOUR_WRITES_DISABLE);
				std::vector<std::pair<Key, Value>> expected;
				for (int i = 0; i < nodeCount; i += stride) {
					expected.push_back({ keyFor(i), valueFor(round, i) });
				}

				RangeResult forward = co_await tr.getRange(KeyRangeRef(keyFor(0), keyFor(nodeCount)), nodeCount + 10);
				if (!matches(forward, expected, false)) {
					co_return false;
				}

				RangeResult reverse = co_await tr.getRange(
				    KeyRangeRef(keyFor(0), keyFor(nodeCount)), nodeCount + 10, Snapshot::False, Reverse::True);
				if (!matches(reverse, expected, true)) {
					co_return false;
				}

				RangeResult limited = co_await tr.getRange(KeyRangeRef(keyFor(0), keyFor(nodeCount)), 7);
				if (limited.size() != std::min(7, (int)expected.size())) {
					TraceEvent(SevError, "ClearRewriteRangeReadLimit")
					    .detail("Got", limited.size())
					    .detail("Expected", std::min(7, (int)expected.size()));
					co_return false;
				}
				for (int i = 0; i < limited.size(); ++i) {
					if (limited[i].key != expected[i].first || limited[i].value != expected[i].second) {
						co_return false;
					}
				}
				co_return true;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	static bool matches(RangeResult const& result, std::vector<std::pair<Key, Value>> const& expected, bool reverse) {
		if (result.size() != expected.size()) {
			TraceEvent(SevError, "ClearRewriteRangeReadSize")
			    .detail("Got", result.size())
			    .detail("Expected", expected.size())
			    .detail("Reverse", reverse);
			return false;
		}
		for (int i = 0; i < expected.size(); ++i) {
			int idx = reverse ? expected.size() - 1 - i : i;
			if (result[i].key != expected[idx].first || result[i].value != expected[idx].second) {
				TraceEvent(SevError, "ClearRewriteRangeReadMismatch")
				    .detail("Index", i)
				    .detail("Key", result[i].key)
				    .detail("ExpectedKey", expected[idx].first)
				    .detail("Reverse", reverse);
				return false;
			}
		}
		return true;
	}
};

WorkloadFactory<ClearRewriteRangeRead> ClearRewriteRangeReadWorkloadFactory;
