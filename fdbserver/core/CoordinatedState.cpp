/*
 * CoordinatedState.cpp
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

#include "fdbclient/ClusterConnectionMemoryRecord.h"
#include "fdbclient/WellKnownEndpoints.h"
#include "fdbserver/core/CoordinatedState.h"
#include "fdbserver/core/CoordinationInterface.h"
#include "fdbserver/core/Knobs.h"
#include "fdbrpc/genericactors.h"
#include "flow/ActorCollection.h"
#include "fdbserver/core/LeaderElection.h"
#include "flow/CoroUtils.h"

#include <unordered_set>
#include <utility>

namespace {

struct AddressedReadReply {
	GenerationRegReadReply reply;
	NetworkAddress address;
};

struct AddressedWriteReply {
	UniqueGeneration reply;
	NetworkAddress address;
};

} // namespace

Future<AddressedReadReply> waitAndSendRead(GenerationRegInterface stateServer, GenerationRegReadRequest req) {
	if (SERVER_KNOBS->BUGGIFY_ALL_COORDINATION || buggify())
		co_await delay(SERVER_KNOBS->BUGGIFIED_EVENTUAL_CONSISTENCY * deterministicRandom()->random01());
	AddressedReadReply reply;
	if (stateServer.hostname.present()) {
		std::pair<GenerationRegReadReply, NetworkAddress> addressed =
		    co_await retryGetReplyAndAddressFromHostname(req, stateServer.hostname.get(), WLTOKEN_GENERATIONREG_READ);
		reply.reply = addressed.first;
		reply.address = addressed.second;
	} else {
		reply.address = stateServer.read.getEndpoint().getPrimaryAddress();
		reply.reply = co_await retryBrokenPromise(stateServer.read, req);
	}
	if (SERVER_KNOBS->BUGGIFY_ALL_COORDINATION || buggify())
		co_await delay(SERVER_KNOBS->BUGGIFIED_EVENTUAL_CONSISTENCY * deterministicRandom()->random01());
	co_return reply;
}

Future<AddressedWriteReply> waitAndSendWrite(GenerationRegInterface stateServer, GenerationRegWriteRequest req) {
	if (SERVER_KNOBS->BUGGIFY_ALL_COORDINATION || buggify())
		co_await delay(SERVER_KNOBS->BUGGIFIED_EVENTUAL_CONSISTENCY * deterministicRandom()->random01());
	AddressedWriteReply reply;
	if (stateServer.hostname.present()) {
		std::pair<UniqueGeneration, NetworkAddress> addressed =
		    co_await retryGetReplyAndAddressFromHostname(req, stateServer.hostname.get(), WLTOKEN_GENERATIONREG_WRITE);
		reply.reply = addressed.first;
		reply.address = addressed.second;
	} else {
		reply.address = stateServer.write.getEndpoint().getPrimaryAddress();
		reply.reply = co_await retryBrokenPromise(stateServer.write, req);
	}
	if (SERVER_KNOBS->BUGGIFY_ALL_COORDINATION || buggify())
		co_await delay(SERVER_KNOBS->BUGGIFIED_EVENTUAL_CONSISTENCY * deterministicRandom()->random01());
	co_return reply;
}

template <class T, class Pred>
Future<Void> waitForUniqueAddressQuorum(std::vector<Future<T>>& replies, int required, Pred pred) {
	while (true) {
		std::unordered_set<NetworkAddress> unique;
		std::vector<Future<Void>> pending;
		for (auto& reply : replies) {
			if (reply.isReady()) {
				if (!reply.isError() && pred(reply.get())) {
					unique.insert(reply.get().address);
				}
			} else {
				pending.push_back(ready(reply));
			}
		}
		if ((int)unique.size() >= required) {
			co_return;
		}
		if (pending.empty()) {
			co_await Future<Void>(Never());
		}
		co_await waitForAny(pending);
	}
}

struct CoordinatedStateImpl {
	ServerCoordinators coordinators;
	int stage;
	UniqueGeneration gen;
	uint64_t conflictGen;
	bool doomed;
	ActorCollection ac; // Errors are not reported
	bool initial;

	explicit CoordinatedStateImpl(ServerCoordinators const& c)
	  : coordinators(c), stage(0), conflictGen(0), doomed(false), ac(false), initial(false) {}
	uint64_t getConflict() const { return conflictGen; }

	bool isDoomed(GenerationRegReadReply const& rep) const {
		return rep.gen > gen;
		// setExclusive is doomed, because there was a write at least started at a higher
		// generation, which means a read completed at that higher generation
		// || rep.rgen > gen // setExclusive isn't absolutely doomed, but it may/probably will fail
	}

	Future<Value> read() {
		ASSERT(stage == 0);

		{
			stage = 1;
			GenerationRegReadReply rep =
			    co_await replicatedRead(GenerationRegReadRequest(coordinators.clusterKey, UniqueGeneration()));
			conflictGen = std::max(conflictGen, std::max(rep.gen.generation, rep.rgen.generation)) + 1;
			gen = UniqueGeneration(conflictGen, deterministicRandom()->randomUniqueID());
		}

		{
			stage = 2;
			GenerationRegReadReply rep =
			    co_await replicatedRead(GenerationRegReadRequest(coordinators.clusterKey, gen));
			stage = 3;
			conflictGen = std::max(conflictGen, std::max(rep.gen.generation, rep.rgen.generation));
			if (isDoomed(rep))
				doomed = true;
			initial = rep.gen.generation == 0;

			stage = 4;
			co_return rep.value.present() ? rep.value.get() : Value();
		}
	}
	Future<Void> onConflict() {
		ASSERT(stage == 4);
		if (doomed)
			co_return;
		while (true) {
			co_await delay(SERVER_KNOBS->COORDINATED_STATE_ONCONFLICT_POLL_INTERVAL);
			GenerationRegReadReply rep =
			    co_await replicatedRead(GenerationRegReadRequest(coordinators.clusterKey, UniqueGeneration()));
			if (stage > 4)
				break;
			conflictGen = std::max(conflictGen, std::max(rep.gen.generation, rep.rgen.generation));
			if (isDoomed(rep))
				co_return;
		}
		co_await Future<Void>(Never());
	}
	Future<Void> setExclusive(Value v) {
		ASSERT(stage == 4);
		stage = 5;

		UniqueGeneration wgen =
		    co_await replicatedWrite(GenerationRegWriteRequest(KeyValueRef(coordinators.clusterKey, v), gen));
		stage = 6;

		TraceEvent("CoordinatedStateSet")
		    .detail("Gen", gen.generation)
		    .detail("Wgen", wgen.generation)
		    .detail("Genu", gen.uid)
		    .detail("Wgenu", wgen.uid)
		    .detail("Cgen", conflictGen);

		if (wgen != gen) {
			conflictGen = std::max(conflictGen, wgen.generation);
			throw coordinated_state_conflict();
		}
	}

	Future<GenerationRegReadReply> replicatedRead(GenerationRegReadRequest req) {
		std::vector<GenerationRegInterface>& replicas = coordinators.stateServers;
		std::vector<Future<AddressedReadReply>> replies;
		for (int i = 0; i < replicas.size(); i++) {
			Future<AddressedReadReply> reply = waitAndSendRead(replicas[i], GenerationRegReadRequest(req.key, req.gen));
			replies.push_back(reply);
			ac.add(success(reply));
		}

		int majority = replicas.size() / 2 + 1;
		int majorityEmpty = (replicas.size() + 1) / 2; // enough empty to ensure we cannot achieve a majority non-empty
		Future<Void> nonemptyQuorum = waitForUniqueAddressQuorum(
		    replies, majority, [](AddressedReadReply const& r) { return r.reply.gen.generation != 0; });
		Future<Void> emptyQuorum = waitForUniqueAddressQuorum(
		    replies, majorityEmpty, [](AddressedReadReply const& r) { return r.reply.gen.generation == 0; });
		co_await (nonemptyQuorum || emptyQuorum);

		if (emptyQuorum.isReady()) {
			int best = -1;
			for (int i = 0; i < replies.size(); i++) {
				if (replies[i].isReady() && !replies[i].isError() && replies[i].get().reply.gen.generation == 0) {
					if (best < 0 || replies[i].get().reply.rgen > replies[best].get().reply.rgen)
						best = i;
				}
			}
			ASSERT(best >= 0);
			co_return replies[best].get().reply;
		} else {
			int best = -1;
			for (int i = 0; i < replies.size(); i++) {
				if (replies[i].isReady() && !replies[i].isError() && replies[i].get().reply.gen.generation != 0) {
					if (best < 0 || replies[i].get().reply.gen > replies[best].get().reply.gen ||
					    (replies[i].get().reply.gen == replies[best].get().reply.gen &&
					     replies[i].get().reply.rgen > replies[best].get().reply.rgen))
						best = i;
				}
			}
			ASSERT(best >= 0);
			co_return replies[best].get().reply;
		}
	}

	Future<UniqueGeneration> replicatedWrite(GenerationRegWriteRequest req) {
		std::vector<GenerationRegInterface>& replicas = coordinators.stateServers;
		std::vector<Future<AddressedWriteReply>> wrep_reply;
		for (int i = 0; i < replicas.size(); i++) {
			Future<AddressedWriteReply> reply =
			    waitAndSendWrite(replicas[i], GenerationRegWriteRequest(req.kv, req.gen));
			wrep_reply.push_back(reply);
			ac.add(success(reply));
		}

		co_await waitForUniqueAddressQuorum(wrep_reply,
		                                    initial ? (int)replicas.size() : (int)replicas.size() / 2 + 1,
		                                    [](AddressedWriteReply const&) { return true; });

		UniqueGeneration maxGen;
		for (int i = 0; i < wrep_reply.size(); i++)
			if (wrep_reply[i].isReady() && !wrep_reply[i].isError())
				maxGen = std::max(maxGen, wrep_reply[i].get().reply);
		co_return maxGen;
	}
};

CoordinatedState::CoordinatedState(ServerCoordinators const& coord)
  : impl(PImpl<CoordinatedStateImpl>::create(coord)) {}
CoordinatedState::~CoordinatedState() = default;
Future<Value> CoordinatedState::read() {
	return impl->read();
}
Future<Void> CoordinatedState::onConflict() {
	return impl->onConflict();
}
Future<Void> CoordinatedState::setExclusive(Value v) {
	return impl->setExclusive(v);
}
uint64_t CoordinatedState::getConflict() const {
	return impl->getConflict();
}

struct MovableValue {
	enum MoveState { MaybeTo = 1, Active = 2, MovingFrom = 3 };

	Value value;
	int32_t mode;
	Optional<Value> other; // a cluster connection string

	MovableValue() : mode(Active) {}
	MovableValue(Value const& v, int mode, Optional<Value> other = Optional<Value>())
	  : value(v), mode(mode), other(other) {}

	// To change this serialization, ProtocolVersion::MovableCoordinatedStateV2 must be updated, and downgrades need to
	// be considered
	template <class Ar>
	void serialize(Ar& ar) {
		ASSERT(ar.protocolVersion().hasMovableCoordinatedState());
		serializer(ar, value, mode, other);
	}
};

struct MovableCoordinatedStateImpl {
	ServerCoordinators coordinators;
	CoordinatedState cs;
	Optional<Value> lastValue, // The value passed to setExclusive()
	    lastCSValue; // The value passed to cs.setExclusive()

	explicit MovableCoordinatedStateImpl(ServerCoordinators const& c) : coordinators(c), cs(c) {}

	Future<Value> read() {
		MovableValue moveState;
		Value rawValue = co_await cs.read();
		if (!rawValue.empty()) {
			BinaryReader r(rawValue, IncludeVersion());
			if (!r.protocolVersion().hasMovableCoordinatedState()) {
				// Old coordinated state, not a MovableValue
				moveState.value = rawValue;
			} else {
				r >> moveState;
			}
		}
		// SOMEDAY: If moveState.mode == MovingFrom, read (without locking) old state and assert that it corresponds
		// with our state and is ReallyTo(coordinators)
		if (moveState.mode == MovableValue::MaybeTo) {
			CODE_PROBE(true, "Maybe moveto state");
			ASSERT(moveState.other.present());
			co_await moveTo(&cs, ClusterConnectionString(moveState.other.get().toString()), moveState.value);
		}
		co_return moveState.value;
	}

	Future<Void> onConflict() { return cs.onConflict(); }

	Future<Void> setExclusive(Value v) {
		lastValue = v;
		lastCSValue = BinaryWriter::toValue(MovableValue(v, MovableValue::Active),
		                                    IncludeVersion(ProtocolVersion::withMovableCoordinatedStateV2()));
		return cs.setExclusive(lastCSValue.get());
	}

	Future<Void> move(ClusterConnectionString nc) {
		// Call only after setExclusive returns.  Attempts to move the coordinated state
		// permanently to the new ServerCoordinators, which must be uninitialized.  Returns when the process has
		// reached the point where a leader elected by the new coordinators should be doing the rest of the work
		// (and therefore the caller should die).
		CoordinatedState cs(coordinators);
		CoordinatedState nccs(ServerCoordinators(makeReference<ClusterConnectionMemoryRecord>(nc)));
		Future<Void> creationTimeout = delay(30);
		ASSERT(lastValue.present() && lastCSValue.present());
		TraceEvent("StartMove").detail("ConnectionString", nc.toString());
		{
			auto res = co_await race(creationTimeout, nccs.read());
			if (res.index() == 0) {
				throw new_coordinators_timed_out();
			}
			ASSERT(res.index() == 1);
			Value ncInitialValue = std::get<1>(std::move(res));
			ASSERT(ncInitialValue.empty()); // The new coordinators must be uninitialized!
		}
		TraceEvent("FinishedRead").detail("ConnectionString", nc.toString());

		{
			auto res = co_await race(
			    creationTimeout,
			    nccs.setExclusive(BinaryWriter::toValue(
			        MovableValue(
			            lastValue.get(), MovableValue::MovingFrom, coordinators.ccr->getConnectionString().toString()),
			        IncludeVersion(ProtocolVersion::withMovableCoordinatedStateV2()))));
			if (res.index() == 0) {
				throw new_coordinators_timed_out();
			}
			ASSERT(res.index() == 1);
		}

		if (buggify())
			co_await delay(5);

		Value oldQuorumState = co_await cs.read();
		if (oldQuorumState != lastCSValue.get()) {
			CODE_PROBE(
			    true, "Quorum change aborted by concurrent write to old coordination state", probe::decoration::rare);
			TraceEvent("QuorumChangeAbortedByConcurrency").log();
			throw coordinated_state_conflict();
		}

		co_await moveTo(&cs, nc, lastValue.get());

		throw coordinators_changed();
	}

	Future<Void> moveTo(CoordinatedState* coordinatedState, ClusterConnectionString nc, Value value) {
		co_await coordinatedState->setExclusive(
		    BinaryWriter::toValue(MovableValue(value, MovableValue::MaybeTo, nc.toString()),
		                          IncludeVersion(ProtocolVersion::withMovableCoordinatedStateV2())));

		if (buggify())
			co_await delay(5);

		// SOMEDAY: If we are worried about someone magically getting the new cluster ID and interfering, do a second
		// cs.setExclusive( encode( ReallyTo, ... ) )
		TraceEvent("ChangingQuorum").detail("ConnectionString", nc.toString());
		co_await changeLeaderCoordinators(coordinators, StringRef(nc.toString()));
		TraceEvent("ChangedQuorum").detail("ConnectionString", nc.toString());
		throw coordinators_changed();
	}
};

MovableCoordinatedState& MovableCoordinatedState::operator=(MovableCoordinatedState&&) = default;
MovableCoordinatedState::MovableCoordinatedState(class ServerCoordinators const& coord)
  : impl(PImpl<MovableCoordinatedStateImpl>::create(coord)) {}
MovableCoordinatedState::~MovableCoordinatedState() = default;
Future<Value> MovableCoordinatedState::read() {
	return impl->read();
}
Future<Void> MovableCoordinatedState::onConflict() {
	return impl->onConflict();
}
Future<Void> MovableCoordinatedState::setExclusive(Value v) {
	return impl->setExclusive(v);
}
Future<Void> MovableCoordinatedState::move(ClusterConnectionString const& nc) {
	return impl->move(nc);
}

Optional<Value> updateCCSInMovableValue(ValueRef movableVal, KeyRef oldClusterKey, KeyRef newClusterKey) {
	Optional<Value> result;
	auto moveVal = BinaryReader::fromStringRef<MovableValue>(
	    movableVal, IncludeVersion(ProtocolVersion::withMovableCoordinatedStateV2()));
	if (moveVal.other.present() && moveVal.other.get().startsWith(oldClusterKey)) {
		TraceEvent(SevDebug, "UpdateCCSInMovableValue").detail("OldConnectionString", moveVal.other.get());
		moveVal.other = moveVal.other.get().removePrefix(oldClusterKey).withPrefix(newClusterKey);
		result = BinaryWriter::toValue(moveVal, IncludeVersion(ProtocolVersion::withMovableCoordinatedStateV2()));
	}
	return result;
}
