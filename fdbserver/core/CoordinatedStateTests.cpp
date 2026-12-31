/*
 * CoordinatedStateTests.cpp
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
#include "fdbrpc/FlowTransport.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbrpc/genericactors.h"
#include "fdbrpc/simulator.h"
#include "flow/IConnection.h"
#include "flow/UnitTest.h"
#include "flow/genericactors.h"

#include <memory>
#include <vector>

void forceLinkCoordinatedStateTests() {}

namespace {

constexpr double kQuorumTimeout = 15.0;

struct MockGenerationReg {
	UniqueGeneration readGen;
	UniqueGeneration writeGen;
	Optional<Value> val;
};

Future<Void> serveMockReads(GenerationRegInterface interf, std::shared_ptr<MockGenerationReg> state) {
	while (true) {
		GenerationRegReadRequest req = co_await interf.read.getFuture();
		if (state->readGen < req.gen) {
			state->readGen = req.gen;
		}
		req.reply.send(GenerationRegReadReply(state->val, state->writeGen, state->readGen));
	}
}

Future<Void> serveMockWrites(GenerationRegInterface interf, std::shared_ptr<MockGenerationReg> state) {
	while (true) {
		GenerationRegWriteRequest req = co_await interf.write.getFuture();
		if (state->readGen <= req.gen && state->writeGen < req.gen) {
			state->writeGen = req.gen;
			state->val = req.kv.value;
			req.reply.send(state->writeGen);
		} else {
			req.reply.send(std::max(state->readGen, state->writeGen));
		}
	}
}

Future<Void> runMockCoordinator(ISimulator::ProcessInfo* process, std::shared_ptr<MockGenerationReg> state) {
	co_await g_simulator->onProcess(process, TaskPriority::DefaultYield);
	FlowTransport::createInstance(false, 1, WLTOKEN_RESERVED_COUNT);
	FlowTransport::transport().bind(process->address, process->address);
	GenerationRegInterface interf(g_network);
	co_await (serveMockReads(interf, state) || serveMockWrites(interf, state));
}

ISimulator::ProcessInfo* startCoordinatorProcess(int index) {
	Standalone<StringRef> id(format("coord-%d", index));
	LocalityData locality(id, id, id, Optional<Standalone<StringRef>>());
	auto* process = g_simulator->newProcess(format("MockCoordinator%d", index).c_str(),
	                                        IPAddress(0x0a00000a + index),
	                                        1,
	                                        false,
	                                        1,
	                                        locality,
	                                        makeReference<simulator::ProcessInfoMetadata>("mock_coordinator"),
	                                        "",
	                                        "",
	                                        currentProtocolVersion(),
	                                        false);
	process->excludeFromRestarts = true;
	return process;
}

void setMockDNS(std::vector<std::string> const& hosts, std::vector<NetworkAddress> const& addresses) {
	ASSERT(hosts.size() == addresses.size());
	for (int i = 0; i < hosts.size(); i++) {
		INetworkConnections::net()->removeMockTCPEndpoint(hosts[i], "1");
		INetworkConnections::net()->addMockTCPEndpoint(hosts[i], "1", { addresses[i] });
		removeCachedDNS(hosts[i], "1");
	}
}

void disconnectFrom(IPAddress tester, IPAddress coordinator) {
	g_simulator->disconnectPair(tester, coordinator, DISABLE_CONNECTION_FAILURE_FOREVER);
	g_simulator->disconnectPair(coordinator, tester, DISABLE_CONNECTION_FAILURE_FOREVER);
}

void reconnectTo(IPAddress tester, IPAddress coordinator) {
	g_simulator->reconnectPair(tester, coordinator);
	g_simulator->reconnectPair(coordinator, tester);
}

Future<Optional<Value>> tryRead(ServerCoordinators const& coordinators) {
	CoordinatedState cs(coordinators);
	Optional<Value> value = co_await timeout(cs.read(), kQuorumTimeout);
	co_return value;
}

Future<Void> writeValue(ServerCoordinators const& coordinators, Value value) {
	CoordinatedState cs(coordinators);
	co_await cs.read();
	co_await cs.setExclusive(value);
}

} // namespace

// Two cluster-file hostnames that resolve to the same coordinator must not count as two votes.
// After a majority writes a new value, a partitioned process that sees the stale coordinator twice
// must not recover that stale coordinated state.
TEST_CASE("/fdbserver/CoordinatedState/duplicateHostnameResolutionNoFalseQuorum") {
	if (!g_network->isSimulated()) {
		co_return;
	}

	ISimulator::ProcessInfo* controller = g_simulator->getCurrentProcess();
	TaskPriority priority = g_network->getCurrentTask();

	std::vector<ISimulator::ProcessInfo*> processes;
	std::vector<std::shared_ptr<MockGenerationReg>> states;
	std::vector<Future<Void>> servers;
	std::vector<NetworkAddress> addresses;
	std::vector<std::string> hosts{ "coord0", "coord1", "coord2" };
	for (int i = 0; i < 3; i++) {
		processes.push_back(startCoordinatorProcess(i));
		states.push_back(std::make_shared<MockGenerationReg>());
		servers.push_back(runMockCoordinator(processes.back(), states.back()));
		addresses.push_back(processes.back()->address);
	}
	co_await g_simulator->onProcess(controller, priority);

	setMockDNS(hosts, addresses);
	std::vector<Hostname> hostnames;
	for (auto const& host : hosts) {
		hostnames.push_back(Hostname(host, "1", false));
	}
	auto hostnameRecord =
	    makeReference<ClusterConnectionMemoryRecord>(ClusterConnectionString(hostnames, "TestCluster:0"_sr));
	ServerCoordinators hostnameCoordinators(hostnameRecord);

	co_await writeValue(hostnameCoordinators, "committed-v1"_sr);
	Optional<Value> initial = co_await tryRead(hostnameCoordinators);
	ASSERT(initial.present());
	ASSERT(initial.get() == "committed-v1"_sr);

	// Coordinator 2 is partitioned while the other two commit a newer value.
	disconnectFrom(controller->address.ip, processes[2]->address.ip);
	disconnectFrom(processes[0]->address.ip, processes[2]->address.ip);
	disconnectFrom(processes[1]->address.ip, processes[2]->address.ip);
	co_await writeValue(hostnameCoordinators, "committed-v2"_sr);

	// Heal coordinator 2 for the recovering reader, then isolate that reader so it can reach only
	// coordinator 2. Duplicate DNS makes coord0's hostname resolve to coordinator 2 as well.
	reconnectTo(controller->address.ip, processes[2]->address.ip);
	setMockDNS(hosts, { addresses[2], addresses[1], addresses[2] });
	disconnectFrom(controller->address.ip, processes[0]->address.ip);
	disconnectFrom(controller->address.ip, processes[1]->address.ip);

	Optional<Value> staleRead = co_await tryRead(hostnameCoordinators);
	ASSERT(!staleRead.present() || staleRead.get() != "committed-v1"_sr);
	ASSERT(!staleRead.present());

	for (auto& server : servers) {
		server.cancel();
	}
	for (auto* process : processes) {
		g_simulator->destroyProcess(process);
	}
	co_await g_simulator->onProcess(controller, priority);
	co_return;
}

TEST_CASE("/fdbserver/CoordinatedState/distinctHostnamesAndIpQuorum") {
	if (!g_network->isSimulated()) {
		co_return;
	}

	ISimulator::ProcessInfo* controller = g_simulator->getCurrentProcess();
	TaskPriority priority = g_network->getCurrentTask();

	std::vector<ISimulator::ProcessInfo*> processes;
	std::vector<std::shared_ptr<MockGenerationReg>> states;
	std::vector<Future<Void>> servers;
	std::vector<NetworkAddress> addresses;
	std::vector<std::string> hosts{ "coordA", "coordB", "coordC" };
	for (int i = 0; i < 3; i++) {
		processes.push_back(startCoordinatorProcess(i + 10));
		states.push_back(std::make_shared<MockGenerationReg>());
		servers.push_back(runMockCoordinator(processes.back(), states.back()));
		addresses.push_back(processes.back()->address);
	}
	co_await g_simulator->onProcess(controller, priority);

	setMockDNS(hosts, addresses);
	std::vector<Hostname> hostnames;
	for (auto const& host : hosts) {
		hostnames.push_back(Hostname(host, "1", false));
	}
	auto hostnameRecord =
	    makeReference<ClusterConnectionMemoryRecord>(ClusterConnectionString(hostnames, "TestCluster:0"_sr));
	ServerCoordinators hostnameCoordinators(hostnameRecord);
	co_await writeValue(hostnameCoordinators, "hostname-ok"_sr);
	Optional<Value> hostnameRead = co_await tryRead(hostnameCoordinators);
	ASSERT(hostnameRead.present());
	ASSERT(hostnameRead.get() == "hostname-ok"_sr);

	auto ipRecord =
	    makeReference<ClusterConnectionMemoryRecord>(ClusterConnectionString(addresses, "TestCluster:0"_sr));
	ServerCoordinators ipCoordinators(ipRecord);
	co_await writeValue(ipCoordinators, "ip-ok"_sr);
	Optional<Value> ipRead = co_await tryRead(ipCoordinators);
	ASSERT(ipRead.present());
	ASSERT(ipRead.get() == "ip-ok"_sr);

	for (auto& server : servers) {
		server.cancel();
	}
	for (auto* process : processes) {
		g_simulator->destroyProcess(process);
	}
	co_await g_simulator->onProcess(controller, priority);
	co_return;
}
