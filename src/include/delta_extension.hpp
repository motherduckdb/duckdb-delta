#pragma once

#include "duckdb.hpp"

#include <functional>
#include <memory>

struct sockaddr;

namespace duckdb {

class DeltaExtension : public Extension {
public:
	void Load(ExtensionLoader &load) override;
	std::string Name() override;

	//! Returns why a connection to the address is refused, or an empty string if it's allowed. IPv4 addresses are passed
	//! as IPv4-mapped IPv6 ones, the reason isn't shown to the user, and any thread can call it.
	using SocketFilter = std::shared_ptr<const std::function<std::string(const sockaddr &)>>;

	//! Every connection of the object stores that delta builds for the database from now on goes through the filter: the
	//! addresses host names resolve to, and hosts that are IP addresses.
	static void SetSocketFilter(DatabaseInstance &db, SocketFilter filter);

	//! Refuses Azure secrets with the credential_chain provider for the database. They find credentials that are not in
	//! the secret (the process' Azure CLI login, workload identity or managed identity), which a host that runs queries
	//! for others must not lend to them.
	static void DisableImplicitAzureCredentials(DatabaseInstance &db);
};

} // namespace duckdb
