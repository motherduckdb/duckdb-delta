#pragma once

#include "duckdb.hpp"

namespace duckdb {

class DeltaExtension : public Extension {
public:
	void Load(ExtensionLoader &load) override;
	std::string Name() override;

	//! Keeps delta from connecting to the blocked networks for the database, except where they overlap with the allowed
	//! ones. Each is a CIDR or a single address. Applies to engines that are built from now on.
	static void RestrictAddresses(DatabaseInstance &db, const vector<string> &blocked, const vector<string> &allowed);

	//! Refuses Azure secrets with the credential_chain provider for the database. They find credentials that are not in
	//! the secret (the process' Azure CLI login, workload identity or managed identity), which a host that runs queries
	//! for others must not lend to them.
	static void DisableImplicitAzureCredentials(DatabaseInstance &db);
};

} // namespace duckdb
