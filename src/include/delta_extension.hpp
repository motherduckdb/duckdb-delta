#pragma once

#include "duckdb.hpp"

namespace duckdb {

class DeltaExtension : public Extension {
public:
	void Load(ExtensionLoader &load) override;
	std::string Name() override;

	//! Sends the HTTP requests of the engines that delta builds for the database from now on through its HTTPUtil,
	//! instead of the kernel's own HTTP client.
	static void UseHTTPUtil(DatabaseInstance &db);

	//! Refuses Azure secrets with the credential_chain provider for the database. They find credentials that are not in
	//! the secret (the process' Azure CLI login, workload identity or managed identity), which a host that runs queries
	//! for others must not lend to them.
	static void DisableImplicitAzureCredentials(DatabaseInstance &db);
};

} // namespace duckdb
