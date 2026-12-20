#pragma once

#include "duckdb.hpp"

#include <functional>

namespace duckdb {

//! Returns why connecting to an IPv4 or IPv6 address (in text form) is refused, or an empty string if it is allowed
using DeltaConnectFilter = std::function<string(const string &address)>;

//! Every connection of the object stores that delta builds from now on goes through the filter: the addresses host
//! names resolve to, and hosts that are IP addresses. Process-wide, since the kernel's object stores are not tied to a
//! database.
void SetDeltaConnectFilter(DeltaConnectFilter filter);

class DeltaExtension : public Extension {
public:
	void Load(ExtensionLoader &load) override;
	std::string Name() override;
};

} // namespace duckdb
