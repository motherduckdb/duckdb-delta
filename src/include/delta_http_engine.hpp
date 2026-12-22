#pragma once

#include "delta_utils.hpp"

namespace duckdb {

struct DeltaEngineConfig {
	string url;
	vector<pair<string, string>> options;
};

//! Builds a kernel engine that sends its HTTP requests through the database's HTTPUtil
ffi::SharedExternEngine *BuildHTTPUtilEngine(DatabaseInstance &db, const DeltaEngineConfig &config);

} // namespace duckdb
