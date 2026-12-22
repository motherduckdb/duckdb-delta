#include "delta_http_engine.hpp"

#include "duckdb/common/http_util.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_file_opener.hpp"

//! Defined in rust/delta_kernel_http
extern "C" {
struct DeltaEngineOption {
	const char *key;
	const char *value;
};
struct DeltaHTTPHeader {
	const char *name;
	const char *value;
};
struct DeltaHTTPRequest {
	const char *method;
	const char *url;
	const DeltaHTTPHeader *headers;
	size_t header_count;
	const uint8_t *body;
	size_t body_size;
};
struct DeltaHTTPResponse;
struct DeltaHTTPContext {
	void *context;
	void (*send)(void *context, const DeltaHTTPRequest *request, DeltaHTTPResponse *response);
	void (*free)(void *context);
};
void delta_http_set_response(DeltaHTTPResponse *response, uint16_t status, const uint8_t *body, size_t size);
void delta_http_add_header(DeltaHTTPResponse *response, const char *name, const char *value);
void delta_http_set_error(DeltaHTTPResponse *response, const char *error);
bool delta_http_engine(const char *path, const DeltaEngineOption *options, size_t option_count, DeltaHTTPContext http,
                       ffi::AllocateErrorFn allocate_error, ffi::SharedExternEngine **engine, char *error,
                       size_t error_capacity);
}

namespace duckdb {

namespace {

//! Hides the database, so that the HTTPUtil doesn't look for http secrets: the kernel adds the credentials of the
//! table's own secret to its requests.
class SettingsOnlyOpener : public DatabaseFileOpener {
public:
	explicit SettingsOnlyOpener(DatabaseInstance &db) : DatabaseFileOpener(db), http_util(HTTPUtil::Get(db)) {
	}

	optional_ptr<DatabaseInstance> TryGetDatabase() override {
		return nullptr;
	}
	HTTPUtil &GetHTTPUtil() override {
		return http_util;
	}

private:
	HTTPUtil &http_util;
};

struct HTTPConnection {
	unique_ptr<HTTPParams> params;
	uint64_t retries;
	unique_ptr<HTTPClient> client;
};

class KernelHTTPClient {
public:
	explicit KernelHTTPClient(DatabaseInstance &db_p) : db(db_p.shared_from_this()) {
	}

	unique_ptr<HTTPResponse> Send(const DeltaHTTPRequest &request) {
		// The kernel's threads can outlive the query, and with it the database
		auto locked_db = db.lock();
		if (!locked_db) {
			throw IOException("The database was closed");
		}
		const string url = request.url;
		string path, host;
		HTTPUtil::DecomposeURL(url, path, host);

		auto connection = Acquire(*locked_db, host);
		auto response = Send(*connection, request, url);
		if (!response->HasRequestError()) {
			lock_guard<mutex> guard(lock);
			idle[host].push_back(std::move(connection));
		}
		return response;
	}

private:
	unique_ptr<HTTPConnection> Acquire(DatabaseInstance &db, const string &host) {
		{
			lock_guard<mutex> guard(lock);
			auto &connections = idle[host];
			if (!connections.empty()) {
				auto connection = std::move(connections.back());
				connections.pop_back();
				return connection;
			}
		}
		SettingsOnlyOpener opener(db);
		FileOpenerInfo info(host);
		auto connection = make_uniq<HTTPConnection>();
		connection->params = opener.GetHTTPUtil().InitializeParameters(&opener, &info);
		connection->retries = connection->params->retries;
		return connection;
	}

	static unique_ptr<HTTPResponse> Send(HTTPConnection &connection, const DeltaHTTPRequest &request,
	                                     const string &url) {
		auto &params = *connection.params;
		const string method = request.method;
		const bool is_read = method == "GET" || method == "HEAD";
		// A write whose response got lost may have succeeded. Sending a commit again would then report a conflict with
		// itself, so the kernel decides about those.
		params.retries = is_read ? connection.retries : 0;

		HTTPHeaders headers;
		for (idx_t i = 0; i < request.header_count; i++) {
			auto &header = request.headers[i];
			// The client sets it itself
			if (!StringUtil::CIEquals(header.name, "content-length")) {
				headers.Insert(header.name, header.value);
			}
		}

		const auto send = [&](BaseRequest &info) {
			info.try_request = true;
			return params.http_util.Request(info, connection.client);
		};
		if (method == "GET") {
			GetRequestInfo info(url, headers, params, nullptr, nullptr);
			return send(info);
		}
		if (method == "HEAD") {
			HeadRequestInfo info(url, headers, params);
			return send(info);
		}
		if (method == "DELETE") {
			DeleteRequestInfo info(url, headers, params);
			return send(info);
		}
		if (method != "PUT" && method != "POST") {
			throw NotImplementedException("HTTP method %s is not supported", method);
		}
		if (!headers.HasHeader("Content-Type")) {
			// Keeps the client from adding a default one, which Azure's request signature would have to include
			headers.Insert("Content-Type", "");
		}
		if (method == "PUT") {
			PutRequestInfo info(url, headers, params, request.body, request.body_size, "");
			return send(info);
		}
		PostRequestInfo info(url, headers, params, request.body, request.body_size);
		return send(info);
	}

private:
	weak_ptr<DatabaseInstance> db;
	mutex lock;
	unordered_map<string, vector<unique_ptr<HTTPConnection>>> idle;
};

void SendRequest(void *context, const DeltaHTTPRequest *request, DeltaHTTPResponse *response) {
	try {
		auto result = static_cast<KernelHTTPClient *>(context)->Send(*request);
		if (result->HasRequestError()) {
			delta_http_set_error(response, result->GetRequestError().c_str());
			return;
		}
		delta_http_set_response(response, static_cast<uint16_t>(result->status), const_data_ptr_cast(result->body.data()),
		                        result->body.size());
		for (auto &header : result->headers) {
			delta_http_add_header(response, header.first.c_str(), header.second.c_str());
		}
	} catch (std::exception &ex) {
		// An exception must not cross into Rust
		delta_http_set_error(response, ErrorData(ex).RawMessage().c_str());
	} catch (...) {
		delta_http_set_error(response, "Unknown error");
	}
}

void FreeClient(void *context) {
	delete static_cast<KernelHTTPClient *>(context);
}

} // namespace

ffi::SharedExternEngine *BuildHTTPUtilEngine(DatabaseInstance &db, const DeltaEngineConfig &config) {
	vector<DeltaEngineOption> options;
	for (auto &option : config.options) {
		options.push_back({option.first.c_str(), option.second.c_str()});
	}
	auto client = make_uniq<KernelHTTPClient>(db);
	ffi::SharedExternEngine *engine;
	char error[1024];
	if (!delta_http_engine(config.url.c_str(), options.data(), options.size(),
	                       {client.release(), SendRequest, FreeClient}, DuckDBEngineError::AllocateError, &engine, error,
	                       sizeof(error))) {
		throw IOException("Failed to set up the object store for '%s': %s", config.url, error);
	}
	return engine;
}

} // namespace duckdb
