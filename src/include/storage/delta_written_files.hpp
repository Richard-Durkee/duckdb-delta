#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;
struct DeltaDataFile;

//! With delta_store_written_files, the data files an INSERT, CREATE TABLE AS or COPY into a Delta table wrote are
//! added to the temporary table delta_written_files
struct DeltaWrittenFiles {
	static constexpr const char *SETTING = "delta_store_written_files";
	static constexpr const char *TABLE = "delta_written_files";

	static bool IsEnabled(ClientContext &context);
	static void Append(ClientContext &context, const string &table, const vector<DeltaDataFile> &files);
};

} // namespace duckdb
