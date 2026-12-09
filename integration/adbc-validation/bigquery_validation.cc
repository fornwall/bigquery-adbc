// Apache Arrow ADBC's canonical C++ validation suite, adapted to the
// BigQuery ADBC driver and loaded through the ADBC driver manager.

#include <arrow-adbc/adbc.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <iterator>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "validation/adbc_validation.h"
#include "validation/adbc_validation_util.h"

namespace {

// A changed count fails, so that a new Arrow ADBC release gets a review of what
// it tests.
constexpr int kTestCount = 100;

// The tests that must skip. Any other skip fails the run, as does one of these
// that stops skipping.
constexpr std::string_view kExpectedSkips[] = {
    // BigQuery has no UInt64 type.
    "BigQueryStatementTest.SqlIngestUInt64",
    // Bulk ingest cannot create BigQuery temporary tables.
    "BigQueryStatementTest.SqlIngestTemporary",
    "BigQueryStatementTest.SqlIngestTemporaryAppend",
    "BigQueryStatementTest.SqlIngestTemporaryReplace",
    "BigQueryStatementTest.SqlIngestTemporaryExclusive",
    // BigQuery enforces no primary key and has no auto-increment column.
    "BigQueryStatementTest.SqlIngestPrimaryKey",
    // See ddl_implicit_commit_txn. SqlQueryInsertRollback covers DML.
    "BigQueryStatementTest.Transactions",
};

volatile std::sig_atomic_t g_interrupted = 0;

std::string RequiredEnv(const char* name) {
  const char* value = std::getenv(name);
  if (value == nullptr || *value == '\0') {
    std::cerr << name << " must be set\n";
    std::exit(2);
  }
  return value;
}

const std::string& Project() {
  static const std::string project =
      RequiredEnv("BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT");
  return project;
}

std::string QuoteIdentifier(std::string_view name) {
  std::string quoted("`");
  for (char character : name) {
    if (character == '`') quoted.push_back('`');
    quoted.push_back(character);
  }
  quoted.push_back('`');
  return quoted;
}

AdbcStatusCode SetDriverOptions(struct AdbcDatabase* database,
                                struct AdbcError* error) {
  static const std::string library = RequiredEnv("BIGQUERY_ADBC_LIBRARY");
  RAISE_ADBC(AdbcDatabaseSetOption(database, "driver", library.c_str(), error));
  RAISE_ADBC(AdbcDatabaseSetOption(database, "entrypoint",
                                   "AdbcDriverBigqueryInit", error));
  return AdbcDatabaseSetOption(database, "bigquery.project_id",
                               Project().c_str(), error);
}

AdbcStatusCode RunIgnoringResult(struct AdbcConnection* connection,
                                 const std::string& sql,
                                 struct AdbcError* error) {
  adbc_validation::Handle<struct AdbcStatement> statement;
  RAISE_ADBC(AdbcStatementNew(connection, &statement.value, error));
  RAISE_ADBC(AdbcStatementSetSqlQuery(&statement.value, sql.c_str(), error));
  RAISE_ADBC(
      AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, error));
  return AdbcStatementRelease(&statement.value, error);
}

// Runs a statement on a connection of its own, without a default dataset.
AdbcStatusCode RunAlone(const std::string& sql, struct AdbcError* error) {
  adbc_validation::Handle<struct AdbcDatabase> database;
  adbc_validation::Handle<struct AdbcConnection> connection;
  RAISE_ADBC(AdbcDatabaseNew(&database.value, error));
  RAISE_ADBC(SetDriverOptions(&database.value, error));
  RAISE_ADBC(AdbcDatabaseInit(&database.value, error));
  RAISE_ADBC(AdbcConnectionNew(&connection.value, error));
  RAISE_ADBC(AdbcConnectionInit(&connection.value, &database.value, error));
  RAISE_ADBC(RunIgnoringResult(&connection.value, sql, error));
  RAISE_ADBC(AdbcConnectionRelease(&connection.value, error));
  return AdbcDatabaseRelease(&database.value, error);
}

// A dataset that one test owns, so that the table names tests share never meet.
class Dataset {
 public:
  explicit Dataset(std::string name) : name_(std::move(name)) {}
  Dataset(const Dataset&) = delete;
  Dataset& operator=(const Dataset&) = delete;

  ~Dataset() {
    if (!owned_) return;
    struct AdbcError error{};
    EXPECT_THAT(
        RunAlone("DROP SCHEMA IF EXISTS " + Path() + " CASCADE", &error),
        adbc_validation::IsOkStatus(&error))
        << "leaked dataset " << name_;
  }

  AdbcStatusCode Create(struct AdbcError* error) {
    // A CREATE that fails on the client can still land in BigQuery.
    owned_ = true;
    // If the process is killed, its tables expire.
    return RunAlone("CREATE SCHEMA " + Path() +
                        " OPTIONS (default_table_expiration_days = 1)",
                    error);
  }

  const std::string& name() const { return name_; }

 private:
  std::string Path() const { return QuoteIdentifier(Project() + "." + name_); }

  std::string name_;
  bool owned_ = false;
};

std::string NewDatasetName() {
  static const std::string run =
      "bigquery_adbc_validation_" +
      std::to_string(std::chrono::duration_cast<std::chrono::seconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count()) +
      "_" + std::to_string(std::random_device{}());
  static int count = 0;
  return run + "_" + std::to_string(++count);
}

class BigQueryQuirks : public adbc_validation::DriverQuirks {
 public:
  AdbcStatusCode CreateDataset(struct AdbcError* error) {
    return primary_.Create(error);
  }

  AdbcStatusCode SetupDatabase(struct AdbcDatabase* database,
                               struct AdbcError* error) const override {
    RAISE_ADBC(SetDriverOptions(database, error));
    return AdbcDatabaseSetOption(database, "bigquery.dataset_id",
                                 primary_.name().c_str(), error);
  }

  AdbcStatusCode DropTable(struct AdbcConnection* connection,
                           const std::string& name,
                           struct AdbcError* error) const override {
    return DropTable(connection, name, primary_.name(), error);
  }

  AdbcStatusCode DropTable(struct AdbcConnection* connection,
                           const std::string& name,
                           const std::string& db_schema,
                           struct AdbcError* error) const override {
    return RunIgnoringResult(
        connection, "DROP TABLE IF EXISTS " + QualifiedTable(name, db_schema),
        error);
  }

  AdbcStatusCode EnsureDbSchema(struct AdbcConnection*, const std::string& name,
                                struct AdbcError* error) const override {
    return name == secondary_.name() ? secondary_.Create(error)
                                     : ADBC_STATUS_INVALID_ARGUMENT;
  }

  std::optional<std::string> PrimaryKeyTableDdl(
      std::string_view name) const override {
    return "CREATE TABLE " + QualifiedTable(name, primary_.name()) +
           " (id INT64, PRIMARY KEY (id) NOT ENFORCED)";
  }

  std::optional<std::string> PrimaryKeyIngestTableDdl(
      std::string_view) const override {
    return std::nullopt;
  }

  std::optional<std::string> CompositePrimaryKeyTableDdl(
      std::string_view name) const override {
    return "CREATE TABLE " + QualifiedTable(name, primary_.name()) +
           " (id_primary_col1 INT64, id_primary_col2 INT64, "
           "PRIMARY KEY (id_primary_col1, id_primary_col2) NOT ENFORCED)";
  }

  std::optional<std::string> ForeignKeyChildTableDdl(
      std::string_view child_name, std::string_view parent_name_1,
      std::string_view parent_name_2) const override {
    return "CREATE TABLE " + QualifiedTable(child_name, primary_.name()) +
           " (id_child_col1 INT64, id_child_col2 INT64, id_child_col3 INT64, "
           "PRIMARY KEY (id_child_col1) NOT ENFORCED, "
           "FOREIGN KEY (id_child_col3) REFERENCES " +
           QualifiedTable(parent_name_1, primary_.name()) +
           " (id) NOT ENFORCED, "
           "FOREIGN KEY (id_child_col1, id_child_col2) REFERENCES " +
           QualifiedTable(parent_name_2, primary_.name()) +
           " (id_primary_col1, id_primary_col2) NOT ENFORCED)";
  }

  std::string BindParameter(int) const override { return "?"; }

  std::string QuoteIdentifier(std::string_view name) const override {
    return ::QuoteIdentifier(name);
  }

  std::string RewriteSql(std::string_view query_id,
                         std::string default_sql) const override {
    struct Rewrite {
      std::string_view expected_default;
      std::string_view sql;
    };
    static const std::unordered_map<std::string_view, Rewrite> kRewrites = {
        {"StatementTest::TestSqlQueryFloats::cast-1.5-as-float",
         {"SELECT CAST(1.5 AS FLOAT)", "SELECT CAST(1.5 AS FLOAT64)"}},
        {"StatementTest::TestSqlSchemaFloats::cast-1.5-as-float",
         {"SELECT CAST(1.5 AS FLOAT)", "SELECT CAST(1.5 AS FLOAT64)"}},
        {"StatementTest::TestSqlIngestInterval::select-bulk-ingest",
         {"SELECT * FROM `bulk_ingest` ORDER BY `col` ASC NULLS FIRST",
          "SELECT * FROM `bulk_ingest` ORDER BY `col` ASC"}},
        {"StatementTest::TestSqlIngestMultipleConnections::select-bulk-ingest",
         {"SELECT * FROM `bulk_ingest` ORDER BY `int64s` DESC NULLS LAST",
          "SELECT * FROM `bulk_ingest` ORDER BY `int64s` DESC"}},
        {"StatementTest::TestSqlIngestAppend::select-bulk-ingest",
         {"SELECT * FROM `bulk_ingest`",
          "SELECT * FROM `bulk_ingest` ORDER BY `int64s` DESC"}},
        {"StatementTest::TestSqlIngestSample::select-bulk-ingest",
         {"SELECT * FROM `bulk_ingest` ORDER BY int64s ASC NULLS FIRST",
          "SELECT * FROM `bulk_ingest` ORDER BY int64s ASC"}},
        {"StatementTest::TestSqlPrepareSelectParams::select-params",
         {"SELECT ?, ?", "SELECT CAST(? AS INT64), CAST(? AS STRING)"}},
        {"StatementTest::TestSqlPrepareUpdate::select-bulk-ingest",
         {"SELECT * FROM `bulk_ingest` ORDER BY `int64s` ASC NULLS FIRST",
          "SELECT * FROM `bulk_ingest` ORDER BY `int64s` ASC"}},
        {"StatementTest::TestSqlPrepareUpdateStream::select-bulk-ingest",
         {"SELECT * FROM `bulk_ingest` ORDER BY `ints` ASC NULLS FIRST",
          "SELECT * FROM `bulk_ingest` ORDER BY `ints` ASC"}},
        {"StatementTest::TestSqlBind::create-table-bindtest",
         {"CREATE TABLE bindtest (col1 INTEGER, col2 TEXT)",
          "CREATE TABLE bindtest (col1 INT64, col2 STRING)"}},
        {"StatementTest::TestSqlBind::select-bindtest",
         {"SELECT * FROM bindtest ORDER BY col1 ASC NULLS FIRST",
          "SELECT * FROM bindtest ORDER BY col1 ASC"}},
        {"StatementTest::TestSqlQueryEmpty::create-table-queryempty",
         {"CREATE TABLE queryempty (FOO INT)",
          "CREATE TABLE queryempty (FOO INT64)"}},
        {"StatementTest::TestSqlQueryInsertRollback::create-table-rollbacktest",
         {"CREATE TABLE `rollbacktest` (a INT)",
          "CREATE TEMP TABLE `rollbacktest` (a INT64)"}},
        {"StatementTest::TestSqlQueryRowsAffectedDelete::create-table-delete-"
         "test",
         {"CREATE TABLE `delete_test` (foo INT)",
          "CREATE TABLE `delete_test` (foo INT64)"}},
        {"StatementTest::TestSqlQueryRowsAffectedDeleteStream::create-table-"
         "delete-test",
         {"CREATE TABLE `delete_test` (foo INT)",
          "CREATE TABLE `delete_test` (foo INT64)"}},
    };

    constexpr std::string_view kIngestTypePrefix =
        "StatementTest::TestSqlIngestType::select-bulk-ingest::";
    if (query_id.starts_with(kIngestTypePrefix)) {
      EXPECT_EQ(default_sql,
                "SELECT * FROM `bulk_ingest` ORDER BY `col` ASC NULLS FIRST")
          << "upstream default SQL for " << query_id << " changed";
      if (query_id.substr(kIngestTypePrefix.size()) == "list") {
        return "SELECT * FROM `bulk_ingest` ORDER BY `col`[SAFE_OFFSET(0)] ASC";
      }
      return "SELECT * FROM `bulk_ingest` ORDER BY `col` ASC";
    }

    if (query_id ==
        "StatementTest::TestSqlIngestTemporalType::select-bulk-ingest") {
      constexpr std::string_view kPrefix = "SELECT * FROM `bulk_ingest_";
      constexpr std::string_view kSuffix = "` ORDER BY `col` ASC NULLS FIRST";
      if (!default_sql.starts_with(kPrefix) ||
          !default_sql.ends_with(kSuffix)) {
        ADD_FAILURE() << "upstream default SQL for " << query_id
                      << " changed: " << default_sql;
        return default_sql;
      }
      default_sql.erase(default_sql.size() -
                        std::string_view(" NULLS FIRST").size());
      return default_sql;
    }

    const auto rewrite = kRewrites.find(query_id);
    if (rewrite == kRewrites.end()) return default_sql;
    EXPECT_EQ(default_sql, rewrite->second.expected_default)
        << "upstream default SQL for " << query_id << " changed";
    return std::string(rewrite->second.sql);
  }

  ArrowType IngestSelectRoundTripType(ArrowType ingest_type) const override {
    switch (ingest_type) {
      case NANOARROW_TYPE_INT8:
      case NANOARROW_TYPE_INT16:
      case NANOARROW_TYPE_INT32:
      case NANOARROW_TYPE_UINT8:
      case NANOARROW_TYPE_UINT16:
      case NANOARROW_TYPE_UINT32:
        return NANOARROW_TYPE_INT64;
      case NANOARROW_TYPE_HALF_FLOAT:
      case NANOARROW_TYPE_FLOAT:
        return NANOARROW_TYPE_DOUBLE;
      case NANOARROW_TYPE_LARGE_STRING:
      case NANOARROW_TYPE_STRING_VIEW:
        return NANOARROW_TYPE_STRING;
      case NANOARROW_TYPE_LARGE_BINARY:
      case NANOARROW_TYPE_BINARY_VIEW:
      case NANOARROW_TYPE_FIXED_SIZE_BINARY:
        return NANOARROW_TYPE_BINARY;
      case NANOARROW_TYPE_INTERVAL_MONTHS:
      case NANOARROW_TYPE_INTERVAL_DAY_TIME:
      case NANOARROW_TYPE_DURATION:
        return NANOARROW_TYPE_INTERVAL_MONTH_DAY_NANO;
      default:
        return ingest_type;
    }
  }

  // The temporal tests ingest -42, 0 and 42 in each unit, but BigQuery stores
  // microseconds, so the nanosecond tests ingest 42000.
  int64_t IngestTemporalValueMultiplier(
      ArrowType type, enum ArrowTimeUnit unit) const override {
    if (unit == NANOARROW_TIME_UNIT_NANO &&
        (type == NANOARROW_TYPE_DURATION || type == NANOARROW_TYPE_TIMESTAMP)) {
      return 1'000;
    }
    return 1;
  }

  // BigQuery stores a null ARRAY as an empty one.
  bool ingest_null_lists_as_empty() const override { return true; }

  bool supports_bulk_ingest(const char* mode) const override {
    return std::strcmp(mode, ADBC_INGEST_OPTION_MODE_APPEND) == 0 ||
           std::strcmp(mode, ADBC_INGEST_OPTION_MODE_CREATE) == 0 ||
           std::strcmp(mode, ADBC_INGEST_OPTION_MODE_CREATE_APPEND) == 0 ||
           std::strcmp(mode, ADBC_INGEST_OPTION_MODE_REPLACE) == 0;
  }

  bool supports_bulk_ingest_catalog() const override { return true; }
  bool supports_bulk_ingest_db_schema() const override { return true; }
  bool supports_cancel() const override { return true; }
  bool supports_concurrent_statements() const override { return true; }
  bool supports_execute_schema() const override { return true; }
  bool supports_partitioned_data() const override { return true; }
  bool supports_transactions() const override { return true; }
  // The canonical Transactions case requires CREATE TABLE to roll back.
  // BigQuery rejects permanent-table DDL in transactions, and a temporary
  // table survives rollback, so neither can satisfy that assertion.
  bool ddl_implicit_commit_txn() const override { return true; }
  bool supports_get_sql_info() const override { return true; }
  bool supports_get_objects() const override { return true; }
  bool supports_metadata_current_catalog() const override { return true; }
  bool supports_metadata_current_db_schema() const override { return true; }
  bool supports_dynamic_parameter_binding() const override { return true; }
  bool supports_rows_affected() const override { return true; }
  bool supports_statistics() const override { return true; }
  bool supports_error_on_incompatible_schema() const override { return true; }
  bool supports_ingest_view_types() const override { return true; }

  std::optional<adbc_validation::SqlInfoValue> supports_get_sql_info(
      uint32_t info_code) const override {
    switch (info_code) {
      case ADBC_INFO_DRIVER_NAME:
        return std::string("bigquery-adbc");
      case ADBC_INFO_DRIVER_VERSION:
        return std::string(BIGQUERY_DRIVER_VERSION);
      case ADBC_INFO_DRIVER_ADBC_VERSION:
        return static_cast<int64_t>(ADBC_VERSION_1_1_0);
      case ADBC_INFO_VENDOR_NAME:
        return std::string("Google BigQuery");
      case ADBC_INFO_VENDOR_VERSION:
        return std::string(BIGQUERY_VENDOR_VERSION);
      default:
        return std::nullopt;
    }
  }

  std::string catalog() const override { return Project(); }
  std::string db_schema() const override { return primary_.name(); }
  std::string secondary_db_schema() const override { return secondary_.name(); }

 private:
  static std::string QualifiedTable(std::string_view name,
                                    const std::string& db_schema) {
    return ::QuoteIdentifier(Project() + "." + db_schema + "." +
                             std::string(name));
  }

  Dataset primary_{NewDatasetName()};
  // Created for the one test that asks for it.
  mutable Dataset secondary_{primary_.name() + "_secondary"};
};

// Upstream fixtures are mixins that need GoogleTest's hooks and the quirks.
template <typename Fixture>
class BigQueryTest : public ::testing::Test, public Fixture {
 public:
  const adbc_validation::DriverQuirks* quirks() const override {
    return &quirks_;
  }
  // GoogleTest does not run a test whose constructor fails.
  BigQueryTest() { CreateDataset(); }
  void SetUp() override { ASSERT_NO_FATAL_FAILURE(this->SetUpTest()); }
  void TearDown() override { ASSERT_NO_FATAL_FAILURE(this->TearDownTest()); }

 private:
  void CreateDataset() {
    if (g_interrupted != 0) {
      std::cerr << "interrupted\n";
      std::exit(1);
    }
    struct AdbcError error{};
    ASSERT_THAT(quirks_.CreateDataset(&error),
                adbc_validation::IsOkStatus(&error));
  }

  BigQueryQuirks quirks_;
};

using BigQueryDatabaseTest = BigQueryTest<adbc_validation::DatabaseTest>;
ADBCV_TEST_DATABASE(BigQueryDatabaseTest)

using BigQueryConnectionTest = BigQueryTest<adbc_validation::ConnectionTest>;
ADBCV_TEST_CONNECTION(BigQueryConnectionTest)

class BigQueryStatementTest
    : public BigQueryTest<adbc_validation::StatementTest> {
 public:
  // BigQuery has only signed INT64; the driver rejects a UInt64 ingest schema
  // with NOT_IMPLEMENTED. Hiding the base method opts out of one canonical
  // case, as upstream's own drivers do.
  void TestSqlIngestUInt64() { GTEST_SKIP() << "BigQuery has no UInt64 type"; }

 protected:
  // DURATION reads back as a month-day-nano INTERVAL, TIMESTAMP in
  // microseconds.
  void ValidateIngestedTemporalData(struct ArrowArrayView* values,
                                    ArrowType type, enum ArrowTimeUnit unit,
                                    const char*) override {
    int64_t nanoseconds_per_unit = 1;
    switch (unit) {
      case NANOARROW_TIME_UNIT_SECOND:
        nanoseconds_per_unit = 1'000'000'000;
        break;
      case NANOARROW_TIME_UNIT_MILLI:
        nanoseconds_per_unit = 1'000'000;
        break;
      case NANOARROW_TIME_UNIT_MICRO:
        nanoseconds_per_unit = 1'000;
        break;
      case NANOARROW_TIME_UNIT_NANO:
        break;
    }
    const int64_t nanoseconds =
        42 * quirks()->IngestTemporalValueMultiplier(type, unit) *
        nanoseconds_per_unit;

    if (type == NANOARROW_TYPE_DURATION) {
      struct ArrowInterval negative;
      struct ArrowInterval zero;
      struct ArrowInterval positive;
      ArrowIntervalInit(&negative, NANOARROW_TYPE_INTERVAL_MONTH_DAY_NANO);
      ArrowIntervalInit(&zero, NANOARROW_TYPE_INTERVAL_MONTH_DAY_NANO);
      ArrowIntervalInit(&positive, NANOARROW_TYPE_INTERVAL_MONTH_DAY_NANO);
      negative.ns = -nanoseconds;
      positive.ns = nanoseconds;
      ASSERT_NO_FATAL_FAILURE(adbc_validation::CompareArray<ArrowInterval*>(
          values, {std::nullopt, &negative, &zero, &positive}));
      return;
    }

    ASSERT_EQ(type, NANOARROW_TYPE_TIMESTAMP);
    ASSERT_EQ(nanoseconds % 1'000, 0);
    const int64_t microseconds = nanoseconds / 1'000;
    ASSERT_NO_FATAL_FAILURE(adbc_validation::CompareArray<int64_t>(
        values, {std::nullopt, -microseconds, 0, microseconds}));
  }
};
ADBCV_TEST_STATEMENT(BigQueryStatementTest)

std::string FullName(const ::testing::TestInfo& test) {
  return std::string(test.test_suite_name()) + "." + test.name();
}

bool MustSkip(const ::testing::TestInfo* test) {
  return std::ranges::find(kExpectedSkips, FullName(*test)) !=
         std::end(kExpectedSkips);
}

std::vector<const ::testing::TestInfo*> AllTests() {
  std::vector<const ::testing::TestInfo*> tests;
  const auto& unit_test = *::testing::UnitTest::GetInstance();
  for (int i = 0; i < unit_test.total_test_suite_count(); ++i) {
    const auto& suite = *unit_test.GetTestSuite(i);
    for (int j = 0; j < suite.total_test_count(); ++j) {
      tests.push_back(suite.GetTestInfo(j));
    }
  }
  return tests;
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  const auto tests = AllTests();
  const auto skips = std::ranges::count_if(tests, MustSkip);
  if (std::ssize(tests) != kTestCount || skips != std::ssize(kExpectedSkips)) {
    std::cerr << "Arrow ADBC changed its tests: found " << tests.size()
              << " instead of " << kTestCount << ", and " << skips << " of "
              << std::size(kExpectedSkips) << " expected skips\n";
    return 1;
  }

  // The run ends after the current test, which drops its datasets. A second
  // signal ends it at once.
  const auto interrupt = [](int signal) {
    g_interrupted = 1;
    std::signal(signal, SIG_DFL);
  };
  std::signal(SIGINT, interrupt);
  std::signal(SIGTERM, interrupt);

  int status = RUN_ALL_TESTS();
  if (status != 0 || GTEST_FLAG_GET(list_tests)) return status;
  if (::testing::UnitTest::GetInstance()->test_to_run_count() == 0) {
    std::cerr << "no test matches the filter\n";
    return 1;
  }
  for (const auto* test : tests) {
    if (test->should_run() && test->result()->Skipped() != MustSkip(test)) {
      std::cerr << FullName(*test) << " should "
                << (MustSkip(test) ? "have" : "not have") << " skipped\n";
      status = 1;
    }
  }
  return status;
}
