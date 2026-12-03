#ifndef MIDDLMAN_LITE_H
#define MIDDLMAN_LITE_H
#include "DAQInterface.h"
#include "zmq.hpp"
#include <pqxx/pqxx>
#include <systemd/sd-journal.h>
#include <mutex>

using namespace ToolFramework;

const size_t MAX_DECOMPRESSED_SIZE = 10485760; // 10MB

// ==================================
// Supporting classes
// ----------------------------------

enum class RecordAction { Check, Insert };

class Record {
	public:
	Record(std::string ijson, std::string itype);
	~Record();
	
	std::string type;
	std::string json;
	std::chrono::time_point<std::chrono::steady_clock> timestamp;
	bool saved;
	bool compressed;
	
};

// TODO finish this list
// apparently this is an x-macro - c++ really needs a better way to do this
#define LIST(X) \
X(NoError)             \
X(Unspecified)         \
X(PollFail)            \
X(PollInterrupt)       \
X(ContextTerm)         \
X(PollThrowZmq)        \
X(PollThrowStd)        \
X(PollThrowGen)        \
X(RecvFail)            \
X(ReceiveInterrupt)    \
X(TooManyParts)        \
X(ReceiveThrowZmq)     \
X(ReceiveThrowStd)     \
X(ReceiveThrowGen)     \
X(NoMessage)           \
X(NewTransaction)      \
X(DBTestConnectionErr) \
X(DBConnectionErr)     \
X(DBInsertError)       \
X(BatchSizeMismatch)   \
X(DecompressError)     \
X(DatabaseDown)        \
X(WriteToFileErr)      \
X(FileOpenError)       \
X(Fatal)               \
X(Retry)

#define Q(x) #x,
#define U(x) x,
enum class ErrEnum { LIST(U) };
const std::vector<std::string> error_types = { LIST(Q) };

class Error : public std::runtime_error {
	public:
	ErrEnum etype;
	int errnum;
	std::string errmsg;
	Error(ErrEnum itype, int ierrnum=0, std::string ierrmsg="") : std::runtime_error(ierrmsg), etype(itype), errnum(ierrnum), errmsg(std::move(ierrmsg)) {}
	Error(std::string ierrmsg="") : std::runtime_error(ierrmsg), errmsg(std::move(ierrmsg)), etype(ErrEnum::Unspecified){}
	const char* what() const noexcept override { return errmsg.c_str(); }
};

// ==================================
// Thread argument classes
// ----------------------------------

class MiddlemanLite;
class ReceiverArgs : public Thread_args {
	public:
	MiddlemanLite* mm_lite=nullptr;
	DAQInterface* daq_inter=nullptr;
	std::string m_name;
	zmq::message_t parts[4];
	std::vector<Record> records;
	std::mutex records_mtx;
};

class DBEntryArgs : public Thread_args {
	public:
	MiddlemanLite* mm_lite=nullptr;
	DAQInterface* daq_inter=nullptr;
	std::vector<Record>* rcv_records=nullptr;
	std::mutex* rcv_records_mtx=nullptr;
	std::vector<Record> records;
	std::timed_mutex thread_mtx;
	std::chrono::milliseconds insert_period;
	std::chrono::seconds insert_delay;
	std::chrono::time_point<std::chrono::steady_clock> last_run;
	std::chrono::seconds max_record_age;
	ZSTD_DCtx* zstd_dctx=nullptr;
	ZSTD_DDict* zstd_ddict=nullptr;
	
};

class UpdateConnectionsArgs : public Thread_args {
	public:
	MiddlemanLite* mm_lite=nullptr;
	DAQUtilities* daq_utils=nullptr;
	std::string remote_port_name = "db_write";
	std::string service_name = ""; // connect to all clients advertising a db_write port
	std::map<std::string,Store*>* connections=nullptr;
	std::mutex* connections_mtx=nullptr;
	std::chrono::time_point<std::chrono::steady_clock> last_run;
	std::chrono::milliseconds update_period;
	std::timed_mutex thread_mtx;
};

// ==================================
// Main class
// ----------------------------------

class MiddlemanLite {
	public:
	MiddlemanLite();
	~MiddlemanLite();
	
	void Initialise(Store& m_variables);
	bool CheckRunning();
	void SendMonitoring();
	void Finalise();
	std::timed_mutex main_mtx;
	
	//private:
	void Configure(Store& m_variables);
	void ConstructDAQInterface();
	void InitZmq();
	void InitZmqSocket();
	void InitZstd();
	void ConnectToDB();
	Error OpenBackupFile();
	void CreateSlowControls();
	void StartThreads();
	void Log(const std::string& msg, int level); // level is syslog level: LOG_ERR, LOG_WARNING, ...
	Error HandleError(const Error& err); // function to try to recover from errors
	static void UpdateConnectionsThread(Thread_args* ars);
	static void ReceiveThread(Thread_args* args);
	static Error ReceiveMessage(ReceiverArgs* m_args);
	static void DBEntryThread(Thread_args* args);
	static Error ProcessRecord(MiddlemanLite* mm_lite, RecordAction action, Record& record, bool* exists=nullptr);
	static Error ProcessRecordBatch(MiddlemanLite* mm_lite, RecordAction action, std::string& batch_json, std::vector<Record*>* batch=nullptr);
	Error ProcesRecordsOneByOne(MiddlemanLite* mm_lite, std::vector<Record*>& batch);
	Error CheckAndInsertOneRecord(MiddlemanLite* mm_lite, Record& record);
	static Error WriteBatchToFile(MiddlemanLite* mm_lite, std::vector<Record*>& batch);
	static Error WriteRecordToFile(MiddlemanLite* mm_lite, Record& record);
	void FlushRecordsToFile();
	static Error TestDBConnection(MiddlemanLite* mm_lite);
	
	// slow control funcs
	std::string ClearClients(const char*);
	std::string DisconnectAllClients(const char*);
	std::string DisconnectClient(const char* client);
	
	DAQInterface* daq_inter=nullptr;
	DAQUtilities* daq_utils=nullptr;
	std::map<std::string,Store*> connections;
	std::mutex connections_mtx;
	std::atomic<bool> new_clients=false;
	
	zmq::context_t* ctx=nullptr;
	zmq::socket_t* socket=nullptr;
	zmq::pollitem_t poll;
	std::mutex socket_mtx;
	
	ZSTD_DCtx* zstd_dctx=nullptr;
	ZSTD_DDict* zstd_ddict=nullptr;
	//ZSTD_CCtx* zstd_cctx=nullptr;
	//ZSTD_CDict* zstd_cdict=nullptr;
	std::string zstd_dict_file;
	
	std::string pqxx_connection_string;
	pqxx::connection* conn=nullptr;
	
	UpdateConnectionsArgs conn_args;
	ReceiverArgs rcv_args;
	DBEntryArgs db_args;
	
	Store monitoring_vars;
	std::vector<size_t> error_counts;
	
	std::string interface_configfile;
	std::ofstream backup_file;
	std::string backup_file_path;
	std::string fallback_file_path;
	int m_verbose;
	int poll_timeout_ms;
	int rcv_timeout_ms;
	int rcv_hwm;
	int conns_backlog;
	int insert_period_ms;
	int insert_delay_s;
	int max_record_age_s;
	int monitoring_period_ms;
	std::string m_name;
	
};

#endif
