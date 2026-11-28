#ifndef MIDDLMAN_LITE_H
#define MIDDLMAN_LITE_H
#include "DAQInterface.h"
#include "zmq.hpp"
#include <pqxx/pqxx>
#include <systemd/sd-journal.h>
#include <mutex>

using namespace ToolFramework;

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
	bool saved;
	bool compressed;
	
};

// TODO finish this list
enum class ErrEnum { NoError, Unspecified, PollFail, PollInterrupt, ContextTerm, PollThrowZmq, PollThrowStd, PollThrowGen, RecvFail, ReceiveInterrupt, TooManyParts, ReceiveThrowZmq, ReceiveThrowStd, ReceiveThrowGen, NoMessage, NewTransaction, DBConnectionErr, DBInsertError, DecompressError };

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
	std::chrono::time_point<std::chrono::steady_clock> last_update;
	std::chrono::milliseconds update_period;
	ZSTD_DCtx* zstd_dctx=nullptr;
	
};

class UpdateConnectionsArgs : public Thread_args {
	public:
	MiddlemanLite* mm_lite=nullptr;
	DAQUtilities* daq_utils=nullptr;
	std::string remote_port_name = "db_write";
	std::string service_name = ""; // connect to all clients advertising a db_write port
	std::map<std::string,Store*>* connections=nullptr;
	std::mutex* connections_mtx=nullptr;
	std::chrono::time_point<std::chrono::steady_clock> last_update;
	std::chrono::milliseconds update_period;
	std::timed_mutex thread_mtx;
};

// ==================================
// Main class
// ----------------------------------

class MiddlemanLite {
	public:
	MiddlemanLite(DAQInterface* DAQ_inter);
	~MiddlemanLite();
	
	void Initialise(Store& m_variables);
	bool ThreadsRunning();
	void SendMonitoring();
	void Finalise();
	std::timed_mutex main_mtx;
	
	private:
	void Configure(Store& m_variables);
	void InitZmq();
	void InitZmqSocket();
	void ConnectToDB();
	void OpenBackupFile();
	void CreateSlowControls();
	void StartThreads();
	void Log(const std::string& msg, int level); // level is syslog level: LOG_ERR, LOG_WARNING, ...
	bool HandleError(Error& err); // function to try to recover from errors
	static void UpdateConnectionsThread(Thread_args* ars);
	static void ReceiveThread(Thread_args* args);
	static Error ReceiveMessage(ReceiverArgs* m_args);
	static void DBEntryThread(Thread_args* args);
	static Error ProcessRecord(DBEntryArgs* m_args, RecordAction action, Record& record, bool* exists=nullptr);
	void FlushRecordsToFile();
	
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
	ZSTD_CCtx* zstd_cctx=nullptr; // don't think we need one of these...
	ZSTD_CDict* zstd_cdict=nullptr;
	std::string zstd_dict_file;
	
	std::string pqxx_connection_string;
	pqxx::connection* conn=nullptr;
	
	UpdateConnectionsArgs conn_args;
	ReceiverArgs rcv_args;
	DBEntryArgs db_args;
	
	Store monitoring_vars;
	
	std::ofstream backup_file;
	std::string backup_file_path;
	std::string fallback_file_path;
	int m_verbose;
	int poll_timeout_ms;
	int rcv_timeout_ms;
	int rcv_hwm;
	int conns_backlog;
	int monitoring_period_ms;
	std::string m_name;
	
};

#endif
