#include "MiddlemanLite.h"
#include "DAQUtilities.h"
#include "zstd_helpers.h"
#include <iostream>
#include <thread>

using namespace ToolFramework;

MiddlemanLite::MiddlemanLite(DAQInterface* idaq_inter) : daq_inter(idaq_inter){}
MiddlemanLite::~MiddlemanLite(){};

Record::Record(std::string ijson, std::string itype) : json(std::move(ijson)), type(std::move(itype)), saved(false), compressed(true){}
Record::~Record(){};

void MiddlemanLite::Initialise(Store& m_variables){
	
	Log("Initialising",LOG_INFO);
	
	try {
		
		Log("Configuring",LOG_NOTICE);
		Configure(m_variables);
		
		Log("Creating ZMQ socket",LOG_NOTICE);
		InitZmq();
		
		Log("Creating ZSTD decompression context",LOG_NOTICE);
		zstd_dctx = ZSTD_createDCtx();
		//zstd_cctx = ZSTD_createCCtx();
		//note we can create a CDict even without a dictionary; it just encapsulates the compression level
		//std::string dictBuffer = ReadBinaryFile(zstd_dict_file);
		//zstd_cdict = ZSTD_createCDict(dictBuffer.data(), dictBuffer.size(), compression_level);
		
		Log("Connecting to database",LOG_NOTICE);
		ConnectToDB();
		
		Log("Opening backup file",LOG_NOTICE);
		OpenBackupFile();
		
		Log("Creating slow controls",LOG_NOTICE);
		CreateSlowControls();
		
		Log("Starting threads",LOG_NOTICE);
		StartThreads();
		
		Log("Initialised!",LOG_NOTICE);
		
		daq_inter->SetActive(true);
		main_mtx.lock();
		m_name = daq_inter->GetDeviceName();
		
	} catch(std::exception& e){
		
		Log("Failed to Initialise MiddlemanLite: "+std::string(e.what()), LOG_CRIT);
		
	}
	
	return;
}

void MiddlemanLite::Configure(Store& m_variables){
	
	m_verbose=1;
	backup_file_path="./middleman_lite_records.log";
	fallback_file_path="/tmp/middleman_lite_records.log";
	poll_timeout_ms = 500;
	rcv_timeout_ms = 500;
	rcv_hwm=10000; // FIXME sufficient?
	conns_backlog=1000; // FIXME sufficient?
	monitoring_period_ms = 60000; // too often?
	
	m_variables.Get("verbose",m_verbose);
	m_variables.Get("backup_file_path",backup_file_path);
	m_variables.Get("fallback_file_path",fallback_file_path);
	m_variables.Get("poll_timeout_ms",poll_timeout_ms);
	m_variables.Get("rcv_timeout_ms",rcv_timeout_ms);
	m_variables.Get("rcv_hwm", rcv_hwm); // max num outstanding messages in receive buffer
	m_variables.Get("conns_backlog", conns_backlog); // max num oustanding connection requests
	std::string dbhostname, dbhostaddr, dbname, dbport, dbuser;
	m_variables.Get("db_hostname",dbhostname);
	m_variables.Get("db_hostaddr",dbhostaddr);
	m_variables.Get("db_name",dbname);
	m_variables.Get("db_port",dbport);
	m_variables.Get("db_user",dbuser);
	m_variables.Get("monitoring_period_ms",monitoring_period_ms);
	m_variables.Get("zstd_dict_file",zstd_dict_file);
	
	// pass connection details to the postgres interface class
	std::stringstream tmp;
	if(dbhostname!="") tmp<<" host="<<dbhostname;
	if(dbhostaddr!="") tmp<<" hostaddr="<<dbhostaddr;
	if(dbname!="")     tmp<<" dbname="<<dbname;
	if(dbport!="")     tmp<<" port="<<dbport;
	if(dbuser!="")     tmp<<" user="<<dbuser;
	pqxx_connection_string = tmp.str();
	
	return;
	
}

void MiddlemanLite::InitZmq(){
	
	ctx = daq_inter->GetContext();
	
	InitZmqSocket();
	
	return;
}

void MiddlemanLite::InitZmqSocket(){
	
	if(socket) delete socket;
	socket = new zmq::socket_t(*ctx, ZMQ_SUB);
	
	// this socket never sends, so a send timeout is irrelevant.
	socket->setsockopt(ZMQ_RCVTIMEO, rcv_timeout_ms);
	socket->setsockopt(ZMQ_LINGER, 10);
	socket->setsockopt(ZMQ_SUBSCRIBE,"",0);
	socket->setsockopt(ZMQ_RCVHWM,rcv_hwm);
	socket->setsockopt(ZMQ_BACKLOG,conns_backlog);
	
	poll = zmq::pollitem_t{*socket, 0, ZMQ_POLLIN, 0};
	
	return;
}

void MiddlemanLite::ConnectToDB(){
	
	if(conn) delete conn;
	conn = new pqxx::connection(pqxx_connection_string);
	
	// there's no unique constraints for a conflict here, but our alarm_upsert trigger means the worst case scenario
	// is a double-counted repeat, which is really no big deal.
	conn->prepare("W_ALARM_INSERT", "INSERT INTO alarms ( first_time, device, critical, description ) SELECT * FROM json_to_record( $1::json ) as t(time timestamptz, device text, critical boolean, description text) RETURNING true");
	
	conn->prepare("W_ALARM_CHECK", "SELECT 1 FROM alarms AS a, json_to_record( $1::json ) as r(first_time timestamptz, device text, description text) WHERE ( a.first_time=r.first_time AND a.device=r.device AND a.description=r.description )");
	
	// equivalent query plans:
	//select 1 from alarms as a, json_to_record('{\"uid\":1, \"device\":\"middleman_lite\"}') as r(uid integer, device text) where a.uid=r.uid AND a.device=r.device;
	//with r AS ( select * from json_to_record('{\"uid\":1, \"device\":\"middleman_lite\"}') as t(uid integer, device text)) select 1 from alarms as a, r where a.uid=r.uid AND a.device=r.device;
	//with r AS ( select * from json_to_record('{\"uid\":1, \"device\":\"middleman_lite\"}') as t(uid integer, device text)) select 1 from alarms as a join r ON (a.uid, a.device) = (r.uid, r.device);
	
	/*
	// start_time has a unique constraint, so inserting an existing run will cause a conflict
	// on conflict do nothing prevents duplicate if we happen to do this at the same time as the main path
	conn->prepare("W_RUNSTART_INSERT", "INSERT INTO run_info ( start_time, base_config_id, runmode_config_id, testing, comments, bad_devices ) SELECT * FROM json_to_record( $1::json ) as t(start_time timestamptz, base_config_id integer, runmode_config_id integer, testing boolean, comments text, bad_devices json) ON CONFLICT DO NOTHING");
	
	// should be fine if this gets run multiple times as they'll just set the same value
	conn->prepare("W_RUNSTOP_INSERT", "UPDATE run_info r SET stop_time = t.stop_time FROM ( SELECT * FROM json_to_record( $1::json ) as t(run_number integer, stop_time timestamptz) ) AS t WHERE r.run_number=t.run_number");
	*/
	
	return;
}

void MiddlemanLite::OpenBackupFile(){
	
	if(backup_file.is_open()) backup_file.close();
	backup_file.open(backup_file_path.c_str(), std::ios::out | std::ios::app);
	
	if(!backup_file.is_open()){
		Log("Failed to open backup file '"+backup_file_path+"'",LOG_ERR);
		
		// try to fall back to a hard-coded path
		backup_file.open(fallback_file_path.c_str(), std::ios::out | std::ios::app);
		
		if(!backup_file.is_open()){
			throw std::runtime_error("Couldn't open backup file!");
		}
	}
	
	return;
}

void MiddlemanLite::CreateSlowControls(){
	
	daq_inter->AddSlowControlVariable("Quit", BUTTON, [this](const char*){ main_mtx.unlock(); return "Quitting"; }, 0, false);
	daq_inter->sc_vars["Quit"]->SetValue(false);
	
	daq_inter->AddSlowControlVariable("Clients", SlowControlElementType::INFO, nullptr, nullptr); // INFO type doesnt need read fnct
	
	daq_inter->AddSlowControlVariable("ClearClients", SlowControlElementType::BUTTON,
	                                  std::bind(&MiddlemanLite::ClearClients, this, std::placeholders::_1), nullptr);
	
	daq_inter->AddSlowControlVariable("DisconnectAllClients", SlowControlElementType::BUTTON,
	                                  std::bind(&MiddlemanLite::DisconnectAllClients, this, std::placeholders::_1), nullptr);
	
	daq_inter->AddSlowControlVariable("DisconnectClient", SlowControlElementType::COMMAND,
	                                  std::bind(&MiddlemanLite::DisconnectClient, this, std::placeholders::_1), nullptr);
	
	return;
}

void MiddlemanLite::StartThreads(){
	
	daq_utils = new DAQUtilities(ctx);
	
	// connection manager thread
	// -------------------------
	conn_args.update_period = std::chrono::milliseconds(1000);
	conn_args.remote_port_name = "db_write";
	conn_args.mm_lite = this;
	conn_args.daq_utils = daq_utils;
	conn_args.connections = &connections;
	conn_args.connections_mtx = &connections_mtx;
	conn_args.connections->clear();
	conn_args.thread_mtx.lock();
	conn_args.service_name = "";
	
	std::this_thread::sleep_for(std::chrono::seconds(5));
	if(!daq_utils->CreateThread("update_conns_thread", &UpdateConnectionsThread, &conn_args)){
		throw std::runtime_error("Failed to spawn UpdateConnections thread");
	}
	
	// zmq receiver thread
	// -------------------------
	rcv_args.mm_lite = this;
	rcv_args.daq_inter = daq_inter;
	rcv_args.m_name = m_name;
	
	if(!daq_utils->CreateThread("receiver_thread", &ReceiveThread, &rcv_args)){
		throw std::runtime_error("Failed to spawn Receiver thread");
	}
	
	// database inserter thread
	// -------------------------
	db_args.mm_lite = this;
	db_args.daq_inter = daq_inter;
	db_args.update_period = std::chrono::milliseconds(1000);
	db_args.thread_mtx.lock();
	db_args.rcv_records = &rcv_args.records;
	db_args.rcv_records_mtx = &rcv_args.records_mtx;
	db_args.zstd_dctx = zstd_dctx;
	
	if(!daq_utils->CreateThread("inserter_thread", &DBEntryThread, &db_args)){
		throw std::runtime_error("Failed to spawn DBInserter thread");
	}
	
	return;
}

bool MiddlemanLite::ThreadsRunning(){
	return (conn_args.running && rcv_args.running && db_args.running);
}

void MiddlemanLite::Finalise(){
	
	daq_inter->SetActive(false); // don't think this will go out but still
	
	Log("Finalising",LOG_INFO);
	
	// if no daq_utils, we won't have started the threads...right?
	if(daq_utils){
		
		// stop update connections thread
		Log("Joining update connections thread",LOG_NOTICE);
		conn_args.running=false;
		std::ignore = conn_args.thread_mtx.try_lock(); conn_args.thread_mtx.unlock();
		daq_utils->KillThread(&conn_args);
		
		// stop update connections thread
		Log("Joining zmq receiver thread",LOG_NOTICE);
		rcv_args.running=false;
		daq_utils->KillThread(&rcv_args);
		
		// stop db inserter thread
		Log("Joining db inserter thread",LOG_NOTICE);
		db_args.running=false;
		daq_utils->KillThread(&db_args);
		std::ignore = db_args.thread_mtx.try_lock(); db_args.thread_mtx.unlock();
		
	}
	
	// flush any outstanding records to DB before we close the connection
	Log("Running DB inserter one more time", LOG_NOTICE);
	DBEntryThread(&db_args);
	
	// flush anything we couldn't send to the DB to file before we close
	Log("Flushing trailing records", LOG_NOTICE);
	FlushRecordsToFile();
	
	Log("Cleaning up", LOG_NOTICE);
	
	if(zstd_cctx) ZSTD_freeCCtx(zstd_cctx);
	if(zstd_dctx) ZSTD_freeDCtx(zstd_dctx);
	if(zstd_cdict) ZSTD_freeCDict(zstd_cdict);
	
	delete daq_utils;
	daq_utils = nullptr;
	
	delete socket;
	socket=nullptr;
	ctx = nullptr;
	
	delete conn;
	conn=nullptr;
	
	// we don't own this one
	//daq_inter = nullptr;
	
	return;
}

void MiddlemanLite::Log(const std::string& msg, int level){
	
	if(level==LOG_CRIT){
		daq_inter->SendAlarm(msg);
		--level;
	} else {
		daq_inter->SendLog(msg, ToolFramework::LogLevel(level-3));
	}
	
	// also record to systemd in case middleman is down and those go nowhere
	// sd_journal_send accepts multiple printf-style arguments:
	// format string, vals..., format string, vals..., format string, vals...
	// each format string should define a field to populate, e.g. "MYFIELD=%s %lu %p"
	sd_journal_send("PRIORITY=%lu", level-3, "MESSAGE=%s", msg.c_str(), NULL);
	
	// also printf because it's easiest for debugging
	if((level-3)<=m_verbose) printf("%s\n",msg.c_str());
	
	/* for reference verbosity levels #defined in syslog.h:
	LOG_EMERG       0       // system is unusable
	LOG_ALERT       1       // action must be taken immediately
	LOG_CRIT        2       // critical conditions
	LOG_ERR         3       // error conditions
	LOG_WARNING     4       // warning conditions
	LOG_NOTICE      5       // normal but significant condition
	LOG_INFO        6       // informational
	LOG_DEBUG       7       // debug-level messages
	*/
	
	return;
}

void MiddlemanLite::SendMonitoring(){
	// FIXME FIXME FIXME fill out
	std::string json_data{"{\"key\":\"value\"}"};
	daq_inter->SendMonitoringData(json_data, "general"); // FIXME error handling?
	
	
	// updating slow control of connected clients
	if(new_clients){
		// need to rebuild the list of clients
		new_clients=false;
		
		char buf[256];
		std::stringstream clients;
		std::unique_lock<std::mutex> locker(connections_mtx);
		for(std::pair<const std::string, Store*>& aservice : connections){
			
			std::string client_name = aservice.second->Get<std::string>("msg_value");
			std::string client_uuid = aservice.second->Get<std::string>("uuid");
			std::string client_ip = aservice.second->Get<std::string>("ip");
			std::string client_port = aservice.second->Get<std::string>("db_write");
			
			snprintf(buf,255,"connection to client application '%s' with uuid '%s' at ip '%s' on port '%s'",
			    client_name.c_str(), client_uuid.c_str(), client_ip.c_str(), client_port.c_str());
			Log(buf, LOG_INFO);
			
			snprintf(buf,255,"%s[%s]@%s:%s",client_name.c_str(),client_uuid.c_str(),client_ip.c_str(),client_port.c_str());
			clients << buf;
		}
		
		if(clients.str().size()>0){
			// if client list is non-empty set as slow control indicator
			daq_inter->sc_vars["Clients"]->SetValue(clients.str());
		} else {
			daq_inter->sc_vars["Clients"]->SetValue("no connections");
		}
		
	}
	
	
	return;
}

void MiddlemanLite::FlushRecordsToFile(){
	
	// merge records from receiver and db inserter thread args
	db_args.records.insert(db_args.records.end(), rcv_args.records.begin(), rcv_args.records.end());
	rcv_args.records.clear();
	// prune any that are marked as saved... shouldn't be any really
	std::erase_if(db_args.records, [](const Record& r){ return r.saved; });
	
	if(db_args.records.empty()) return;
	
	// write them to file
	try {
		if(!backup_file.is_open()) OpenBackupFile();
	} catch(std::exception& e){
		Log("Failed top open Backup file to record trailing records on termination!", LOG_CRIT);
	}
	
	for(std::vector<Record>::iterator next_record_it  = db_args.records.begin();
	                                  next_record_it != db_args.records.end();
	                                  ++next_record_it){
		
		if(backup_file.is_open()){
			backup_file << next_record_it->type <<" " << next_record_it->json << "\n";
		} else {
			// last ditch, send as logging.
			Log("Trailing record: "+next_record_it->type+" "+next_record_it->json, LOG_ERR);
		}
		
	}
	
	return;
}

bool MiddlemanLite::HandleError(Error& err){
	
	if(err.etype==ErrEnum::NoError) return true;
	
	Log(err.errmsg, LOG_ERR);
	
	// FIXME FIXME FIXME fill out
	switch(err.etype){
		/* enum class ErrEnum { NoError, Unspecified, PollFail, PollInterrupt, ContextTerm, PollThrowZmq, PollThrowStd, PollThrowGen, RecvFail, ReceiveInterrupt, TooManyParts, ReceiveThrowZmq, ReceiveThrowStd, ReceiveThrowGen };*/
		case ErrEnum::Unspecified: return false; // can't do anything without more info?
		case ErrEnum::PollInterrupt:
			// increment counter, just so we're aware
			return true;  // don't care
		case ErrEnum::PollFail: return true;
		case ErrEnum::ContextTerm: InitZmq(); return true;
		case ErrEnum::PollThrowZmq: return true;
		default:
			Log("Unhandled error type: "+std::to_string(int(err.etype)), LOG_ERR);
	}
	
	return true; // for now, assume we recover everything FIXME FIXME FIXME FIXME 
	
	/*
	++(m_args->monitoring_vars.polls_failed);
	++(m_args->monitoring_vars.rcv_fails);
	++(m_args->monitoring_vars.bad_msgs);
	++(m_args->monitoring_vars.msgs_rcvd);
	*/
	
	// effectively for default case
	return false;
}


// ================================================================================= //
// Receiver thread
// ================================================================================= //

void MiddlemanLite::ReceiveThread(Thread_args* args){
	
	ReceiverArgs* m_args = dynamic_cast<ReceiverArgs*>(args);
	
	thread_local Error ret;
	ret = m_args->mm_lite->ReceiveMessage(m_args);
	
	if(ret.etype==ErrEnum::NoMessage){
		// nothing to receive
		// sleep for a moment otherwise constant socket polling may lock the socket mutex
		// preventing UpdateConnections being able to do its thing
		usleep(100);
		return;
	}
	printf("ReceiverThread got etype %d\n",ret.etype);
	
	if(ret.etype!=ErrEnum::NoError){ // some kind of error - try to recover
		
		bool ok = m_args->mm_lite->HandleError(ret);
		
		// if unable to recover, send alarm and stop the thread
		if(!ok){
			m_args->mm_lite->Log("Unable to recover from error "+ret.errmsg, LOG_CRIT);
			m_args->running = false;
		}
		
		return;
	}
	
	// received parts are [topic, client, msg_id, json]
	std::string_view topic((char*)m_args->parts[0].data(), m_args->parts[0].size());
	printf("it's a message, topic is: %.*s\n",topic.length(), topic.data());
	if(topic!="W_ALARM") return;  // not interested in this message
	printf("it's an alarm!\n");
	
	// discard our own alarms or we'll get into an infinite loop
	std::string_view client((char*)m_args->parts[1].data(), m_args->parts[1].size());
	if(client==m_args->m_name) return;
	
	// we give the middleman some time to process this record, so will buffer it for a while
	std::unique_lock<std::mutex> locker(m_args->records_mtx);
	m_args->records.emplace_back(std::string((char*)m_args->parts[3].data(), m_args->parts[3].size()), std::string(topic));
	printf("we have %lu messages in receive buffer\n", m_args->records.size());
	
	return;
}


Error MiddlemanLite::ReceiveMessage(ReceiverArgs* m_args){
	
	thread_local int get_ok;
	thread_local uint8_t n_parts;
	
	// poll
	// ====
	try {
		std::unique_lock<std::mutex> locker(m_args->mm_lite->socket_mtx);
		get_ok = zmq::poll(&m_args->mm_lite->poll, 1, m_args->mm_lite->poll_timeout_ms);
		
		if(get_ok<0) return Error(ErrEnum::PollFail, errno, std::string{"poll failed with "}+zmq_strerror(errno));
	} catch(zmq::error_t& err){
		if(zmq_errno()==EINTR) return Error(ErrEnum::PollInterrupt);
		if(zmq_errno()==ETERM) return Error(ErrEnum::ContextTerm);
		return Error(ErrEnum::PollThrowZmq, errno, err.what());
	} catch(std::exception& err){
		return Error(ErrEnum::PollThrowStd, errno, err.what());
	} catch(...){
		return Error(ErrEnum::PollThrowGen,errno,strerror(errno));
	}
	
	// read
	// ====
	if(m_args->mm_lite->poll.revents & ZMQ_POLLIN){
		
		try {
			
			n_parts=0;
			
			std::unique_lock<std::mutex> locker(m_args->mm_lite->socket_mtx);
			do {
				get_ok = m_args->mm_lite->socket->recv(&m_args->parts[n_parts++]);
			} while(get_ok && m_args->parts[std::min(3,n_parts-1)].more());
			locker.unlock();
			
			// if receive failed, discard the message
			if(!get_ok) return Error(ErrEnum::RecvFail,errno,zmq_strerror(errno));
			
			// if there weren't 4 parts, discard the message
			if(n_parts!=4) return Error(ErrEnum::TooManyParts, n_parts);
			
			// else success
			return Error(ErrEnum::NoError);
			
		} catch(zmq::error_t& err){
			if(zmq_errno()==EINTR) return Error(ErrEnum::ReceiveInterrupt);
			if(zmq_errno()==ETERM) return Error(ErrEnum::ContextTerm);
			return Error(ErrEnum::ReceiveThrowZmq, errno, err.what());
		} catch(std::exception& err){
			return Error(ErrEnum::ReceiveThrowStd, errno, err.what());
		} catch(...){
			return Error(ErrEnum::ReceiveThrowGen,errno,strerror(errno));
		}
		
	} // else no messages from clients
	
	return Error(ErrEnum::NoMessage);
}

// ================================================================================= //
// Inserter thread
// ================================================================================= //

void MiddlemanLite::DBEntryThread(Thread_args* args){
	
	DBEntryArgs* m_args = dynamic_cast<DBEntryArgs*>(args);
	m_args->last_update = std::chrono::steady_clock::now();
	thread_local bool ok;
	
	// safety check; this function gets called in Finalise, but if we didn't initialise correctly
	// it's possible the pointers never got set properly
	if(m_args->mm_lite==nullptr){
		printf("DBEntryThread called with no mm_lite pointer!\n");
		args->running=false;
		return;
	}
	
	try {
		std::unique_lock<std::mutex> locker(*m_args->rcv_records_mtx);
		
		// FIXME we need to give time to the middleman to do it's job.
		// So skip records whose last_time is < 30 seconds from now.
		// however this will retain messages in the buffer, so we need a generalise this check for "we did nothing"
		if(m_args->rcv_records->empty() && m_args->records.empty()){
			// no records - sleep for a bit, or until stopped
			locker.unlock();
			std::unique_lock<std::timed_mutex> timed_locker(m_args->thread_mtx, std::defer_lock);
			std::ignore = timed_locker.try_lock_until(m_args->last_update+m_args->update_period);
			return;
		}
		printf("DBEntryThread found messages waiting!\n");
		
		// grab record from receiver thread
		if(m_args->records.empty()){
			std::swap(m_args->records, *m_args->rcv_records);
		} else {
			m_args->records.insert(m_args->records.end(), m_args->rcv_records->begin(), m_args->rcv_records->end());
			m_args->rcv_records->clear();
		}
		locker.unlock();
		printf("DBEntryThread processing %lu messages\n", m_args->records.size());
		
		for(std::vector<Record>::iterator next_record_it  = m_args->records.begin();
			                              next_record_it != m_args->records.end();
			                              ++next_record_it){
			
			// check this exists in the DB
			thread_local bool exists;
			thread_local Error ret;
			ret = m_args->mm_lite->ProcessRecord(m_args, RecordAction::Check, *next_record_it, &exists);
			
			if(ret.etype==ErrEnum::DecompressError){
				m_args->mm_lite->Log("Error decompressing alarm: "+ret.errmsg,LOG_ERR);
				next_record_it->saved=true; // discard it, it's corrupted
				continue;
			}
			
			if(ret.etype!=ErrEnum::NoError){
				
				ok = m_args->mm_lite->HandleError(ret);
				
				// if unable to recover, send alarm and stop the thread
				if(!ok){
					m_args->mm_lite->Log("Unable to recover from error "+ret.errmsg, LOG_CRIT);
					m_args->running = false;
					return;
				}
				
				continue;
			}
			printf("DBEntryThread check for message %s = %d\n", next_record_it->json.c_str(), exists);
			
			if(exists){
				next_record_it->saved = true; // flag for pruning
				continue;
			}
			
			// not in DB: insert it
			ret = m_args->mm_lite->ProcessRecord(m_args, RecordAction::Insert, *next_record_it);
			printf("insert attempt returned etype: %d\n",ret.etype);
			
			if(ret.etype!=ErrEnum::NoError){
				
				ok = m_args->mm_lite->HandleError(ret);
				
				// if unable to recover, send alarm and stop the thread
				if(!ok){
					m_args->mm_lite->Log("Unable to recover from error "+ret.errmsg, LOG_CRIT);
					m_args->running = false;
					return;
				}
				
				continue;
			}
			
			printf("setting record saved\n");
			next_record_it->saved = true;
		}
		
		printf("records before prune: %lu\n",m_args->records.size());
		// prune the records that are saved
		std::erase_if(m_args->records, [](const Record& r){ return r.saved; });
		printf("records after prune: %lu\n",m_args->records.size());
		
	} catch(std::exception& e){
		// ideally shouldn't have any uncaught exceptions here, we need to know what failed
		// and then call HandleError
		m_args->mm_lite->Log(std::string("DBEntryThread caught: ")+e.what(),LOG_ERR);
		// TODO FIXME what if records fail to check or get inserted, can't have vectors grow indefinitely
	}
	
	return;
	
}


Error MiddlemanLite::ProcessRecord(DBEntryArgs* m_args, RecordAction action, Record& record, bool* exists){
	
	thread_local std::string decompress_buffer;
	if(record.compressed){
		if(ZstdDecompress(m_args->zstd_dctx, (char*)record.json.data(), record.json.size(), decompress_buffer)){
			record.json = decompress_buffer;
			record.compressed=false;
		} else {
			return Error(ErrEnum::DecompressError, 0, decompress_buffer);
		}
	}
	
	std::unique_ptr<pqxx::work> tx; // make non-thread-local so it goes out of scope and destroys at every call
	// we do make a new transaction for every record this way, which is not ideal.... FIXME? how?
	// re-use it? it will timeout if idle for too long.. do we handle that as an error?
	// FIXME how about we close the transaction on commit or error, but leave it open otherwise?
	// then we can jsut only do tx.reset for a new one if (!tx)
	try {
		tx.reset(new pqxx::work(*m_args->mm_lite->conn));
	} catch(std::exception& e){
		return Error(ErrEnum::NewTransaction, 0, e.what());
	}
	
	thread_local pqxx::result results;
	thread_local std::string query_type;
	
	query_type = record.type + ((action==RecordAction::Check) ? "_CHECK" : "_INSERT");
	
	try {
		results = tx->exec(pqxx::prepped{query_type}, pqxx::params{record.json});
		
		if(action==RecordAction::Check){
			
			//*exists = results.front()[0].as<bool>();
			*exists = !(results.empty());
			
		} else {
			
			tx->commit();
			
		}
		
	} catch(pqxx::failure& e){
		
		std::string msg = "failed running "+query_type+" query with JSON '"+record.json
		                + "' - "+std::string{e.name()}+": "+std::string{e.what()};
		m_args->mm_lite->Log(msg,LOG_ERR);
		
		if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr);
		else return Error(ErrEnum::DBInsertError);
		
	}
	
	return Error(ErrEnum::NoError);
}

// ================================================================================= //
// Update Connections thread
// ================================================================================= //

void MiddlemanLite::UpdateConnectionsThread(Thread_args* args){
	
	UpdateConnectionsArgs* m_args = dynamic_cast<UpdateConnectionsArgs*>(args);
	m_args->last_update = std::chrono::steady_clock::now();
	
	std::unique_lock<std::mutex> locker(m_args->mm_lite->socket_mtx);
	std::unique_lock<std::mutex> locker2(*m_args->connections_mtx);
	
	int old_conn_count = m_args->mm_lite->connections.size();
	int new_conn_count = m_args->daq_utils->UpdateConnections(m_args->service_name, m_args->mm_lite->socket, m_args->mm_lite->connections, "", m_args->remote_port_name);
	locker.unlock();
	locker2.unlock();
	
	if(new_conn_count>old_conn_count){
		m_args->mm_lite->Log(std::to_string(new_conn_count-old_conn_count)+" new connections made!",LOG_INFO);
		m_args->mm_lite->new_clients = true;
	}
	
	//  sleep for a bit, or until stopped
	std::unique_lock<std::timed_mutex> timed_locker(m_args->thread_mtx, std::defer_lock);
	std::ignore = timed_locker.try_lock_until(m_args->last_update+m_args->update_period);
	
	return;
}

// ================================================================================= //
// Slow Controls Functions
// ================================================================================= //

std::string MiddlemanLite::ClearClients(const char*){
	// not sure if a good idea, but clear the set of connections to re-invoke 'connect' in UpdateConnections
	Log("clearing list of known clients!",LOG_WARNING);
	std::unique_lock<std::mutex> container_locker(connections_mtx);
	connections.clear();
	new_clients = true;
	return "clients cleared";
}

std::string MiddlemanLite::DisconnectAllClients(const char*){
	
	Log("disconnecting all clients!",LOG_WARNING);
	
	std::unique_lock<std::mutex> locker(connections_mtx);
	std::unique_lock<std::mutex> locker2(socket_mtx);
	for(std::pair<const std::string, Store*>& aservice : connections){
		
		std::string client_ip = aservice.second->Get<std::string>("ip");
		std::string client_port = aservice.second->Get<std::string>("db_write");
		
		std::string connection_string="tcp://"+client_ip + ":" + client_port;
		socket->disconnect(connection_string.c_str());
		
		Log("Disconnected "+aservice.second->Get<std::string>("msg_value"),LOG_NOTICE);
		
	}
	connections.clear();
	
	new_clients = true;
	
	return "All clients disconnected";
}

std::string MiddlemanLite::DisconnectClient(const char* client){
	
	// connections map key is 'ip:port', rather than service name, so need to scan for service name
	Store* s = nullptr;
	for(std::pair<const std::string, Store*> aservice : connections){
		if(strcmp(aservice.second->Get<std::string>("msg_value").c_str(),client)==0){
			s = aservice.second;
			break;
		}
	}
	if(s==nullptr) return "No such client connected";
	
	Log("disconnecting client "+std::string(client),LOG_WARNING);
	
	std::unique_lock<std::mutex> locker(connections_mtx);
	std::unique_lock<std::mutex> locker2(socket_mtx);
	
	std::string client_ip = s->Get<std::string>("ip");
	std::string client_port = s->Get<std::string>("db_write");
	
	std::string connection_string="tcp://"+client_ip + ":" + client_port;
	socket->disconnect(connection_string.c_str());
	
	connections.erase(client);
	new_clients = true;
	
	return "Disconnected "+std::string(client);
}

// don't think we have any need to compress anything. for reference
//    std::string compress_buffer;
//    std::pair<const char*, size_t> output = ZstdCompress(args->SCC->zstd_cctx, tmp2.data(), tmp2.size(), compress_buffer);
