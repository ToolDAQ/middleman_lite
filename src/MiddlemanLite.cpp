#include "MiddlemanLite.h"
#include "DAQUtilities.h"
#include "zstd_helpers.h"
#include <iostream>
#include <thread>

using namespace ToolFramework;

MiddlemanLite::MiddlemanLite(){}
MiddlemanLite::~MiddlemanLite(){};

Record::Record(std::string ijson, std::string itype) : json(std::move(ijson)), type(std::move(itype)), saved(false), compressed(true), timestamp(std::chrono::steady_clock::now()){}
Record::~Record(){};

void MiddlemanLite::Initialise(Store& m_variables){
	
	try {
		
		Configure(m_variables);
		
		ConstructDAQInterface();
		
		Log("Initialising",LOG_INFO);
		
		Log("Creating ZMQ socket",LOG_NOTICE);
		InitZmq();
		
		Log("Creating ZSTD decompression context",LOG_NOTICE);
		InitZstd();
		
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
		
		error_counts.clear();
		error_counts.resize(error_types.size());
		
	} catch(std::exception& e){
		
		Log("Failed to Initialise MiddlemanLite: "+std::string(e.what()), LOG_CRIT);
		
	}
	
	return;
}

void MiddlemanLite::Configure(Store& m_variables){
	
	interface_configfile="./InterfaceConfig";
	m_verbose=1;
	backup_file_path="./middleman_lite_records.log";
	fallback_file_path="/tmp/middleman_lite_records.log";
	poll_timeout_ms = 500;
	rcv_timeout_ms = 500;
	rcv_hwm=10000; // FIXME sufficient?
	conns_backlog=1000; // FIXME sufficient?
	monitoring_period_ms = 60000; // too often?
	insert_period_ms = 1000; // period with which insert thread runs
	insert_delay_s = 30; // time for middleman to insert record before we do it
	max_record_age_s = 500; // time to keep trying to process a record before giving up on it
	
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
	m_variables.Get("insert_period_ms",insert_period_ms);
	m_variables.Get("insert_delay_s",insert_delay_s);
	m_variables.Get("max_record_age_s",max_record_age_s);
	m_variables.Get("daqinterface_config",interface_configfile);
	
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

void MiddlemanLite::ConstructDAQInterface(){
	
	if(daq_inter) delete daq_inter;
	ctx=nullptr;
	daq_inter = new DAQInterface(interface_configfile);
	ctx = daq_inter->GetContext();
	
	return;
}

void MiddlemanLite::InitZmq(){
	
	// context is tied to DAQInterface, so all we need to do here is the socket
	InitZmqSocket();
	
	return;
}

void MiddlemanLite::InitZmqSocket(){
	
	// if we can't receive messages there's really no point in running
	// so we don't put this in try/catch
	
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

void MiddlemanLite::InitZstd(){
	
	// decompression
	if(zstd_dctx) ZSTD_freeDCtx(zstd_dctx);
	zstd_dctx = ZSTD_createDCtx();
	//std::string ddictBuffer = ReadBinaryFile(zstd_ddict_file);
	//zstd_ddict = ZSTD_createDDict(ddictBuffer.data(), ddictBuffer.size());
	
	// compression
	//if(zstd_cctx) ZSTD_freeCCtx(zstd_cctx);
	//zstd_cctx = ZSTD_createCCtx();
	//note we can create a CDict even without a dictionary; it just encapsulates the compression level
	//std::string cdictBuffer = ReadBinaryFile(zstd_cdict_file);
	//zstd_cdict = ZSTD_createCDict(cdictBuffer.data(), cdictBuffer.size(), compression_level);
	
	return;
}

void MiddlemanLite::ConnectToDB(){
	
	try {
		if(conn) delete conn;
		conn = new pqxx::connection(pqxx_connection_string);
		
		// there's no unique constraints for a conflict here, but our alarm_upsert trigger means the worst case scenario
		// is a double-counted repeat, which is really no big deal.
		conn->prepare("W_ALARM_INSERT_BATCH", "INSERT INTO alarms ( first_time, device, critical, description ) SELECT *, time as first_time FROM json_to_recordset( $1::json ) as t(time timestamptz, device text, critical boolean, description text)");
		conn->prepare("W_ALARM_INSERT_ONE", "INSERT INTO alarms ( first_time, device, critical, description ) SELECT *, time as first_time FROM json_to_record( $1::json ) as t(time timestamptz, device text, critical boolean, description text)");
		
		conn->prepare("W_ALARM_CHECK_ONE", "SELECT 1 FROM alarms AS a, json_to_record( $1::json ) as r(time timestamptz, device text, description text) WHERE ( (a.last_time>=r.time OR a.resolve_time >= r.time) AND a.device=r.device AND a.description=r.description )");
		conn->prepare("W_ALARM_CHECK_BATCH", "SELECT (a.uid IS NOT NULL) AS exists FROM json_to_recordset($1::json) AS r(time timestamptz, device text, description text, critical boolean) LEFT JOIN alarms a ON ((a.last_time >= r.time OR a.resolve_time >= r.time) AND a.device  = r.device AND a.description = r.description AND a.critical = r.critical)");
		
		// equivalent query plans:
		//select 1 from alarms as a, json_to_record('{\"uid\":1, \"device\":\"middleman_lite\"}') as r(uid integer, device text) where a.uid=r.uid AND a.device=r.device;
		//with r AS ( select * from json_to_record('{\"uid\":1, \"device\":\"middleman_lite\"}') as t(uid integer, device text)) select 1 from alarms as a, r where a.uid=r.uid AND a.device=r.device;
		//with r AS ( select * from json_to_record('{\"uid\":1, \"device\":\"middleman_lite\"}') as t(uid integer, device text)) select 1 from alarms as a join r ON (a.uid, a.device) = (r.uid, r.device);
		
		conn->prepare("TestConnection", "SELECT true;");
		
		/*
		// start_time has a unique constraint, so inserting an existing run will cause a conflict
		// on conflict do nothing prevents duplicate if we happen to do this at the same time as the main path
		conn->prepare("W_RUNSTART_INSERT", "INSERT INTO run_info ( start_time, base_config_id, runmode_config_id, testing, comments, bad_devices ) SELECT * FROM json_to_record( $1::json ) as t(start_time timestamptz, base_config_id integer, runmode_config_id integer, testing boolean, comments text, bad_devices json) ON CONFLICT DO NOTHING");
		
		// should be fine if this gets run multiple times as they'll just set the same value
		conn->prepare("W_RUNSTOP_INSERT", "UPDATE run_info r SET stop_time = t.stop_time FROM ( SELECT * FROM json_to_record( $1::json ) as t(run_number integer, stop_time timestamptz) ) AS t WHERE r.run_number=t.run_number");
		*/
	} catch(std::exception& e){
		Log(std::string{"Error connecting to database: "}+e.what(),LOG_CRIT);
		// keep going, we'll keep trying to reconnect in the background
	}
	
	return;
}

Error MiddlemanLite::OpenBackupFile(){
	
//	printf("opening backup file %s\n",backup_file_path.c_str());
	
	try {
		if(backup_file.is_open()) backup_file.close();
		backup_file.open(backup_file_path.c_str(), std::ios::out | std::ios::app);
		
		if(!backup_file.is_open()){
			Log("Failed to open backup file '"+backup_file_path+"'",LOG_CRIT);
			
			// try to fall back to a hard-coded path
			backup_file.open(fallback_file_path.c_str(), std::ios::out | std::ios::app);
			
			if(!backup_file.is_open()){
				Log("Couldn't open fallback file!",LOG_CRIT);
				return Error(ErrEnum::FileOpenError, 0, "Couldn't open backup or fallback file!");
			}
		}
	} catch(std::exception& e){
		Log("Failed to open backup file '"+backup_file_path+"': "+e.what(),LOG_CRIT);
		return Error(ErrEnum::FileOpenError, 0, e.what());
	}
	
	return Error(ErrEnum::NoError);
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
	
	// again if these aren't running, the application is dead, so no try/catch here
	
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
	db_args.insert_period = std::chrono::milliseconds(insert_period_ms);
	db_args.thread_mtx.lock();
	db_args.rcv_records = &rcv_args.records;
	db_args.rcv_records_mtx = &rcv_args.records_mtx;
	db_args.zstd_dctx = zstd_dctx;
	db_args.zstd_ddict = zstd_ddict;
	db_args.insert_delay = std::chrono::seconds(insert_delay_s);
	db_args.max_record_age = std::chrono::seconds(max_record_age_s);
	
	if(!daq_utils->CreateThread("inserter_thread", &DBEntryThread, &db_args)){
		throw std::runtime_error("Failed to spawn DBInserter thread");
	}
	
	return;
}

bool MiddlemanLite::CheckRunning(){
	if(daq_inter->sc_vars["Quit"]->GetValue<bool>()){
		Log("Received Quit slow control",LOG_NOTICE);
		return false;
	}
	return (conn_args.running && rcv_args.running && db_args.running);
}

void MiddlemanLite::Finalise(){
	
	daq_inter->SetActive(false); // don't think this will go out but still
	
	Log("Finalising",LOG_INFO);
	
	// if no daq_utils, we won't have started the threads (or we can't kill them)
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
	
	if(zstd_dctx) ZSTD_freeDCtx(zstd_dctx);
	if(zstd_ddict) ZSTD_freeDDict(zstd_ddict);
	//if(zstd_cdict) ZSTD_freeCDict(zstd_cdict);
	//if(zstd_cctx) ZSTD_freeCCtx(zstd_cctx);
	
	delete daq_utils;
	daq_utils = nullptr;
	
	delete socket;
	socket=nullptr;
	ctx = nullptr;
	
	delete conn;
	conn=nullptr;
	
	delete daq_inter;
	daq_inter = nullptr;
	
	return;
}

void MiddlemanLite::FlushRecordsToFile(){
	
	// merge records from receiver and db inserter thread args
	db_args.records.insert(db_args.records.end(), rcv_args.records.begin(), rcv_args.records.end());
	rcv_args.records.clear();
	// prune any that are marked as saved... shouldn't be any really
	std::erase_if(db_args.records, [](const Record& r){ return r.saved; });
	
	if(db_args.records.empty()) return;
	
	// eh, for reasons we need to transform this vector<Record> into a vector<Record*>
	std::vector<Record*> batch;
	for(Record& r : db_args.records){ batch.push_back(&r); }
	
	// now we can call this
	WriteBatchToFile(db_args.mm_lite, batch);
	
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
	std::string json_data;
	monitoring_vars.Set("error_counts",error_counts);
	monitoring_vars >> json_data;
	daq_inter->SendMonitoringData(json_data, "general");
	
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

// ================================================================================= //
// Update Connections thread
// ================================================================================= //

void MiddlemanLite::UpdateConnectionsThread(Thread_args* args){
	
	UpdateConnectionsArgs* m_args = dynamic_cast<UpdateConnectionsArgs*>(args);
	m_args->last_run = std::chrono::steady_clock::now();
	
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
	std::ignore = timed_locker.try_lock_until(m_args->last_run+m_args->update_period);
	
	return;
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
//	printf("ReceiverThread got etype %d\n",ret.etype);
	
	if(ret.etype!=ErrEnum::NoError){ // some kind of error - try to recover
		
		ret = m_args->mm_lite->HandleError(ret);
		
		return;
	}
	
	// received parts are [topic, client, msg_id, json]
	std::string_view topic((char*)m_args->parts[0].data(), m_args->parts[0].size());
//	printf("it's a message, topic is: %.*s\n",topic.length(), topic.data());
	if(topic!="W_ALARM") return;  // not interested in this message
//	printf("it's an alarm!\n");
	
	// discard our own alarms or we'll get into an infinite loop
	std::string_view client((char*)m_args->parts[1].data(), m_args->parts[1].size());
	if(client==m_args->m_name) return;
	
	// we give the middleman some time to process this record, so will buffer it for a while
	std::unique_lock<std::mutex> locker(m_args->records_mtx);
	m_args->records.emplace_back(std::string((char*)m_args->parts[3].data(), m_args->parts[3].size()), std::string(topic));
//	printf("we have %lu messages in receive buffer\n", m_args->records.size());
	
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
	m_args->last_run = std::chrono::steady_clock::now();
	thread_local Error ret;
	
	// safety check; this function gets called in Finalise, but if we didn't Initialise correctly
	// it's possible its Thread_args never got populated, so the pointers never got set
	if(m_args->mm_lite==nullptr){
		printf("DBEntryThread called with no mm_lite pointer!\n");
		args->running=false;
		return;
	}
	
	try {
		
		// grab any records from receiver thread
		std::unique_lock<std::mutex> locker(*m_args->rcv_records_mtx);
		if(!m_args->rcv_records->empty()){
			if(m_args->records.empty()){
				std::swap(m_args->records, *m_args->rcv_records);
			} else {
				m_args->records.insert(m_args->records.end(), m_args->rcv_records->begin(), m_args->rcv_records->end());
				m_args->rcv_records->clear();
			}
//			printf("DBEntryThread pulled new messages from receiver thread\n");
		}
		locker.unlock();
		
//		printf("DBEntryThread has %lu messages buffered\n", m_args->records.size());
		if(m_args->records.empty()){
			// check our connection to the database is alive and good, to detect outages in a timely manner
			// rather than only finding out when an alarm comes in
			// FIXME throttle the frequency of these tests?
			ret = TestDBConnection(m_args->mm_lite);
			if(ret.etype!=ErrEnum::NoError){
				m_args->mm_lite->HandleError(ret);
			}
		}
		
		// we'll process them in batches (assuming no error)
		thread_local std::vector<Record*> batch;
		batch.clear();
		thread_local std::string records_batch_json;
		records_batch_json="[";
		
		for(Record& next_record : m_args->records){
			
			// decompress the record json if we haven't yet done so
			if(next_record.compressed){
				
				thread_local std::string decompress_buffer;
				ret.etype=ErrEnum::NoError;
				if(!ZstdDecompress(m_args->zstd_dctx, next_record.json, decompress_buffer, MAX_DECOMPRESSED_SIZE, m_args->zstd_ddict)){
					
					ret = m_args->mm_lite->HandleError(Error(ErrEnum::DecompressError, 0, decompress_buffer));
					
					if(ret.etype==ErrEnum::Retry){
						if(!ZstdDecompress(m_args->zstd_dctx, next_record.json, decompress_buffer, MAX_DECOMPRESSED_SIZE, m_args->zstd_ddict)){
							ret = Error(ErrEnum::DecompressError, 0, decompress_buffer);
						}
					}
				}
				if(ret.etype==ErrEnum::NoError){
					next_record.json = std::move(decompress_buffer);
					next_record.compressed=false;
				} else {
					next_record.saved=true; // discard it, it's corrupted
					next_record.compressed=false; // shouldn't be needed, but just make sure we don't retry
					continue;
				}
			}
			
			// if we've only just received this record, give middleman a chance to insert it
			if((std::chrono::steady_clock::now()-next_record.timestamp)<m_args->insert_delay){
				continue;
			}
			
			// else add to the batch
			records_batch_json += next_record.json+",";
			batch.push_back(&next_record);
			
		}
		
		// if we have any records to process...
		if(!batch.empty()){
			
//			printf("DBEntryThread processing %lu messages\n", m_args->records.size());
			
			records_batch_json.back() = ']'; // replace traiing , with closing ]
			
			// check which records exist in the DB
//			printf("batch check try\n");
			ret = m_args->mm_lite->ProcessRecordBatch(m_args->mm_lite, RecordAction::Check, records_batch_json, &batch);
			
			// check for errors
			if(ret.etype!=ErrEnum::NoError){
//				printf("batch check error\n");
				
				// try to fix them
				ret = m_args->mm_lite->HandleError(ret);
				
				// if we think we fixed the problem, re-try
				if(ret.etype==ErrEnum::Retry){
//					printf("batch check retry\n");
					ret = m_args->mm_lite->ProcessRecordBatch(m_args->mm_lite, RecordAction::Check, records_batch_json, &batch);
				}
				
			}
			
			if(ret.etype==ErrEnum::NoError){
//				printf("batch check success\n");
				// we successfully established which records are in the DB already
				
				thread_local size_t old_batch_size;
				old_batch_size = batch.size();
				
				// prune the records that are already saved
//				printf("batch size before batch exists prune: %lu\n",batch.size());
				std::erase_if(batch, [](const Record* r){ return r->saved; });
//				printf("batch size after batch exists prune: %lu\n",batch.size());
				
				if(!batch.empty()){
					
					// not all our records are in the database! middleman is dropping alarms....
					
					 if(old_batch_size!=batch.size()){
//					 	printf("updating records_batch_json from %s",records_batch_json.c_str());
						
						// some, but not all, records were in the DB. We'll follow up with a batch insert,
						// but first our batch JSON needs to be re-generated to remove the records already present
						records_batch_json="[";
						for(Record* record : batch){
							records_batch_json += record->json+",";
						}
						records_batch_json.back() = ']'; // replace traiing , with closing ]
//						printf(" to %s\n",records_batch_json.c_str());
						
					}
					
					// alright, try to batch insert the missing records
//					printf("try batch insert of missing records\n");
					ret = m_args->mm_lite->ProcessRecordBatch(m_args->mm_lite, RecordAction::Insert, records_batch_json);
					
					if(ret.etype!=ErrEnum::NoError){
						
						ret = m_args->mm_lite->HandleError(ret);
						
						if(ret.etype==ErrEnum::Retry){
//							printf("retry batch insert of missing records\n");
							ret = m_args->mm_lite->ProcessRecordBatch(m_args->mm_lite, RecordAction::Insert, records_batch_json);
						}
						
					}
					
				} // else all our records were in the DB already. Good job, middleman.
				
			} // else error batch checking which queries were in the DB.
			
			// ok, this check now covers both the check and insert steps
			if(ret.etype!=ErrEnum::NoError){
//				printf("batch processing error\n");
				
				if(ret.etype==ErrEnum::DatabaseDown){
//					printf("DB is down\n");
					
					// batch processing failed because the DB is down, dump to file
					ret = m_args->mm_lite->WriteBatchToFile(m_args->mm_lite, batch);
					
					// retrying is already handled in the above
					
				} else {
//					printf("DB not down - one-by-one fallback\n");
					
					// batch processing failed, but ErrorHandler doesn't think it's because the DB is down.
					// maybe there's a malformed alarm that corrupts the batch JSON? try them one by one.
					ret = m_args->mm_lite->ProcesRecordsOneByOne(m_args->mm_lite, batch);
					
					// retrying is already attempted within the above
				}
				
				if(ret.etype!=ErrEnum::NoError){
//					printf("batch fallback error\n");
					// either dump to file, or one-by-one processing had errors
					// for now, we'll keep the records in RAM and see if an expert fixes the errors....
					// ... but we can't do that indefinitely. Cull any really old records.
					for(Record* record : batch){
						if(std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now()-record->timestamp) > m_args->max_record_age){
							// last-ditch try to record it in Logging
							m_args->mm_lite->Log("Couldn't check or save record batch: '"+record->json+"'",LOG_ERR);
							record->saved=true;
						}
					}
				}
				
			} // else batch processing success
			
			// ok last step, prune saved (or abandoned) records.
//			printf("batch size before saved/abandoned prune: %lu\n",m_args->records.size());
			// prune the records that are saved
			size_t n_saved = std::erase_if(m_args->records, [](const Record& r){ return r.saved; });
//			printf("batch size after saved/abandoned prune: %lu: pruned %lu records\n",m_args->records.size(), n_saved);
			
		} // otherwise no records to check yet
		
	} catch(std::exception& e){
		// ideally shouldn't have any uncaught exceptions here, we need to know what failed
		// and then call HandleError
		m_args->mm_lite->Log(std::string("DBEntryThread caught: ")+e.what(),LOG_ERR);
	}
	
	// sleep for a bit, or until stopped
	std::unique_lock<std::timed_mutex> timed_locker(m_args->thread_mtx, std::defer_lock);
	std::ignore = timed_locker.try_lock_until(m_args->last_run+m_args->insert_period);
	
	return;
	
}

// ================================================================================= //
// Inserter thread Supporting Functions
// ================================================================================= //

Error MiddlemanLite::TestDBConnection(MiddlemanLite* mm_lite){
	
//	printf("testing DB connection\n");
	thread_local Error ret;
	
	thread_local std::unique_ptr<pqxx::work> tx;
	if(!tx){
		try {
			tx.reset(new pqxx::work(*mm_lite->conn));
		} catch(pqxx::failure& e){
			if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr, 0, e.what());
			return Error(ErrEnum::NewTransaction, 0, e.what());
		}
	}
	
	thread_local pqxx::result results;
	
	try {
		
		results = tx->exec(pqxx::prepped{"TestConnection"});
		
		if(results.empty() || !results[0][0].as<bool>()){
			return Error(ErrEnum::DBTestConnectionErr);
		}
		
	} catch(pqxx::failure& e){ // any kind of pqxx problem
		
		tx.reset(nullptr);
		
		if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr, 0, e.what());
		else return Error(ErrEnum::DBTestConnectionErr,0,e.what());
		
	}
	
	return Error(ErrEnum::NoError);
}

Error MiddlemanLite::ProcessRecordBatch(MiddlemanLite* mm_lite, RecordAction action, std::string& batch_json, std::vector<Record*>* batch){
	
//	printf("process batch\n");
	
	if(!mm_lite->conn){
		return Error(ErrEnum::DatabaseDown);
	}
	
	thread_local std::unique_ptr<pqxx::work> tx;
	if(!tx){
		try {
			tx.reset(new pqxx::work(*mm_lite->conn));
		} catch(pqxx::failure& e){
			if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr, 0, e.what());
			return Error(ErrEnum::NewTransaction, 0, e.what());
		}
	}
	
	thread_local pqxx::result results;
	thread_local std::string query_type;
	
	query_type = std::string("W_ALARM") + ((action==RecordAction::Check) ? "_CHECK" : "_INSERT") + "_BATCH";
//	printf("try %s query\n",query_type.c_str());
	
	try {
		results = tx->exec(pqxx::prepped{query_type}, pqxx::params{batch_json});
		
		if(action==RecordAction::Check){
			
			if(results.size()!=batch->size()){
//				printf("batch check return size error\n");
				return Error(ErrEnum::BatchSizeMismatch,results.size());
			}
//			printf("batch check setting results\n");
			for(size_t i=0; i<batch->size(); ++i){
				(*batch)[i]->saved = results[i][0].as<bool>();
//				printf("next record saved: %d\n",(*batch)[i]->saved);
			}
			
		} else {
			
//			printf("batch insert commit\n");
			tx->commit();
			tx.reset(nullptr);
			// we *could* now set them as saved.
			/*
			for(size_t i=0; i<batch->size(); ++i){
				(*batch)[i]->saved = true;
			}
			*/
			// ...or for robustness, just don't, and they'll get detected as saved on the next check
//			printf("committed!\n");
			
		}
		
	} catch(pqxx::failure& e){ // any kind of pqxx problem
		
		tx.reset(nullptr);
		
		std::string msg = "failed running batch query with JSON '"+batch_json
		                + "' - "+std::string{e.name()}+": "+std::string{e.what()};
		mm_lite->Log(msg,LOG_ERR);
		
		if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr, 0, e.what());
		else return Error(ErrEnum::DBInsertError, 0, e.what());
		
	}
	catch(std::exception& e){
		return Error(ErrEnum::DBInsertError,0,e.what());
	}
	
	return Error(ErrEnum::NoError);
}

Error MiddlemanLite::ProcesRecordsOneByOne(MiddlemanLite* mm_lite, std::vector<Record*>& batch){
	
//	printf("one-by-one processing\n");
	
	thread_local Error ret;
	for(Record* arec : batch){
		
		ret = mm_lite->CheckAndInsertOneRecord(mm_lite, *arec);
		
		if(ret.etype!=ErrEnum::NoError){
			
			// retrying is already attempted inside CheckAndInsertOneRecord
			// we couldn't insert this record on its own. maybe it's malformed. write it to file instead
//			printf("one-by-one DB error, dump to file\n");
			
			ret = mm_lite->WriteRecordToFile(mm_lite,*arec);
			
			// retrying is already done in WriteRecordToFile
			
		}
		
	}
	
	return ret;
}

Error MiddlemanLite::CheckAndInsertOneRecord(MiddlemanLite* mm_lite, Record& record){
	
//	printf("check one record\n");
	
	thread_local bool exists;
	thread_local Error ret;
	
	ret = mm_lite->ProcessRecord(mm_lite, RecordAction::Check, record, &exists);
	
	if(ret.etype!=ErrEnum::NoError){
//		printf("check one record error\n");
		
		ret = mm_lite->HandleError(ret);
		
		if(ret.etype==ErrEnum::Retry){
//			printf("check one record retry\n");
			ret = mm_lite->ProcessRecord(mm_lite, RecordAction::Check, record, &exists);
		}
		
		if(ret.etype!=ErrEnum::NoError) return ret;
	}
	
//	printf("one record check for message %s = %d\n", record.json.c_str(), exists);
	
	if(exists){
		record.saved = true;
		return Error(ErrEnum::NoError);
	}
	
	// not in DB: insert it
//	printf("one record insert\n",ret.etype);
	ret = mm_lite->ProcessRecord(mm_lite, RecordAction::Insert, record);
//	printf("one record insert returned etype: %d\n",ret.etype);
	
	if(ret.etype!=ErrEnum::NoError){
		
		ret = mm_lite->HandleError(ret);
		
		if(ret.etype==ErrEnum::Retry){
//			printf("one record insert retry\n",ret.etype);
			ret = mm_lite->ProcessRecord(mm_lite, RecordAction::Insert, record);
		}
		
		if(ret.etype!=ErrEnum::NoError) return ret;
	}
	
//	printf("one record insert success\n");
	record.saved = true;
	
	return ret;
}

// one-by-one processing
Error MiddlemanLite::ProcessRecord(MiddlemanLite* mm_lite, RecordAction action, Record& record, bool* exists){
	
	if(!mm_lite->conn){
		return Error(ErrEnum::DatabaseDown);
	}
	
	thread_local std::unique_ptr<pqxx::work> tx;
	if(!tx){
		try {
			tx.reset(new pqxx::work(*mm_lite->conn));
		} catch(pqxx::failure& e){
			if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr, 0, e.what());
			return Error(ErrEnum::NewTransaction, 0, e.what());
		}
	}
	
	thread_local pqxx::result results;
	thread_local std::string query_type;
	
	query_type = record.type + ((action==RecordAction::Check) ? "_CHECK" : "_INSERT") + "_ONE";
//	printf("try %s query\n", query_type.c_str());
	
	try {
		results = tx->exec(pqxx::prepped{query_type}, pqxx::params{record.json});
		
		if(action==RecordAction::Check){
			
//			printf("getting result\n");
			*exists = results.front()[0].as<bool>();
//			printf("result: %d\n",*exists);
			
		} else {
			
//			printf("committing one-record insert\n");
			tx->commit();
			tx.reset(nullptr);
			
		}
		
	} catch(pqxx::failure& e){
		
		tx.reset(nullptr);
		
		std::string msg = "failed running "+query_type+" query with JSON '"+record.json
		                + "' - "+std::string{e.name()}+": "+std::string{e.what()};
		mm_lite->Log(msg,LOG_ERR);
		
		if(e.poisons_connection()) return Error(ErrEnum::DBConnectionErr, 0, e.what());
		else return Error(ErrEnum::DBInsertError, 0, e.what());
		
	}
	
	return Error(ErrEnum::NoError);
}


Error MiddlemanLite::WriteBatchToFile(MiddlemanLite* mm_lite, std::vector<Record*>& batch){
	
//	printf("writing batch to file\n");
	thread_local Error ret;
	
	for(Record* record : batch){
		
//		printf("writing next record to file\n");
		ret = WriteRecordToFile(mm_lite, *record);
		
		if(ret.etype==ErrEnum::FileOpenError) break; // no point repeating this for the rest of the batch
		// retrying is already done inside WriteRecordToFile
		
	}
	
	return ret;
}

Error MiddlemanLite::WriteRecordToFile(MiddlemanLite* mm_lite, Record& record){
	
//	printf("writing record to file\n");
	thread_local Error ret;
	
	if(!mm_lite->backup_file.is_open() || !mm_lite->backup_file.good()){
//		printf("file bad or not open, attempting to open\n");
		ret = mm_lite->OpenBackupFile();
		
		if(ret.etype!=ErrEnum::NoError) return ret;
	}
	
//	printf("file open %d, good %d, writing record\n",mm_lite->backup_file.is_open(), mm_lite->backup_file.good());
	
//	std::cout<< "writing to file: " << record.type <<" " << record.json << std::endl;
	mm_lite->backup_file << record.type <<" " << record.json << std::endl;
	
	if(mm_lite->backup_file.good()){
//		printf("write success\n");
		record.saved = true;
		return Error(ErrEnum::NoError);
	}
	
	ret = mm_lite->HandleError(Error(ErrEnum::WriteToFileErr));
	
	if(ret.etype==ErrEnum::Retry){
//		printf("retrying write record to file\n");
		
		mm_lite->backup_file << record.type <<" " << record.json << "\n";
		
		if(mm_lite->backup_file.good()){
			record.saved = true;
			return Error(ErrEnum::NoError);
		} else {
			ret = Error(ErrEnum::WriteToFileErr);
		}
		
	}
	
	return ret;
}

// ================================================================================= //
// Error Recovery
// ================================================================================= //

Error MiddlemanLite::HandleError(const Error& err){
	
	if(err.etype==ErrEnum::NoError) return err;
	
	Log(error_types[static_cast<int>(err.etype)]+": "+err.errmsg, LOG_ERR);
	++error_counts[static_cast<int>(err.etype)];
	
	switch(err.etype){
		using enum ErrEnum;
		case ContextTerm: {
			// DAQInterface also depends on this (it's actually going to make it)
			ConstructDAQInterface();
			// it's going to take some time for service discovery to re-find and connect to our clients
			// but i guess there's nothing we can do to speed that up.
			if(ctx!=nullptr){
				return Error(ErrEnum::Retry);
			}
			// if we failed to make a new context, go to fatal
			break;
		}
		case PollInterrupt: [[fallthrough]];
		case ReceiveInterrupt: {
			// caught interrupt signal while trying to do something on zmq. Should be harmless.
			return Error(ErrEnum::Retry);
		}
		// any point distinguishing between these?
		case PollThrowZmq: [[fallthrough]];
		case PollThrowStd: [[fallthrough]];
		case PollThrowGen: [[fallthrough]];
		case PollFail: {
			// polling errors generally indicate no sender or listener
			// but could also indicate bad socket. FIXME We should distinguish these cases
			return Error(ErrEnum::Retry);
		}
		// any point distinguishing between these?
		case ReceiveThrowZmq: [[fallthrough]];
		case ReceiveThrowStd: [[fallthrough]];
		case ReceiveThrowGen: [[fallthrough]];
		case RecvFail: {
			// this could be due to ... closed socket, receive timeout, random zmq errors...
			// close and remake socket? If we do that we need to call UpdateConnections again.
			return Error(ErrEnum::Retry);
		}
		case TooManyParts: {
			// bad sender maybe. we've logged it, that's all we need to do.
			return Error(ErrEnum::NoError);
		}
		case BatchSizeMismatch: {
			// we checked for the existence of N records, and got a reply with !=N results.
			// this may happen if the batch json is malformed due to malformed entry. Probably nothing we can do.
			return err;
		}
		case DBInsertError:{
			// probably an sql error, or constraint violation (malformed alarm or something)
			// FIXME check specific pqxx failure types and see if there's anything we need to do.
			return err;
		}
		case NewTransaction: [[fallthrough]]; // error opening a new transaction. Is there something specific we can do about this?
		case DBConnectionErr: {
			// try to re-open the connection to the DB
			ConnectToDB();
			// if this fails, communicate it back to caller so that we don't go from batch processing to one-by-ones
			// as all those will subsequently fail
			if(conn) return Error(ErrEnum::Retry);
			else return Error(ErrEnum::DatabaseDown);
		}
		case DecompressError: {
			// probably a corrupt message, but just in case there's an issue with our decompression context
			if(!zstd_dctx){  // better check that it's ok?
				InitZstd();
				if(!zstd_dctx){
					// this one is also fatal: if we can't decompress messages, there's no point receiving them
					Log("Can't write to file: "+err.errmsg, LOG_CRIT);
					break;
				}
			}
			// otherwise it's probably a corrupt message. Try it again, if that fails we'll just discard it.
			return Error(ErrEnum::Retry);
		}
		// these are different, but do we handle them in any different way?
		case FileOpenError: [[fallthrough]];
		case WriteToFileErr: {
			// maybe no space left on device or I/O error or something?
			// not sure we can do anything here... maybe this is worth an alarm?
			Log("File Error: "+error_types[static_cast<int>(err.etype)]+": "+err.errmsg, LOG_CRIT);
			// it's possible WriteToFileErr is related to the record, so return the corresponding type
			return err;
		}
		// the following cases shouldn't be passed to HandleError. flag them for debugging?
		case Fatal: [[fallthrough]];
		case NoError: [[fallthrough]];
		case Unspecified: [[fallthrough]];
		case Retry: [[fallthrough]];
		case NoMessage: [[fallthrough]];
		case DatabaseDown: [[fallthrough]];
		default: {
			Log("HandleError called with invalid error type: "+error_types[static_cast<int>(err.etype)], LOG_ERR);
			return err;
		}
	}
	
	// if we landed here it's a fatal error. Stop the threads, which will terminate the application
	Log("Unable to recover from "+error_types[static_cast<int>(err.etype)]+" error: "+err.errmsg
	    +": application will terminate!", LOG_CRIT);
	
	conn_args.running=false;
	rcv_args.running=false;
	db_args.running=false;
	
	return Error(ErrEnum::Fatal);
}

