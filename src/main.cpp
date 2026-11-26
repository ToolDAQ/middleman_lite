#include "MiddlemanLite.h"
#include "DAQInterface.h"

#include <iostream>

using namespace ToolFramework;

int main(int argc, const char* argv[]){
	
	std::string configfile = "./AppConfig";
	if(argc>1) configfile = argv[1];
	
	Store m_variables;
	m_variables.Initialise(configfile);
	
	std::string interface_configfile="./InterfaceConfig";
	m_variables.Get("daqinterface_config",interface_configfile);
	
	DAQInterface daq_inter(interface_configfile);
	
	daq_inter.SendLog("MiddlemanLite Starting");
	
	MiddlemanLite mm_lite(&daq_inter);
	mm_lite.Initialise(m_variables);
	
	int monitoring_period_ms = 60000;
	m_variables.Get("monitoring_period_ms",monitoring_period_ms);
	std::chrono::milliseconds monitoring_period(monitoring_period_ms);
	
	std::chrono::time_point<std::chrono::steady_clock> last(std::chrono::steady_clock::now());
	
	// main program loop
	// =========================
	printf("starting main loop\n");
	while(true){
		// if any of the background threads have stopped, terminate
		if(!mm_lite.ThreadsRunning()){ printf("threads not running\n"); break; }
		// if we got a slow control stop request, terminate
		if(daq_inter.sc_vars["Quit"]->GetValue<bool>()){ printf("Quit set\n"); break; }
		
		// send monitoring data
		printf("sending monitoring\n");
		mm_lite.SendMonitoring();
		
		//  sleep for a bit, or until stopped
		std::unique_lock<std::timed_mutex> timed_locker(mm_lite.main_mtx, std::defer_lock);
		std::ignore = timed_locker.try_lock_until(last + monitoring_period);
		last = std::chrono::steady_clock::now();
	}
	// =========================
	
	// close zmq socket, DB connections, and write any last records
	mm_lite.Finalise();
	
	return 0;
}



