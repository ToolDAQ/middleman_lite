#include "MiddlemanLite.h"
#include "DAQInterface.h"

#include <iostream>

using namespace ToolFramework;

int main(int argc, const char* argv[]){
	
	std::string configfile = "./AppConfig";
	if(argc>1) configfile = argv[1];
	
	Store m_variables;
	m_variables.Initialise(configfile);
	
	MiddlemanLite mm_lite;
	mm_lite.Initialise(m_variables);
	
	int monitoring_period_ms = 60000;
	m_variables.Get("monitoring_period_ms",monitoring_period_ms);
	std::chrono::milliseconds monitoring_period(monitoring_period_ms);
	
	std::chrono::time_point<std::chrono::steady_clock> last(std::chrono::steady_clock::now());
	
	// main program loop
	// =========================
	printf("starting main loop\n");
	while(true){
		// if any of the background threads have stopped or quit slow control recieved, terminate
		if(!mm_lite.CheckRunning()){
			printf("MiddlemanLite stopped\n");
			break;
		}
		
		// send monitoring data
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



