Dependencies=Dependencies
SOURCEDIR=`pwd`

CXXFLAGS= -g -fmax-errors=3 -fPIC -std=c++20 -Wno-comment -Werror=array-bounds -Werror=return-type -Ofast # -Wpedantic -Wall -Wno-unused -Wextra -Wcast-align -Wcast-qual -Wctor-dtor-privacy -Wdisabled-optimization -Wformat=2 -Winit-self -Wlogical-op -Wmissing-declarations -Wmissing-include-dirs -Wnoexcept  -Woverloaded-virtual -Wredundant-decls -Wshadow -Wsign-conversion -Wsign-promo -Wstrict-null-sentinel -Wstrict-overflow=5 -Wswitch-default -Wundef #-Werror -Wold-style-cast
#  -march=native # remove for now as it means compilations are target-dependant which means docker containers aren't portable

DISABLE_LTO ?= 0

ifeq ($(DISABLE_LTO),0)
  CXXFLAGS += -flto=auto
  LDFLAGS  += -flto=auto
endif

ifeq ($(MAKECMDGOALS),debug)
CXXFLAGS+= -O0 -g -lSegFault -rdynamic -DDEBUG
else
CXXFLAGS+= -O3
endif

DAQInterfaceLib= -L $(Dependencies)/libDAQInterface/lib/ -lDAQInterface
DAQInterfaceInclude= -I $(Dependencies)/libDAQInterface/include

ToolDAQLib= -L $(Dependencies)/ToolDAQFramework/lib/ -lServiceDiscovery -lDAQDataModelBase -lDAQStore -lpthread
ToolDAQInclude= -I $(Dependencies)/ToolDAQFramework/include/

ToolFrameworkLib= -L $(Dependencies)/ToolFrameworkCore/lib/ -lStore -lDataModelBase
ToolFrameworkInclude= -I $(Dependencies)/ToolFrameworkCore/include

BoostLib= -L $(Dependencies)/boost_1_66_0/install/lib -lboost_date_time -lboost_serialization -lboost_iostreams
BoostInclude= -I $(Dependencies)/boost_1_66_0/install/include

ZMQLib= -L $(Dependencies)/zeromq-4.0.7/lib -lzmq
ZMQInclude= -I $(Dependencies)/zeromq-4.0.7/include/

PostgresLib= -L $(Dependencies)/libpqxx-8.0.2/install/lib -lpqxx -L `pg_config --libdir` -lpq
PostgresInclude= -I $(Dependencies)/libpqxx-8.0.2/install/include -I `pg_config --includedir`

#SysLogInclude= `pkg-config --cflags libsystemd`
SysLogLib= `pkg-config --libs libsystemd`

Includes= -I $(SOURCEDIR)/include/ $(DAQInterfaceInclude) $(ToolDAQInclude) $(ToolFrameworkInclude) $(BoostInclude) $(ZMQInclude) $(PostgresInclude) $(SysLogInclude)
Libs= $(DAQInterfaceLib) $(ToolDAQLib) $(ToolFrameworkLib) $(BoostLib) $(ZMQLib) $(PostgresLib) $(SysLogLib)

SOURCEFILES:=$(wildcard src/*.cpp)
HEADERS:=$(wildcard include/*.h)
OBJECTS:=$(SOURCEFILES:.cpp=.o)
#LIBRARIES=lib/libMiddlemanLite.so

#.SECONDARY: $(%.o)

all: main

debug: all

main: $(OBJECTS)
	g++ $(CXXFLAGS) $^ -o $@ $(Includes) $(Libs)

src/%.o :  src/%.cpp $(HEADERS)
	@echo -e "\e[38;5;214m\n*************** Making " $@ "****************\e[0m"
	g++ $(CXXFLAGS) -c $< -o $@ $(Includes)

clean:
	rm -f lib/*.so
	rm -rf main
	rm -f src/*.o
