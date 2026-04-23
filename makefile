CXX                = g++ -std=c++20
OPTFLAGS       = -O3 
AVXFLAGS           = 
AUTOFLAGS          = 
CXXFLAGS          += -Wall 
INCLUDES       = -I. -I./include 
LIBS               = 
SOURCES            = $(wildcard *.cpp) 
TARGET             = $(SOURCES:.cpp=) 


.PHONY: all clean cleanall 


all: hashjoin_seq hashjoin_par hashjoin_adaptive_test

hashjoin_seq: hashjoin_seq.cpp
	$(CXX) $(CXXFLAGS)  $(INCLUDES) $(OPTFLAGS) hashjoin_seq.cpp -o hashjoin_seq
hashjoin_par: hashjoin_par.cpp
	$(CXX) $(CXXFLAGS) $(INCLUDES) $(OPTFLAGS) -pthread hashjoin_par.cpp -o hashjoin_par
hashjoin_adaptive_test: hashjoin_adaptive_test.cpp
	$(CXX) $(CXXFLAGS) $(INCLUDES) $(OPTFLAGS) -pthread hashjoin_adaptive_test.cpp -o hashjoin_adaptive_test


launch-benchmark: LIBS += -pthread

clean:
	rm -f hashjoin_seq hashjoin_par hashjoin_adaptive_test
	
