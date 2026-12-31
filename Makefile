CXX ?= g++
CXXFLAGS = -std=c++17 -O2 -Wall -Wextra -pthread
ifeq ($(OS),Windows_NT)
  LDLIBS = -lws2_32
  EXE = .exe
endif

.PHONY: all clean
all: code/tracker$(EXE) code/peer$(EXE)

code/%$(EXE): code/%.cpp code/common.hpp
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDLIBS)

clean:
	rm -f code/tracker$(EXE) code/peer$(EXE) port.txt
