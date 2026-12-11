CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread
LDLIBS  = -pthread

.PHONY: all clean

all: server client

common.o: common.c common.h
	$(CC) $(CFLAGS) -c common.c -o common.o

server: server.c common.o common.h
	$(CC) $(CFLAGS) -o server server.c common.o $(LDLIBS)

client: client.c common.o common.h
	$(CC) $(CFLAGS) -o client client.c common.o $(LDLIBS)

clean:
	rm -f *.o server client
