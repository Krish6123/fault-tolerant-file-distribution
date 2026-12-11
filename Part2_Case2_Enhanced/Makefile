CC     = gcc
CFLAGS = -Wall -Wextra -O2 -pthread

.PHONY: all clean
all: server client

%.o: %.c common.h fault.h session.h parallel.h
	$(CC) $(CFLAGS) -c $< -o $@

server: server.o common.o fault.o
	$(CC) $(CFLAGS) -o $@ $^
client: client.o parallel.o session.o common.o fault.o
	$(CC) $(CFLAGS) -o $@ $^

clean:
	rm -f *.o server client
