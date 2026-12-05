CC = gcc
CFLAGS = -std=gnu11 -Wall -Wextra -O2 -pthread -g

nfsd: nfsd.c
	$(CC) $(CFLAGS) -o $@ nfsd.c

clean:
	rm -f nfsd

.PHONY: clean
