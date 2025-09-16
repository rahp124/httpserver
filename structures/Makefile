CC=clang
CFLAGS=-Wall -Wextra -Werror -pedantic

all: queue.o rwlock.o

queue.o: queue.c
	$(CC) $(CFLAGS) -c queue.c -o queue.o

rwlock.o: rwlock.c
	$(CC) $(CFLAGS) -c rwlock.c -o rwlock.o

clean:
	rm -f *.o