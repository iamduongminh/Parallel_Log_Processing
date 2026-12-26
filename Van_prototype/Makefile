CC = gcc
CFLAGS = -O2 -Wall -Wextra
OMPFLAGS = -fopenmp

all: prog1_seq.exe prog1_omp.exe prog2_timewindow.exe

prog1_seq.exe: prog1_seq.c hdfs_common.h
	$(CC) $(CFLAGS) prog1_seq.c -o prog1_seq.exe

prog1_omp.exe: prog1_omp.c hdfs_common.h
	$(CC) $(CFLAGS) $(OMPFLAGS) prog1_omp.c -o prog1_omp.exe

prog2_timewindow.exe: prog2_timewindow.c hdfs_common.h
	$(CC) $(CFLAGS) $(OMPFLAGS) prog2_timewindow.c -o prog2_timewindow.exe

clean:
	del /Q prog1_seq.exe prog1_omp.exe prog2_timewindow.exe *.csv 2>nul || exit 0
