CC     := gcc
CFLAGS := -O2 -std=gnu11 -fopenmp -Wall -Wextra
BUILD  := build

DOT_SRC   := src/dot_product/dot_product.c
SEQ_SRC   := src/hdfs_log_analytics/prog1_seq.c
OMP_SRC   := src/hdfs_log_analytics/prog1_omp.c
SHARD_SRC := src/hdfs_log_analytics/prog1_omp_shard.c
WIN_SRC   := src/hdfs_log_analytics/prog2_timewindow.c
HDR       := src/hdfs_log_analytics/hdfs_common.h

DOT_BIN   := $(BUILD)/dot_product.exe
SEQ_BIN   := $(BUILD)/prog1_seq.exe
OMP_BIN   := $(BUILD)/prog1_omp.exe
SHARD_BIN := $(BUILD)/prog1_omp_shard.exe
WIN_BIN   := $(BUILD)/prog2_timewindow.exe

.PHONY: all prep-data test test-full bench-quick bench plot clean

all: $(DOT_BIN) $(SEQ_BIN) $(OMP_BIN) $(SHARD_BIN) $(WIN_BIN)

$(BUILD):
	@if not exist "$(BUILD)" mkdir "$(BUILD)"

$(DOT_BIN): $(DOT_SRC) | $(BUILD)
	$(CC) $(CFLAGS) $(DOT_SRC) -o $(DOT_BIN)

$(SEQ_BIN): $(SEQ_SRC) $(HDR) | $(BUILD)
	$(CC) $(CFLAGS) $(SEQ_SRC) -o $(SEQ_BIN)

$(OMP_BIN): $(OMP_SRC) $(HDR) | $(BUILD)
	$(CC) $(CFLAGS) $(OMP_SRC) -o $(OMP_BIN)

$(SHARD_BIN): $(SHARD_SRC) $(HDR) | $(BUILD)
	$(CC) $(CFLAGS) $(SHARD_SRC) -o $(SHARD_BIN)

$(WIN_BIN): $(WIN_SRC) $(HDR) | $(BUILD)
	$(CC) $(CFLAGS) $(WIN_SRC) -o $(WIN_BIN)

prep-data:
	python scripts/prepare_benchmark_data.py

test: all
	python tests/test_verify_all.py

test-full: all
	python tests/test_verify_all.py --full

bench-quick: all prep-data
	python scripts/run_benchmarks.py --quick

bench: all prep-data
	python scripts/run_benchmarks.py

plot:
	python scripts/plot_results.py

clean:
	@if exist "$(BUILD)" rmdir /s /q "$(BUILD)"
