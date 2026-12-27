#include <math.h>
#include <omp.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef double (*DotFn)(const double *a, const double *b, size_t n);

static double dot_sequential(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    for (size_t i = 0; i < n; ++i) {
        sum += a[i] * b[i];
    }
    return sum;
}

static double dot_race_bug(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    #pragma omp parallel for
    for (size_t i = 0; i < n; ++i) {
        sum += a[i] * b[i];
    }
    return sum;
}

static double dot_critical(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    #pragma omp parallel for
    for (size_t i = 0; i < n; ++i) {
        #pragma omp critical
        sum += a[i] * b[i];
    }
    return sum;
}

static double dot_atomic(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    #pragma omp parallel for
    for (size_t i = 0; i < n; ++i) {
        #pragma omp atomic
        sum += a[i] * b[i];
    }
    return sum;
}

static double dot_reduction(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    #pragma omp parallel for reduction(+:sum)
    for (size_t i = 0; i < n; ++i) {
        sum += a[i] * b[i];
    }
    return sum;
}

static double dot_local_sum(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    #pragma omp parallel
    {
        double local = 0.0;
        #pragma omp for nowait
        for (size_t i = 0; i < n; ++i) {
            local += a[i] * b[i];
        }
        #pragma omp atomic
        sum += local;
    }
    return sum;
}

static void bench_one(const char *name, DotFn fn, const double *a, const double *b,
                      size_t n, int num_threads, int runs, double expected) {
    for (int r = 1; r <= runs; ++r) {
        double t0 = omp_get_wtime();
        double res = fn(a, b, n);
        double ms = (omp_get_wtime() - t0) * 1000.0;
        int ok = (fabs(res - expected) < 1e-6) ? 1 : 0;
        printf("%zu,%d,%s,%d,%.0f,%d,%.4f\n", n, num_threads, name, r, res, ok, ms);
    }
}

static void run_and_print(const char *name, DotFn fn, const double *a, const double *b,
                          size_t n, double expected) {
    double t0 = omp_get_wtime();
    double res = fn(a, b, n);
    double ms = (omp_get_wtime() - t0) * 1000.0;
    int ok = (fabs(res - expected) < 1e-6);
    printf("%-18s%14.0f%12s%16.3f\n", name, res, ok ? "DUNG" : "SAI", ms);
}

int main(int argc, char **argv) {
    if (argc >= 2 && strcmp(argv[1], "--bench") == 0) {
        size_t n = (argc >= 3) ? (size_t)strtoull(argv[2], NULL, 10) : 50000000ULL;
        int num_threads = (argc >= 4) ? atoi(argv[3]) : 6;
        int runs = (argc >= 5) ? atoi(argv[4]) : 5;
        if (num_threads < 1) num_threads = 1;
        if (runs < 1) runs = 1;

        double *a = (double *)malloc(n * sizeof(double));
        double *b = (double *)malloc(n * sizeof(double));
        if (!a || !b) {
            fprintf(stderr, "Memory allocation failed\n");
            free(a);
            free(b);
            return 1;
        }
        #pragma omp parallel for schedule(static)
        for (size_t i = 0; i < n; ++i) {
            a[i] = 1.0;
            b[i] = 2.0;
        }
        double expected = 2.0 * (double)n;
        omp_set_num_threads(num_threads);

        volatile double warmup = dot_reduction(a, b, n);
        (void)warmup;

        if (num_threads == 1) {
            bench_one("sequential", dot_sequential, a, b, n, num_threads, runs, expected);
        }
        bench_one("reduction", dot_reduction, a, b, n, num_threads, runs, expected);
        bench_one("local_sum", dot_local_sum, a, b, n, num_threads, runs, expected);
        if (n <= 5000000ULL) {
            bench_one("critical", dot_critical, a, b, n, num_threads, runs, expected);
            bench_one("atomic", dot_atomic, a, b, n, num_threads, runs, expected);
        }

        free(a);
        free(b);
        return 0;
    }

    size_t n = (argc >= 2) ? (size_t)strtoull(argv[1], NULL, 10) : 5000000ULL;
    int num_threads = (argc >= 3) ? atoi(argv[2]) : 6;
    if (num_threads < 1) num_threads = 1;

    double *a = (double *)malloc(n * sizeof(double));
    double *b = (double *)malloc(n * sizeof(double));
    if (!a || !b) {
        fprintf(stderr, "Memory allocation failed\n");
        free(a);
        free(b);
        return 1;
    }
    for (size_t i = 0; i < n; ++i) {
        a[i] = 1.0;
        b[i] = 2.0;
    }
    double expected = 2.0 * (double)n;
    omp_set_num_threads(num_threads);

    printf("N = %zu | threads = %d | expected = %.0f\n\n", n, num_threads, expected);
    printf("%-18s%14s%12s%16s\n", "Method", "Result", "Status", "Time(ms)");
    printf("------------------------------------------------------------\n");
    run_and_print("1_sequential", dot_sequential, a, b, n, expected);
    run_and_print("2_race_bug", dot_race_bug, a, b, n, expected);
    run_and_print("3_critical", dot_critical, a, b, n, expected);
    run_and_print("4_atomic", dot_atomic, a, b, n, expected);
    run_and_print("5_reduction", dot_reduction, a, b, n, expected);
    run_and_print("6_local_sum", dot_local_sum, a, b, n, expected);

    free(a);
    free(b);
    return 0;
}
