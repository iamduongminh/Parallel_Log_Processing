#include <math.h>
#include <omp.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>

/* 1. Phiên bản tuần tự (Baseline) */
double dot_scalar(const double *a, const double *b, size_t n) {
    double sum = 0.0;
    for (size_t i = 0; i < n; ++i) {
        sum += a[i] * b[i];
    }
    return sum;
}

/* 2. Song song tường minh: mỗi luồng giữ local_sum, xong việc mới cộng 1 lần */
double dot_omp_manual(const double *a, const double *b, size_t n) {
    double sum = 0.0;

    #pragma omp parallel
    {
        double local_sum = 0.0; /* nằm trên stack/thanh ghi riêng -> không false sharing */

        #pragma omp for schedule(static)
        for (size_t i = 0; i < n; ++i) {
            local_sum += a[i] * b[i];
        }

        #pragma omp atomic
        sum += local_sum; /* chỉ gọi 1 lần mỗi luồng */
    }

    return sum;
}

/* 3. Song song chuẩn OpenMP: trình biên dịch tự làm bước local_sum + gộp */
double dot_omp_reduction(const double *a, const double *b, size_t n) {
    double sum = 0.0;

    #pragma omp parallel for schedule(static) reduction(+:sum)
    for (size_t i = 0; i < n; ++i) {
        sum += a[i] * b[i];
    }

    return sum;
}

int main(int argc, char **argv) {
    const size_t n = (argc >= 2) ? (size_t)strtoull(argv[1], NULL, 10) : 50000000ULL;

    double *a = (double *)malloc(n * sizeof(double));
    double *b = (double *)malloc(n * sizeof(double));
    if (!a || !b) {
        fprintf(stderr, "Memory allocation failed\n");
        free(a);
        free(b);
        return 1;
    }

    /* Khởi tạo dữ liệu (có thể song song hóa để tối ưu NUMA first-touch) */
    #pragma omp parallel for schedule(static)
    for (size_t i = 0; i < n; ++i) {
        a[i] = 1.0 + (double)(i % 7) * 0.1;
        b[i] = 0.5 + (double)(i % 5) * 0.2;
    }

    double t0 = omp_get_wtime();
    double r_seq = dot_scalar(a, b, n);
    double t1 = omp_get_wtime();

    double r_man = dot_omp_manual(a, b, n);
    double t2 = omp_get_wtime();

    double r_red = dot_omp_reduction(a, b, n);
    double t3 = omp_get_wtime();

    double err_man = fabs(r_man - r_seq) / (fabs(r_seq) > 0.0 ? fabs(r_seq) : 1.0);
    double err_red = fabs(r_red - r_seq) / (fabs(r_seq) > 0.0 ? fabs(r_seq) : 1.0);

    printf("N = %zu | Threads = %d\n", n, omp_get_max_threads());
    printf("Scalar    : %.6f | Time = %.6f s\n", r_seq, t1 - t0);
    printf("OMP manual: %.6f | Time = %.6f s | rel_err = %.3e | speedup = %.2fx\n",
           r_man, t2 - t1, err_man, (t1 - t0) / (t2 - t1));
    printf("OMP reduce: %.6f | Time = %.6f s | rel_err = %.3e | speedup = %.2fx\n",
           r_red, t3 - t2, err_red, (t1 - t0) / (t3 - t2));

    free(a);
    free(b);
    return 0;
}